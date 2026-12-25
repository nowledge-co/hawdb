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

//! Encoding, decoding, and framing of write-ahead-log records.

pub mod binary;
mod checkpoint;
pub(crate) use checkpoint::{
    open_validated_wal_range_reader, update_integrity_with_work, CheckpointWalCursorEvent,
    CheckpointWalRecordCursor, CheckpointWalRecordPayloads,
};
pub mod frame;
pub mod group_commit;
use crate::file_io::{self as fs, File, OpenOptions};
use crate::text::{
    encode_nullable, encode_properties, encode_property_default, encode_property_type,
    encode_schema_object_state, encode_string, encode_string_vec, encode_table_kind, encode_value,
};
pub use crate::wire;
use crate::{NodeId, NodeRecord, RelId, RelRecord};
pub use group_commit::{
    WalGroupCommitActivation, WalGroupCommitAdaptiveColdStartEvidence,
    WalGroupCommitAdaptivePolicyEvidence, WalGroupCommitAdaptiveSteadyStateEvidence,
    WalGroupCommitConfig, WalGroupCommitDelayPolicy, WalGroupCommitEvidence,
    WalGroupCommitSnapshot, WalGroupCommitTailLatencyEvidence, WalGroupCommitWaitDecision,
    DEFAULT_WAL_GROUP_COMMIT_MAX_BYTES, DEFAULT_WAL_GROUP_COMMIT_MAX_DELAY,
    DEFAULT_WAL_GROUP_COMMIT_MAX_ENTRIES,
};
use hawdb_core::{Catalog, Value};
use hawdb_core::{DeclaredPropertyDefault, PropertyType, SchemaObjectState, TableKind};
use hawdb_core::{HawDBError, Result};
use hawdb_integrity::{IntegrityHasher, Sha256Digest};
use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::io::{Read, Write};
use std::path::{Path, PathBuf};
use std::sync::Arc;

struct WalQuarantineEntry {
    path: PathBuf,
    encoded_len: u64,
    modified: std::time::SystemTime,
}

pub fn quarantine_corrupt_wal(
    path: &Path,
    generation: u64,
    read_only: bool,
    max_quarantine_bytes: u64,
) -> Result<()> {
    if read_only {
        return Ok(());
    }
    let root = path
        .parent()
        .ok_or_else(|| HawDBError::Storage("WAL path has no database directory".to_string()))?;
    let quarantine_dir = root.join("quarantine");
    fs::create_dir_all(&quarantine_dir)?;
    crate::durability::sync_parent_directory(&quarantine_dir)?;

    let (wal_len, wal_sha256) = wal_file_identity(path)?;
    let quarantine_path = quarantine_dir.join(format!(
        "wal.{generation}.corrupt.{wal_len}.{wal_sha256}.hawdb"
    ));
    if quarantine_path.exists() && wal_file_identity(&quarantine_path)? != (wal_len, wal_sha256) {
        fs::remove_file(&quarantine_path)?;
    }

    let existing_copy = quarantine_path.exists();
    let incoming_bytes = if existing_copy { 0 } else { wal_len };
    let mut entries = wal_quarantine_entries(&quarantine_dir)?;
    entries.sort_by(|left, right| {
        left.modified
            .cmp(&right.modified)
            .then_with(|| left.path.cmp(&right.path))
    });
    let mut retained_bytes = entries
        .iter()
        .fold(0u64, |total, entry| total.saturating_add(entry.encoded_len));
    for entry in entries {
        if retained_bytes.saturating_add(incoming_bytes) <= max_quarantine_bytes {
            break;
        }
        if existing_copy && entry.path == quarantine_path && wal_len <= max_quarantine_bytes {
            continue;
        }
        fs::remove_file(&entry.path)?;
        retained_bytes = retained_bytes.saturating_sub(entry.encoded_len);
    }

    if wal_len > max_quarantine_bytes {
        crate::durability::sync_parent_directory(&quarantine_path)?;
        return Ok(());
    }
    if existing_copy {
        crate::durability::sync_parent_directory(&quarantine_path)?;
        return Ok(());
    }

    copy_wal_exclusive(path, &quarantine_path, (wal_len, wal_sha256))?;
    crate::durability::sync_parent_directory(&quarantine_path)?;
    Ok(())
}

fn wal_file_identity(path: &Path) -> Result<(u64, Sha256Digest)> {
    let mut file = File::open(path)?;
    let mut integrity = IntegrityHasher::new();
    let mut encoded_len = 0u64;
    let mut buffer = vec![0u8; 64 * 1024];
    loop {
        let read = file.read(&mut buffer)?;
        if read == 0 {
            break;
        }
        integrity.update(&buffer[..read]);
        encoded_len = encoded_len
            .checked_add(read as u64)
            .ok_or_else(|| HawDBError::Storage("WAL quarantine byte count overflow".to_string()))?;
    }
    Ok((encoded_len, integrity.finish().sha256))
}

fn wal_quarantine_entries(directory: &Path) -> Result<Vec<WalQuarantineEntry>> {
    let mut entries = Vec::new();
    for entry in fs::read_dir(directory)? {
        let entry = entry?;
        let file_type = entry.file_type()?;
        let name = entry.file_name();
        let Some(name) = name.to_str() else {
            continue;
        };
        if !file_type.is_file() || !name.starts_with("wal.") || !name.contains(".corrupt.") {
            continue;
        }
        let metadata = entry.metadata()?;
        entries.push(WalQuarantineEntry {
            path: entry.path(),
            encoded_len: metadata.len(),
            modified: metadata
                .modified()
                .unwrap_or(std::time::SystemTime::UNIX_EPOCH),
        });
    }
    Ok(entries)
}

fn copy_wal_exclusive(
    source: &Path,
    destination: &Path,
    expected_identity: (u64, Sha256Digest),
) -> Result<()> {
    let mut source = File::open(source)?;
    let destination_file = match OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(destination)
    {
        Ok(file) => file,
        Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => {
            if wal_file_identity(destination)? == expected_identity {
                return Ok(());
            }
            return Err(HawDBError::Storage(
                "concurrent WAL quarantine copy has the wrong identity".to_string(),
            ));
        }
        Err(error) => return Err(error.into()),
    };
    let copy_result = (|| {
        let mut destination_file = destination_file;
        let mut integrity = IntegrityHasher::new();
        let mut encoded_len = 0u64;
        let mut buffer = vec![0u8; 64 * 1024];
        loop {
            let read = source.read(&mut buffer)?;
            if read == 0 {
                break;
            }
            destination_file.write_all(&buffer[..read])?;
            integrity.update(&buffer[..read]);
            encoded_len = encoded_len.checked_add(read as u64).ok_or_else(|| {
                HawDBError::Storage("WAL quarantine byte count overflow".to_string())
            })?;
        }
        destination_file.sync_all()?;
        if (encoded_len, integrity.finish().sha256) != expected_identity {
            return Err(HawDBError::Storage(
                "WAL changed while its corrupt content was being quarantined".to_string(),
            ));
        }
        Ok(())
    })();
    if copy_result.is_err() {
        let _ = fs::remove_file(destination);
    }
    copy_result
}

pub fn reject_corrupt_wal_record<T>(
    path: &Path,
    generation: u64,
    read_only: bool,
    max_quarantine_bytes: u64,
    record_start: u64,
    reason: impl std::fmt::Display,
) -> Result<T> {
    quarantine_corrupt_wal(path, generation, read_only, max_quarantine_bytes)?;
    Err(HawDBError::Storage(format!(
        "WAL corruption at byte offset {record_start}: {reason}"
    )))
}

/// One decoded event from a WAL scan. Offsets are absolute
/// file offsets; `encoded_len` covers the framed bytes of the record.
pub enum WalCursorEvent<E = WalEntry> {
    Entry {
        entry: E,
        start_offset: u64,
        encoded_len: u64,
        payload_len: u64,
        payload_sha256: Sha256Digest,
    },
    /// Damage inside the durable prefix; recovery fails closed.
    Corrupt {
        offset: u64,
        reason: String,
    },
    /// An incomplete record or fragment chain at end of file; repairable
    /// only through the explicit doctor protocol by truncating to
    /// `valid_prefix_len`.
    TornTail {
        valid_prefix_len: u64,
        reason: String,
    },
    Eof,
}

/// Outcome of opening a WAL file and validating its generation header.
pub enum WalOpenOutcome {
    Cursor(Box<WalRecordCursor>),
    /// The file has no header at all (it is empty).
    MissingHeader,
    /// The header itself is incomplete at end of file.
    HeaderTorn {
        reason: String,
    },
    /// The header is present but invalid.
    HeaderCorrupt {
        reason: String,
    },
}

/// Reader over the single v1 binary WAL generation format.
pub struct WalRecordCursor {
    generation: u64,
    start_lsn: u64,
    reader: frame::BinaryWalReader<std::io::BufReader<File>>,
}

impl WalRecordCursor {
    pub fn open(path: &Path, max_record_bytes: Option<usize>) -> Result<WalOpenOutcome> {
        Self::read_header(File::open(path)?, max_record_bytes)
    }

    pub(crate) fn from_file(
        mut file: File,
        max_record_bytes: Option<usize>,
    ) -> Result<WalOpenOutcome> {
        std::io::Seek::rewind(&mut file)?;
        Self::read_header(file, max_record_bytes)
    }

    fn read_header(file: File, max_record_bytes: Option<usize>) -> Result<WalOpenOutcome> {
        let mut reader = std::io::BufReader::new(file);
        let mut header = [0u8; frame::WAL_BINARY_FILE_HEADER_BYTES];
        let mut filled = 0usize;
        while filled < header.len() {
            let read = std::io::Read::read(&mut reader, &mut header[filled..])?;
            if read == 0 {
                break;
            }
            filled += read;
        }
        if filled == 0 {
            return Ok(WalOpenOutcome::MissingHeader);
        }
        // A newer WAL format is not damage: refuse it before the torn or
        // corrupt header outcomes, which recovery and the doctor may repair.
        if let Some(refusal) = frame::binary_wal_header_format_refusal(&header[..filled]) {
            return Err(refusal);
        }
        if filled < header.len() {
            return Ok(WalOpenOutcome::HeaderTorn {
                reason: "binary WAL file header is truncated".to_string(),
            });
        }
        let (generation, start_lsn) = match frame::decode_binary_wal_header(&header) {
            Ok(header) => header,
            Err(error) => {
                return Ok(WalOpenOutcome::HeaderCorrupt {
                    reason: error.to_string(),
                });
            }
        };
        Ok(WalOpenOutcome::Cursor(Box::new(WalRecordCursor {
            generation,
            start_lsn,
            reader: frame::BinaryWalReader::new(reader, generation, max_record_bytes),
        })))
    }

    pub(crate) fn into_file(self) -> File {
        self.reader.into_reader().into_inner()
    }

    pub(crate) fn require_native_path(&self, path: &Path) -> Result<()> {
        if !self
            .reader
            .reader_ref()
            .get_ref()
            .matches_native_path(path)?
        {
            return Err(HawDBError::StorageIntegrity(
                "captured active WAL was replaced".into(),
            ));
        }
        Ok(())
    }

    pub const fn generation(&self) -> u64 {
        self.generation
    }

    /// Internal checkpoint reader. Header identity and both complete-record
    /// byte boundaries are captured under the sole WAL writer; the caller
    /// still verifies the expected contiguous LSN interval while consuming it.
    pub(crate) fn open_range(
        path: &Path,
        max_record_bytes: Option<usize>,
        generation: u64,
        start_lsn: u64,
        from_offset: u64,
        to_offset: u64,
    ) -> Result<Self> {
        let cursor = match Self::open(path, max_record_bytes)? {
            WalOpenOutcome::Cursor(cursor) => *cursor,
            _ => {
                return Err(HawDBError::StorageIntegrity(
                    "captured WAL has an invalid header".into(),
                ))
            }
        };
        if cursor.generation != generation || cursor.start_lsn != start_lsn {
            return Err(HawDBError::StorageIntegrity(
                "captured WAL header identity changed".into(),
            ));
        }
        let reader = cursor.reader.into_reader();
        if reader.get_ref().metadata()?.len() < to_offset {
            return Err(HawDBError::StorageIntegrity(
                "captured WAL interval lost previously committed bytes".into(),
            ));
        }
        // Reuse the counted handle whose header was checked. A pathname reopen
        // could select a different file after validation.
        Ok(Self {
            generation,
            start_lsn,
            reader: frame::BinaryWalReader::range(
                reader,
                generation,
                max_record_bytes,
                from_offset,
                to_offset,
            )?,
        })
    }

    pub const fn start_lsn(&self) -> u64 {
        self.start_lsn
    }

    #[allow(
        clippy::should_implement_trait,
        reason = "the fallible WAL event API reports an explicit Eof event"
    )]
    pub fn next(&mut self) -> Result<WalCursorEvent> {
        struct PendingChunkedTxn {
            lsn: u64,
            commit_epoch: u64,
            next_chunk_index: u32,
            start_offset: u64,
            payload_len: u64,
            hasher: hawdb_integrity::IntegrityHasher,
            ops: Vec<WalOp>,
        }

        let mut pending: Option<PendingChunkedTxn> = None;
        loop {
            match self.reader.next_event()? {
                frame::BinaryWalReadEvent::Record {
                    payload,
                    start_offset,
                    end_offset,
                } => {
                    let chunk_len = payload.len() as u64;
                    if let Some(active) = pending.as_mut() {
                        match binary::decode_binary_wal_frame_into(&payload, &mut active.ops)? {
                            binary::BinaryWalFrameDecode::BatchChunk {
                                lsn,
                                commit_epoch,
                                chunk_index,
                            } => {
                                if lsn != active.lsn
                                    || commit_epoch != active.commit_epoch
                                    || chunk_index != active.next_chunk_index
                                {
                                    return Ok(WalCursorEvent::Corrupt {
                                        offset: start_offset,
                                        reason: format!(
                                            "chunked WAL sequence mismatch: expected lsn={} epoch={} chunk={}, got lsn={lsn} epoch={commit_epoch} chunk={chunk_index}",
                                            active.lsn, active.commit_epoch, active.next_chunk_index
                                        ),
                                    });
                                }
                                let Some(next_chunk_index) = active.next_chunk_index.checked_add(1)
                                else {
                                    return Ok(WalCursorEvent::Corrupt {
                                        offset: start_offset,
                                        reason: "chunked WAL chunk_index overflow".to_string(),
                                    });
                                };
                                active.next_chunk_index = next_chunk_index;
                                active.payload_len = active.payload_len.saturating_add(chunk_len);
                                active.hasher.update(&payload);
                            }
                            binary::BinaryWalFrameDecode::BatchCommit {
                                lsn,
                                commit_epoch,
                                chunk_index,
                            } => {
                                if lsn != active.lsn
                                    || commit_epoch != active.commit_epoch
                                    || chunk_index != active.next_chunk_index
                                {
                                    return Ok(WalCursorEvent::Corrupt {
                                        offset: start_offset,
                                        reason: format!(
                                            "chunked WAL commit mismatch: expected lsn={} epoch={} chunk={}, got lsn={lsn} epoch={commit_epoch} chunk={chunk_index}",
                                            active.lsn, active.commit_epoch, active.next_chunk_index
                                        ),
                                    });
                                }
                                let mut completed = pending.take().expect("open chunked txn");
                                completed.payload_len =
                                    completed.payload_len.saturating_add(chunk_len);
                                completed.hasher.update(&payload);
                                let payload_sha256 = completed.hasher.finish().sha256;
                                return Ok(WalCursorEvent::Entry {
                                    entry: WalEntry {
                                        lsn: completed.lsn,
                                        op: WalOp::Batch(completed.ops),
                                    },
                                    start_offset: completed.start_offset,
                                    encoded_len: end_offset - completed.start_offset,
                                    payload_len: completed.payload_len,
                                    payload_sha256,
                                });
                            }
                            binary::BinaryWalFrameDecode::Entry { .. } => {
                                return Ok(WalCursorEvent::Corrupt {
                                    offset: start_offset,
                                    reason:
                                        "non-chunk WAL record interrupts an open chunked transaction"
                                            .to_string(),
                                });
                            }
                            binary::BinaryWalFrameDecode::Corrupt(reason) => {
                                return Ok(WalCursorEvent::Corrupt {
                                    offset: start_offset,
                                    reason,
                                });
                            }
                        }
                    } else {
                        let mut chunk_ops = Vec::new();
                        match binary::decode_binary_wal_frame_into(&payload, &mut chunk_ops)? {
                            binary::BinaryWalFrameDecode::Entry { entry, .. } => {
                                let payload_sha256 = hawdb_integrity::sha256(&payload);
                                return Ok(WalCursorEvent::Entry {
                                    entry,
                                    start_offset,
                                    encoded_len: end_offset - start_offset,
                                    payload_len: chunk_len,
                                    payload_sha256,
                                });
                            }
                            binary::BinaryWalFrameDecode::BatchChunk {
                                lsn,
                                commit_epoch,
                                chunk_index,
                            } => {
                                if chunk_index != 0 {
                                    return Ok(WalCursorEvent::Corrupt {
                                        offset: start_offset,
                                        reason: format!(
                                            "chunked WAL transaction starts with chunk_index {chunk_index}"
                                        ),
                                    });
                                }
                                let mut hasher = hawdb_integrity::IntegrityHasher::new();
                                hasher.update(&payload);
                                pending = Some(PendingChunkedTxn {
                                    lsn,
                                    commit_epoch,
                                    next_chunk_index: 1,
                                    start_offset,
                                    payload_len: chunk_len,
                                    hasher,
                                    ops: chunk_ops,
                                });
                            }
                            binary::BinaryWalFrameDecode::BatchCommit { .. } => {
                                return Ok(WalCursorEvent::Corrupt {
                                    offset: start_offset,
                                    reason: "chunked WAL commit record without preceding chunks"
                                        .to_string(),
                                });
                            }
                            binary::BinaryWalFrameDecode::Corrupt(reason) => {
                                return Ok(WalCursorEvent::Corrupt {
                                    offset: start_offset,
                                    reason,
                                });
                            }
                        }
                    }
                }
                frame::BinaryWalReadEvent::TornTail {
                    valid_prefix_len,
                    reason,
                } => {
                    let valid_prefix_len = pending
                        .as_ref()
                        .map_or(valid_prefix_len, |active| active.start_offset);
                    return Ok(WalCursorEvent::TornTail {
                        valid_prefix_len,
                        reason,
                    });
                }
                frame::BinaryWalReadEvent::Corrupt { offset, reason } => {
                    return Ok(WalCursorEvent::Corrupt { offset, reason });
                }
                frame::BinaryWalReadEvent::Eof => {
                    if let Some(active) = pending {
                        return Ok(WalCursorEvent::TornTail {
                            valid_prefix_len: active.start_offset,
                            reason: "incomplete chunked WAL transaction at end of file".to_string(),
                        });
                    }
                    return Ok(WalCursorEvent::Eof);
                }
            }
        }
    }
}

#[derive(Debug)]
pub struct WalEntry {
    pub lsn: u64,
    pub op: WalOp,
}

#[derive(Debug, Clone)]
pub enum WalOp {
    CreateNodeLabel {
        label: String,
    },
    CreateRelationshipType {
        rel_type: String,
    },
    CreateNodeTable {
        name: String,
    },
    CreateRelationshipTable {
        name: String,
    },
    CreateProperty {
        table_kind: TableKind,
        table: String,
        property: String,
        value_type: PropertyType,
        nullable: bool,
        /// Creation-time default. `Some` encodes as a distinct binary op code
        /// so binaries that predate defaults fail closed instead of dropping it.
        /// A defaulted property declared on a table with records lacking it
        /// is followed by `AlterPropertyState(Backfill)` in the same batch.
        /// Boxed so the rare defaulted declaration does not widen every op.
        default: Option<Box<DeclaredPropertyDefault>>,
    },
    AlterTableState {
        table_kind: TableKind,
        table: String,
        state: SchemaObjectState,
    },
    AlterPropertyState {
        table_kind: TableKind,
        table: String,
        property: String,
        state: SchemaObjectState,
    },
    /// Advances the durable resume cursor for an in-progress property
    /// `DEFAULT` backfill. Encoded as a distinct binary op code so older
    /// binaries fail closed instead of dropping the cursor.
    AdvancePropertyBackfillCursor {
        table_kind: TableKind,
        table: String,
        property: String,
        last_record_id: u64,
    },
    /// Attaches a creation-time default to an existing `Public` property
    /// descriptor. Encoded as a distinct binary op code so older binaries fail
    /// closed instead of dropping the default.
    SetPropertyDefault {
        table_kind: TableKind,
        table: String,
        property: String,
        default: Box<DeclaredPropertyDefault>,
    },
    GcTableDescriptor {
        table_kind: TableKind,
        table: String,
    },
    GcPropertyDescriptor {
        table_kind: TableKind,
        table: String,
        property: String,
    },
    CreateIndex {
        label: String,
        property: String,
    },
    CreateCompositeIndex {
        label: String,
        properties: Vec<String>,
    },
    CreateRangeIndex {
        label: String,
        property: String,
    },
    CreateFullTextIndex {
        label: String,
        property: String,
    },
    CreateUniqueConstraint {
        label: String,
        property: String,
    },
    CreateNodePropertyExistsConstraint {
        label: String,
        property: String,
    },
    CreateRelationshipUniqueConstraint {
        rel_type: String,
        property: String,
    },
    CreateRelationshipPropertyExistsConstraint {
        rel_type: String,
        property: String,
    },
    CreateNode {
        id: NodeId,
        label: String,
        properties: BTreeMap<String, Value>,
    },
    CreateRelationship {
        id: RelId,
        source: NodeId,
        target: NodeId,
        rel_type: String,
        properties: BTreeMap<String, Value>,
    },
    SetNodeProperty {
        id: NodeId,
        property: String,
        value: Value,
    },
    SetRelationshipProperty {
        id: RelId,
        property: String,
        value: Value,
    },
    DeleteNode {
        id: NodeId,
    },
    DeleteRelationship {
        id: RelId,
    },
    ProjectGraph {
        name: String,
        node_labels: Vec<String>,
        rel_types: Vec<String>,
        relationship_predicates:
            BTreeMap<String, crate::projection::ProjectedRelationshipPredicate>,
    },
    MarkInitialImportSource {
        source_fingerprint: String,
    },
    Relational {
        record: Arc<[u8]>,
    },
    RelationalSnapshot {
        record: Arc<[u8]>,
    },
    Append {
        record: Arc<[u8]>,
    },
    Batch(Vec<WalOp>),
}

impl WalOp {
    /// Whether adjacency must be rebuilt after committing this operation.
    /// Relationship properties count because adjacency entries may inline them;
    /// node properties, index DDL, and constraint DDL do not.
    pub fn changes_adjacency(&self) -> bool {
        match self {
            Self::Batch(operations) => operations.iter().any(Self::changes_adjacency),
            Self::SetNodeProperty { .. } => false,
            _ => self.changes_graph_data(),
        }
    }

    /// Whether committing this operation changes canonical graph data,
    /// property spill, or structural graph schema (excluding index-only and
    /// constraint-only DDL). Note that creating an index or constraint on a
    /// previously unknown label or relationship type still mutates the catalog,
    /// which the catalog reuse check catches separately.
    pub fn changes_graph_data(&self) -> bool {
        match self {
            Self::Batch(operations) => operations.iter().any(Self::changes_graph_data),
            Self::CreateIndex { .. }
            | Self::CreateCompositeIndex { .. }
            | Self::CreateRangeIndex { .. }
            | Self::CreateFullTextIndex { .. }
            | Self::CreateUniqueConstraint { .. }
            | Self::CreateNodePropertyExistsConstraint { .. }
            | Self::CreateRelationshipUniqueConstraint { .. }
            | Self::CreateRelationshipPropertyExistsConstraint { .. } => false,
            _ => self.changes_graph(),
        }
    }

    /// Whether committing this operation can change persistent property
    /// projection contents (graph data, structural graph schema, or index DDL,
    /// excluding constraint-only DDL).
    pub fn changes_property_projection(&self) -> bool {
        match self {
            Self::Batch(operations) => operations.iter().any(Self::changes_property_projection),
            Self::CreateUniqueConstraint { .. }
            | Self::CreateNodePropertyExistsConstraint { .. }
            | Self::CreateRelationshipUniqueConstraint { .. }
            | Self::CreateRelationshipPropertyExistsConstraint { .. } => false,
            _ => self.changes_graph(),
        }
    }

    /// Whether committing this operation changes graph data or graph schema.
    ///
    /// Node and relationship writes, graph DDL (labels, relationship types,
    /// node/relationship tables, property definitions and their states),
    /// graph indexes, constraints and projected graphs count. Relational rows,
    /// relational snapshots, append records and the initial-import marker do
    /// not. A batch counts if any member does.
    pub fn changes_graph(&self) -> bool {
        match self {
            WalOp::Batch(operations) => operations.iter().any(WalOp::changes_graph),
            WalOp::Relational { .. }
            | WalOp::RelationalSnapshot { .. }
            | WalOp::Append { .. }
            | WalOp::MarkInitialImportSource { .. } => false,
            WalOp::CreateNodeLabel { .. }
            | WalOp::CreateRelationshipType { .. }
            | WalOp::CreateNodeTable { .. }
            | WalOp::CreateRelationshipTable { .. }
            | WalOp::CreateProperty { .. }
            | WalOp::AlterTableState { .. }
            | WalOp::AlterPropertyState { .. }
            | WalOp::AdvancePropertyBackfillCursor { .. }
            | WalOp::SetPropertyDefault { .. }
            | WalOp::GcTableDescriptor { .. }
            | WalOp::GcPropertyDescriptor { .. }
            | WalOp::CreateIndex { .. }
            | WalOp::CreateCompositeIndex { .. }
            | WalOp::CreateRangeIndex { .. }
            | WalOp::CreateFullTextIndex { .. }
            | WalOp::CreateUniqueConstraint { .. }
            | WalOp::CreateNodePropertyExistsConstraint { .. }
            | WalOp::CreateRelationshipUniqueConstraint { .. }
            | WalOp::CreateRelationshipPropertyExistsConstraint { .. }
            | WalOp::CreateNode { .. }
            | WalOp::CreateRelationship { .. }
            | WalOp::SetNodeProperty { .. }
            | WalOp::SetRelationshipProperty { .. }
            | WalOp::DeleteNode { .. }
            | WalOp::DeleteRelationship { .. }
            | WalOp::ProjectGraph { .. } => true,
        }
    }
}

/// Validates graph property values before they enter the WAL or live state.
pub fn validate_wal_op_values(ops: &[WalOp]) -> Result<()> {
    for op in ops {
        match op {
            WalOp::CreateNode { properties, .. } | WalOp::CreateRelationship { properties, .. } => {
                for value in properties.values() {
                    validate_wal_value(value)?;
                }
            }
            WalOp::SetNodeProperty { value, .. } | WalOp::SetRelationshipProperty { value, .. } => {
                validate_wal_value(value)?;
            }
            WalOp::Batch(ops) => validate_wal_op_values(ops)?,
            _ => {}
        }
    }
    Ok(())
}

fn validate_wal_value(value: &Value) -> Result<()> {
    crate::canonical::validate_property_value(value).map_err(|error| {
        HawDBError::or_stop(&error, || {
            HawDBError::Storage(format!(
                "WAL value violates canonical storage limits: {error}"
            ))
        })
    })
}

impl WalEntry {
    #[doc(hidden)]
    pub fn encode(&self) -> Result<String> {
        let payload = match &self.op {
            WalOp::CreateNodeLabel { label } => {
                format!("create_node_label\t{}", encode_string(label))
            }
            WalOp::CreateRelationshipType { rel_type } => {
                format!("create_rel_type\t{}", encode_string(rel_type))
            }
            WalOp::CreateNodeTable { name } => {
                format!("create_node_table\t{}", encode_string(name))
            }
            WalOp::CreateRelationshipTable { name } => {
                format!("create_rel_table\t{}", encode_string(name))
            }
            WalOp::CreateProperty {
                table_kind,
                table,
                property,
                value_type,
                nullable,
                default,
            } => format!(
                "create_property\t{}\t{}\t{}\t{}\t{}{}",
                encode_table_kind(*table_kind),
                encode_string(table),
                encode_string(property),
                encode_property_type(*value_type),
                encode_nullable(*nullable),
                encode_create_property_extension(default.as_deref(), '\t')
            ),
            WalOp::AlterTableState {
                table_kind,
                table,
                state,
            } => format!(
                "alter_table_state\t{}\t{}\t{}",
                encode_table_kind(*table_kind),
                encode_string(table),
                encode_schema_object_state(*state)
            ),
            WalOp::AlterPropertyState {
                table_kind,
                table,
                property,
                state,
            } => format!(
                "alter_property_state\t{}\t{}\t{}\t{}",
                encode_table_kind(*table_kind),
                encode_string(table),
                encode_string(property),
                encode_schema_object_state(*state)
            ),
            WalOp::AdvancePropertyBackfillCursor {
                table_kind,
                table,
                property,
                last_record_id,
            } => format!(
                "advance_property_backfill_cursor\t{}\t{}\t{}\t{}",
                encode_table_kind(*table_kind),
                encode_string(table),
                encode_string(property),
                last_record_id
            ),
            WalOp::SetPropertyDefault {
                table_kind,
                table,
                property,
                default,
            } => format!(
                "set_property_default\t{}\t{}\t{}{}",
                encode_table_kind(*table_kind),
                encode_string(table),
                encode_string(property),
                encode_create_property_extension(Some(default), '\t')
            ),
            WalOp::GcTableDescriptor { table_kind, table } => format!(
                "gc_table_descriptor\t{}\t{}",
                encode_table_kind(*table_kind),
                encode_string(table)
            ),
            WalOp::GcPropertyDescriptor {
                table_kind,
                table,
                property,
            } => format!(
                "gc_property_descriptor\t{}\t{}\t{}",
                encode_table_kind(*table_kind),
                encode_string(table),
                encode_string(property)
            ),
            WalOp::CreateIndex { label, property } => format!(
                "create_index\t{}\t{}",
                encode_string(label),
                encode_string(property)
            ),
            WalOp::CreateCompositeIndex { label, properties } => format!(
                "create_composite_index\t{}\t{}",
                encode_string(label),
                encode_string_vec(properties)
            ),
            WalOp::CreateRangeIndex { label, property } => format!(
                "create_range_index\t{}\t{}",
                encode_string(label),
                encode_string(property)
            ),
            WalOp::CreateFullTextIndex { label, property } => format!(
                "create_fulltext_index\t{}\t{}",
                encode_string(label),
                encode_string(property)
            ),
            WalOp::CreateUniqueConstraint { label, property } => format!(
                "create_unique_constraint\t{}\t{}",
                encode_string(label),
                encode_string(property)
            ),
            WalOp::CreateNodePropertyExistsConstraint { label, property } => format!(
                "create_node_property_exists_constraint\t{}\t{}",
                encode_string(label),
                encode_string(property)
            ),
            WalOp::CreateRelationshipUniqueConstraint { rel_type, property } => format!(
                "create_relationship_unique_constraint\t{}\t{}",
                encode_string(rel_type),
                encode_string(property)
            ),
            WalOp::CreateRelationshipPropertyExistsConstraint { rel_type, property } => format!(
                "create_relationship_property_exists_constraint\t{}\t{}",
                encode_string(rel_type),
                encode_string(property)
            ),
            WalOp::CreateNode {
                id,
                label,
                properties,
            } => format!(
                "create_node\t{}\t{}\t{}",
                id.0,
                encode_string(label),
                encode_properties(properties)
            ),
            WalOp::CreateRelationship {
                id,
                source,
                target,
                rel_type,
                properties,
            } => format!(
                "create_rel\t{}\t{}\t{}\t{}\t{}",
                id.0,
                source.0,
                target.0,
                encode_string(rel_type),
                encode_properties(properties)
            ),
            WalOp::SetNodeProperty {
                id,
                property,
                value,
            } => format!(
                "set_node_property\t{}\t{}\t{}",
                id.0,
                encode_string(property),
                encode_value(value)
            ),
            WalOp::SetRelationshipProperty {
                id,
                property,
                value,
            } => format!(
                "set_rel_property\t{}\t{}\t{}",
                id.0,
                encode_string(property),
                encode_value(value)
            ),
            WalOp::DeleteNode { id } => {
                format!("delete_node\t{}", id.0)
            }
            WalOp::DeleteRelationship { id } => {
                format!("delete_rel\t{}", id.0)
            }
            WalOp::ProjectGraph {
                name,
                node_labels,
                rel_types,
                relationship_predicates,
            } => format!(
                "project_graph\t{}\t{}\t{}\t{}",
                encode_string(name),
                encode_string_vec(node_labels),
                encode_string_vec(rel_types),
                crate::projection::encode_projected_relationship_predicates(
                    relationship_predicates
                )
            ),
            WalOp::MarkInitialImportSource { source_fingerprint } => format!(
                "mark_initial_import_source\t{}",
                encode_string(source_fingerprint)
            ),
            WalOp::Relational { record } => {
                format!("relational\t{}", encode_bytes_base64(record))
            }
            WalOp::RelationalSnapshot { record } => {
                format!("relational_snapshot\t{}", encode_bytes_base64(record))
            }
            WalOp::Append { record } => {
                format!("append\t{}", encode_bytes_base64(record))
            }
            WalOp::Batch(ops) => {
                let encoded = ops
                    .iter()
                    .map(encode_wal_op_for_batch)
                    .collect::<Result<Vec<_>>>()?
                    .join("|");
                format!("batch\t{encoded}")
            }
        };
        let body = format!("{}\t{payload}", self.lsn);
        let checksum = checksum_bytes(body.as_bytes());
        Ok(format!("{body}\t{checksum}"))
    }
}

/// Pre-default descriptors keep their exact legacy text; defaulted ones append
/// the encoded default.
fn encode_create_property_extension(
    default: Option<&DeclaredPropertyDefault>,
    separator: char,
) -> String {
    default.map_or_else(String::new, |default| {
        format!(
            "{separator}{}{separator}{}",
            encode_property_default(&default.value),
            encode_value(&default.backfill_value)
        )
    })
}

fn encode_wal_op_for_batch(op: &WalOp) -> Result<String> {
    let encoded = match op {
        WalOp::CreateNodeLabel { label } => {
            format!("create_node_label,{}", encode_string(label))
        }
        WalOp::CreateRelationshipType { rel_type } => {
            format!("create_rel_type,{}", encode_string(rel_type))
        }
        WalOp::CreateNodeTable { name } => {
            format!("create_node_table,{}", encode_string(name))
        }
        WalOp::CreateRelationshipTable { name } => {
            format!("create_rel_table,{}", encode_string(name))
        }
        WalOp::CreateProperty {
            table_kind,
            table,
            property,
            value_type,
            nullable,
            default,
        } => format!(
            "create_property,{},{},{},{},{}{}",
            encode_table_kind(*table_kind),
            encode_string(table),
            encode_string(property),
            encode_property_type(*value_type),
            encode_nullable(*nullable),
            encode_create_property_extension(default.as_deref(), ',')
        ),
        WalOp::AlterTableState {
            table_kind,
            table,
            state,
        } => format!(
            "alter_table_state,{},{},{}",
            encode_table_kind(*table_kind),
            encode_string(table),
            encode_schema_object_state(*state)
        ),
        WalOp::AlterPropertyState {
            table_kind,
            table,
            property,
            state,
        } => format!(
            "alter_property_state,{},{},{},{}",
            encode_table_kind(*table_kind),
            encode_string(table),
            encode_string(property),
            encode_schema_object_state(*state)
        ),
        WalOp::AdvancePropertyBackfillCursor {
            table_kind,
            table,
            property,
            last_record_id,
        } => format!(
            "advance_property_backfill_cursor,{},{},{},{}",
            encode_table_kind(*table_kind),
            encode_string(table),
            encode_string(property),
            last_record_id
        ),
        WalOp::SetPropertyDefault {
            table_kind,
            table,
            property,
            default,
        } => format!(
            "set_property_default,{},{},{}{}",
            encode_table_kind(*table_kind),
            encode_string(table),
            encode_string(property),
            encode_create_property_extension(Some(default), ',')
        ),
        WalOp::GcTableDescriptor { table_kind, table } => {
            format!(
                "gc_table_descriptor,{},{}",
                encode_table_kind(*table_kind),
                encode_string(table)
            )
        }
        WalOp::GcPropertyDescriptor {
            table_kind,
            table,
            property,
        } => format!(
            "gc_property_descriptor,{},{},{}",
            encode_table_kind(*table_kind),
            encode_string(table),
            encode_string(property)
        ),
        WalOp::CreateIndex { label, property } => {
            format!(
                "create_index,{},{}",
                encode_string(label),
                encode_string(property)
            )
        }
        WalOp::CreateCompositeIndex { label, properties } => {
            format!(
                "create_composite_index,{},{}",
                encode_string(label),
                encode_string_vec(properties)
            )
        }
        WalOp::CreateRangeIndex { label, property } => {
            format!(
                "create_range_index,{},{}",
                encode_string(label),
                encode_string(property)
            )
        }
        WalOp::CreateFullTextIndex { label, property } => {
            format!(
                "create_fulltext_index,{},{}",
                encode_string(label),
                encode_string(property)
            )
        }
        WalOp::CreateUniqueConstraint { label, property } => {
            format!(
                "create_unique_constraint,{},{}",
                encode_string(label),
                encode_string(property)
            )
        }
        WalOp::CreateNodePropertyExistsConstraint { label, property } => {
            format!(
                "create_node_property_exists_constraint,{},{}",
                encode_string(label),
                encode_string(property)
            )
        }
        WalOp::CreateRelationshipUniqueConstraint { rel_type, property } => {
            format!(
                "create_relationship_unique_constraint,{},{}",
                encode_string(rel_type),
                encode_string(property)
            )
        }
        WalOp::CreateRelationshipPropertyExistsConstraint { rel_type, property } => {
            format!(
                "create_relationship_property_exists_constraint,{},{}",
                encode_string(rel_type),
                encode_string(property)
            )
        }
        WalOp::CreateNode {
            id,
            label,
            properties,
        } => format!(
            "create_node,{},{},{}",
            id.0,
            encode_string(label),
            encode_properties(properties)
        ),
        WalOp::CreateRelationship {
            id,
            source,
            target,
            rel_type,
            properties,
        } => format!(
            "create_rel,{},{},{},{},{}",
            id.0,
            source.0,
            target.0,
            encode_string(rel_type),
            encode_properties(properties)
        ),
        WalOp::SetNodeProperty {
            id,
            property,
            value,
        } => format!(
            "set_node_property,{},{},{}",
            id.0,
            encode_string(property),
            encode_value(value)
        ),
        WalOp::SetRelationshipProperty {
            id,
            property,
            value,
        } => format!(
            "set_rel_property,{},{},{}",
            id.0,
            encode_string(property),
            encode_value(value)
        ),
        WalOp::DeleteNode { id } => {
            format!("delete_node,{}", id.0)
        }
        WalOp::DeleteRelationship { id } => {
            format!("delete_rel,{}", id.0)
        }
        WalOp::ProjectGraph {
            name,
            node_labels,
            rel_types,
            relationship_predicates,
        } => format!(
            "project_graph,{},{},{},{}",
            encode_string(name),
            encode_string_vec(node_labels),
            encode_string_vec(rel_types),
            crate::projection::encode_projected_relationship_predicates(relationship_predicates)
        ),
        WalOp::MarkInitialImportSource { source_fingerprint } => format!(
            "mark_initial_import_source,{}",
            encode_string(source_fingerprint)
        ),
        WalOp::Relational { record } => {
            format!("relational,{}", encode_bytes_base64(record))
        }
        WalOp::RelationalSnapshot { record } => {
            format!("relational_snapshot,{}", encode_bytes_base64(record))
        }
        WalOp::Append { record } => {
            format!("append,{}", encode_bytes_base64(record))
        }
        WalOp::Batch(_) => {
            return Err(HawDBError::Storage(
                "nested WAL batches cannot be encoded".to_string(),
            ));
        }
    };
    Ok(encoded)
}

fn checksum_bytes(bytes: &[u8]) -> u64 {
    hawdb_integrity::checksum_u64(bytes)
}

fn encode_bytes_base64(input: &[u8]) -> String {
    const ALPHABET: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
    let mut output = String::with_capacity(input.len().div_ceil(3).saturating_mul(4));
    for chunk in input.chunks(3) {
        let first = chunk[0];
        let second = chunk.get(1).copied().unwrap_or(0);
        let third = chunk.get(2).copied().unwrap_or(0);
        output.push(ALPHABET[(first >> 2) as usize] as char);
        output.push(ALPHABET[(((first & 0x03) << 4) | (second >> 4)) as usize] as char);
        output.push(if chunk.len() > 1 {
            ALPHABET[(((second & 0x0f) << 2) | (third >> 6)) as usize] as char
        } else {
            '='
        });
        output.push(if chunk.len() > 2 {
            ALPHABET[(third & 0x3f) as usize] as char
        } else {
            '='
        });
    }
    output
}

/// Applies a WAL op to a copy-on-write node/relationship snapshot.
pub fn apply_wal_op_to_snapshot(
    catalog: &Catalog,
    nodes: &mut impl crate::cow::NodeRecordWrite,
    relationships: &mut crate::cow::CowRelMap,
    op: &WalOp,
) {
    match op {
        WalOp::CreateNode {
            id,
            label,
            properties,
        } => {
            if let Some(label_id) = catalog.label_id(label) {
                nodes.insert(
                    *id,
                    NodeRecord {
                        id: *id,
                        labels: BTreeSet::from([label_id]),
                        properties: properties.clone(),
                    },
                );
            }
        }
        WalOp::SetNodeProperty {
            id,
            property,
            value,
        } => {
            if let Some(mut node) = nodes.get_mut(id) {
                node.properties.insert(property.clone(), value.clone());
            }
        }
        WalOp::SetRelationshipProperty {
            id,
            property,
            value,
        } => {
            if let Some(mut relationship) = relationships.get_mut(id) {
                relationship
                    .properties
                    .insert(property.clone(), value.clone());
            }
        }
        WalOp::DeleteNode { id } => {
            nodes.remove(id);
        }
        WalOp::CreateRelationship {
            id,
            source,
            target,
            rel_type,
            properties,
        } => {
            if let Some(rel_type_id) = catalog.rel_type_id(rel_type) {
                relationships.insert(
                    *id,
                    RelRecord {
                        id: *id,
                        source: *source,
                        target: *target,
                        rel_type: rel_type_id,
                        properties: properties.clone(),
                    },
                );
            }
        }
        WalOp::DeleteRelationship { id } => {
            relationships.remove(id);
        }
        WalOp::Batch(ops) => {
            for op in ops {
                apply_wal_op_to_snapshot(catalog, nodes, relationships, op);
            }
        }
        WalOp::CreateNodeLabel { .. }
        | WalOp::CreateRelationshipType { .. }
        | WalOp::CreateNodeTable { .. }
        | WalOp::CreateRelationshipTable { .. }
        | WalOp::CreateProperty { .. }
        | WalOp::AlterTableState { .. }
        | WalOp::AlterPropertyState { .. }
        | WalOp::AdvancePropertyBackfillCursor { .. }
        | WalOp::SetPropertyDefault { .. }
        | WalOp::GcTableDescriptor { .. }
        | WalOp::GcPropertyDescriptor { .. }
        | WalOp::CreateIndex { .. }
        | WalOp::CreateCompositeIndex { .. }
        | WalOp::CreateRangeIndex { .. }
        | WalOp::CreateFullTextIndex { .. }
        | WalOp::CreateUniqueConstraint { .. }
        | WalOp::CreateNodePropertyExistsConstraint { .. }
        | WalOp::CreateRelationshipUniqueConstraint { .. }
        | WalOp::CreateRelationshipPropertyExistsConstraint { .. }
        | WalOp::ProjectGraph { .. }
        | WalOp::MarkInitialImportSource { .. }
        | WalOp::Relational { .. }
        | WalOp::RelationalSnapshot { .. }
        | WalOp::Append { .. } => {}
    }
}
