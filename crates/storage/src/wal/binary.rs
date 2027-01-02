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

//! Binary record and op codec for the WAL (spec §3.4.3 + §3.5.1).
//!
//! # Record envelope
//!
//! One framed record (the payload of a fragment chain) carries one WAL
//! entry:
//!
//! ```text
//! lsn (8B LE) | record kind (1B) | commit_epoch (8B LE) | op_count (4B LE) | op frames
//! ```
//!
//! The LSN stays per record, as a fixed field ahead of the §3.4.3 batch
//! payload `commit_epoch (8B LE) | op_count (4B LE) | ops`, preserving the
//! existing LSN-contiguity checks. Record kind 0 is a single op
//! (`op_count` must be 1); kind 1 is a `WalOp::Batch`, whose children are
//! the op frames (`op_count` = child count), so `Batch([op])` and a bare
//! `op` stay distinguishable. Kinds 2 (`BATCH_CHUNK`) and 3 (`BATCH_COMMIT`)
//! carry a multi-record atomic `WalOp::Batch` when the combined batch exceeds
//! `max_wal_record_bytes` while every individual operation fits; their header
//! appends `chunk_index (4B LE)` after `op_count`, shares `lsn` and
//! `commit_epoch` across all chunks, and commits atomically only once the
//! final `BATCH_COMMIT` chunk is complete (an incomplete prefix at EOF is a
//! torn tail anchored at chunk 0). The commit epoch is advisory for replay —
//! recovery derives commit epochs from LSN order exactly as before — and
//! is recorded for cross-tool debugging per §3.4.3.
//!
//! # Op frames
//!
//! ```text
//! op frame := varint op_code | varint body_len | body
//! body     := field-tagged fields (wire module); unknown field ids are
//!             skipped by wire type, unknown op codes fail closed
//! ```
//!
//! # Op-code and field-id table (append-only forever)
//!
//! Op codes and field ids are stable storage identifiers: never renumber,
//! never reuse. New ops take the next free code; new fields take the next
//! free id within their op. `WalOp::Batch` has no op code — it is the
//! record-kind-1 envelope.
//!
//! | code | op                                        | fields                                                                 |
//! |------|-------------------------------------------|------------------------------------------------------------------------|
//! | 1    | CreateNodeLabel                           | 1 label:str                                                            |
//! | 2    | CreateRelationshipType                    | 1 rel_type:str                                                         |
//! | 3    | CreateNodeTable                           | 1 name:str                                                             |
//! | 4    | CreateRelationshipTable                   | 1 name:str                                                             |
//! | 5    | CreateProperty                            | 1 table_kind:varint, 2 table:str, 3 property:str, 4 value_type:varint, 5 nullable:varint |
//! | 6    | AlterTableState                           | 1 table_kind:varint, 2 table:str, 3 state:varint                       |
//! | 7    | AlterPropertyState                        | 1 table_kind:varint, 2 table:str, 3 property:str, 4 state:varint       |
//! | 8    | GcTableDescriptor                         | 1 table_kind:varint, 2 table:str                                       |
//! | 9    | GcPropertyDescriptor                      | 1 table_kind:varint, 2 table:str, 3 property:str                       |
//! | 10   | CreateIndex                               | 1 label:str, 2 property:str                                            |
//! | 11   | CreateCompositeIndex                      | 1 label:str, 2 property:str (repeated)                                 |
//! | 12   | CreateRangeIndex                          | 1 label:str, 2 property:str                                            |
//! | 13   | CreateFullTextIndex                       | 1 label:str, 2 property:str                                            |
//! | 14   | CreateUniqueConstraint                    | 1 label:str, 2 property:str                                            |
//! | 15   | CreateNodePropertyExistsConstraint        | 1 label:str, 2 property:str                                            |
//! | 16   | CreateRelationshipUniqueConstraint        | 1 rel_type:str, 2 property:str                                         |
//! | 17   | CreateRelationshipPropertyExistsConstraint| 1 rel_type:str, 2 property:str                                         |
//! | 18   | CreateNode                                | 1 id:varint, 2 label:str, 3 property_entry:msg (repeated)              |
//! | 19   | CreateRelationship                        | 1 id:varint, 2 source:varint, 3 target:varint, 4 rel_type:str, 5 property_entry:msg (repeated) |
//! | 20   | SetNodeProperty                           | 1 id:varint, 2 property:str, 3 value:msg                               |
//! | 21   | SetRelationshipProperty                   | 1 id:varint, 2 property:str, 3 value:msg                               |
//! | 22   | DeleteNode                                | 1 id:varint                                                            |
//! | 23   | DeleteRelationship                        | 1 id:varint                                                            |
//! | 24   | ProjectGraph                              | 1 name:str, 2 node_label:str (repeated), 3 rel_type:str (repeated), 4 relationship_predicates:str |
//! | 25   | MarkInitialImportSource                   | 1 source_fingerprint:str                                               |
//! | 26   | Relational                                | 1 record:bytes                                                         |
//! | 27   | RelationalSnapshot                        | 1 record:bytes                                                         |
//! | 28   | Append                                    | 1 record:bytes                                                         |
//! | 29   | CreatePropertyWithDefault                 | fields 1-5 as CreateProperty, 6 default_kind:varint (0 constant, 1 current_timestamp), 7 default_value:msg (constant only), 8 backfill_value:msg |
//! | 30   | AdvancePropertyBackfillCursor             | 1 table_kind:varint, 2 table:str, 3 property:str, 4 last_record_id:varint |
//! | 31   | SetPropertyDefault                        | 1 table_kind:varint, 2 table:str, 3 property:str, 4 default_kind:varint, 5 default_value:msg (constant only), 6 backfill_value:msg |
//!
//! Nested messages:
//!
//! - property_entry: `1 key:str, 2 value:msg`
//! - value: the encoder writes one kind of value using
//!   `1 null:varint(0), 2 bool:varint, 3 int:varint(zigzag),
//!   4 float:fixed64(bits), 5 string:str, 6 element:msg (repeated, list),
//!   7 map_entry:msg (repeated, property_entry shape), 8 binary:bytes,
//!   9 uuid:bytes (exactly 16 raw UUID bytes, not a string)`.
//!   Empty lists and maps use one zero-length field 6 or 7 respectively.
//!
//! Enum wire values (append-only): TableKind Node=0 Relationship=1;
//! PropertyType Any=0 Bool=1 Int=2 Float=3 String=4 List=5 Text=6;
//! SchemaObjectState DeleteOnly=0 WriteOnly=1 Backfill=2 Validating=3
//! Public=4 Gc=5.

use super::wire::{
    decode_fixed64, decode_len_body, decode_string_body, decode_tag, decode_varint_u64,
    encode_fixed64_field, encode_len_field, encode_string_field, encode_tag, encode_varint_field,
    encode_varint_u64, skip_field, zigzag_decode_i64, zigzag_encode_i64, WIRE_TYPE_FIXED64,
    WIRE_TYPE_LEN, WIRE_TYPE_VARINT,
};
use super::{validate_wal_op_values, WalEntry, WalOp};
use crate::canonical::MAX_VALUE_DEPTH;
use crate::{NodeId, RelId};
use hawdb_core::Value;
use hawdb_core::{HawDBError, Result};
use hawdb_core::{PropertyType, SchemaObjectState, TableKind};
use std::collections::BTreeMap;
use std::sync::Arc;

#[cfg(test)]
mod checkpoint;

mod checkpoint_decode;
mod op_decode;
mod record_decode;
mod value_decode;
pub(crate) use checkpoint_decode::decode_binary_wal_frame_into_with_work_context;
#[cfg(test)]
pub(crate) use checkpoint_decode::decode_binary_wal_record_with_work_context;

const RECORD_KIND_SINGLE: u8 = 0;
const RECORD_KIND_BATCH: u8 = 1;
/// Non-final chunk of a multi-record atomic batch transaction (#2160).
/// Layout: `lsn (8B LE) | kind=2 (1B) | commit_epoch (8B LE) | op_count (4B LE) | chunk_index (4B LE) | op frames`.
/// All chunks share the transaction's LSN and commit epoch; an incomplete
/// sequence without a matching `RECORD_KIND_BATCH_COMMIT` is a torn tail.
const RECORD_KIND_BATCH_CHUNK: u8 = 2;
/// Final committing chunk of a multi-record atomic batch transaction (#2160).
const RECORD_KIND_BATCH_COMMIT: u8 = 3;
const STANDARD_ENVELOPE_BYTES: usize = 21;
const CHUNK_ENVELOPE_BYTES: usize = 25;

const OP_CREATE_NODE_LABEL: u64 = 1;
const OP_CREATE_RELATIONSHIP_TYPE: u64 = 2;
const OP_CREATE_NODE_TABLE: u64 = 3;
const OP_CREATE_RELATIONSHIP_TABLE: u64 = 4;
const OP_CREATE_PROPERTY: u64 = 5;
const OP_ALTER_TABLE_STATE: u64 = 6;
const OP_ALTER_PROPERTY_STATE: u64 = 7;
const OP_GC_TABLE_DESCRIPTOR: u64 = 8;
const OP_GC_PROPERTY_DESCRIPTOR: u64 = 9;
const OP_CREATE_INDEX: u64 = 10;
const OP_CREATE_COMPOSITE_INDEX: u64 = 11;
const OP_CREATE_RANGE_INDEX: u64 = 12;
const OP_CREATE_FULL_TEXT_INDEX: u64 = 13;
const OP_CREATE_UNIQUE_CONSTRAINT: u64 = 14;
const OP_CREATE_NODE_PROPERTY_EXISTS_CONSTRAINT: u64 = 15;
const OP_CREATE_RELATIONSHIP_UNIQUE_CONSTRAINT: u64 = 16;
const OP_CREATE_RELATIONSHIP_PROPERTY_EXISTS_CONSTRAINT: u64 = 17;
const OP_CREATE_NODE: u64 = 18;
const OP_CREATE_RELATIONSHIP: u64 = 19;
const OP_SET_NODE_PROPERTY: u64 = 20;
const OP_SET_RELATIONSHIP_PROPERTY: u64 = 21;
const OP_DELETE_NODE: u64 = 22;
const OP_DELETE_RELATIONSHIP: u64 = 23;
const OP_PROJECT_GRAPH: u64 = 24;
const OP_MARK_INITIAL_IMPORT_SOURCE: u64 = 25;
const OP_RELATIONAL: u64 = 26;
const OP_RELATIONAL_SNAPSHOT: u64 = 27;
const OP_APPEND: u64 = 28;
/// A defaulted `CreateProperty`. Undefaulted descriptors keep op code 5 and
/// their exact pre-default bytes; a separate code makes older binaries fail
/// closed ("unknown WAL op code") instead of skipping the default field.
const OP_CREATE_PROPERTY_WITH_DEFAULT: u64 = 29;
/// Durable resume cursor for an in-progress property `DEFAULT` backfill.
/// Separate op code so older binaries fail closed instead of dropping it.
const OP_ADVANCE_PROPERTY_BACKFILL_CURSOR: u64 = 30;
/// Attaches a creation-time default to an existing property descriptor.
/// Separate op code so older binaries fail closed instead of dropping it.
const OP_SET_PROPERTY_DEFAULT: u64 = 31;
const PROPERTY_DEFAULT_KIND_CONSTANT: u64 = 0;
const PROPERTY_DEFAULT_KIND_CURRENT_TIMESTAMP: u64 = 1;

const VALUE_FIELD_NULL: u32 = 1;
const VALUE_FIELD_BOOL: u32 = 2;
const VALUE_FIELD_INT: u32 = 3;
const VALUE_FIELD_FLOAT: u32 = 4;
const VALUE_FIELD_STRING: u32 = 5;
const VALUE_FIELD_ELEMENT: u32 = 6;
const VALUE_FIELD_MAP_ENTRY: u32 = 7;
const VALUE_FIELD_BINARY: u32 = 8;
const VALUE_FIELD_UUID: u32 = 9;
const VALUE_FIELD_VECTOR: u32 = 10;
const VALUE_FIELD_DECIMAL: u32 = 16;
// Temporal values carry the fixed-width `hawdb_core::temporal::codec` payload.
// Binaries without these fields skip them and then reject the value message
// as empty, so older readers fail closed.
const VALUE_FIELD_DATE: u32 = 11;
const VALUE_FIELD_LOCAL_TIME: u32 = 12;
const VALUE_FIELD_LOCAL_DATETIME: u32 = 13;
const VALUE_FIELD_DATETIME: u32 = 14;
const VALUE_FIELD_DURATION: u32 = 15;

fn temporal_value_field(kind: hawdb_core::temporal::codec::TemporalValueKind) -> u32 {
    use hawdb_core::temporal::codec::TemporalValueKind as Kind;
    match kind {
        Kind::Date => VALUE_FIELD_DATE,
        Kind::LocalTime => VALUE_FIELD_LOCAL_TIME,
        Kind::LocalDateTime => VALUE_FIELD_LOCAL_DATETIME,
        Kind::DateTime => VALUE_FIELD_DATETIME,
        Kind::Duration => VALUE_FIELD_DURATION,
    }
}

fn temporal_value_kind(field: u32) -> Option<hawdb_core::temporal::codec::TemporalValueKind> {
    hawdb_core::temporal::codec::TemporalValueKind::ALL
        .into_iter()
        .find(|kind| temporal_value_field(*kind) == field)
}

const ENTRY_FIELD_KEY: u32 = 1;
const ENTRY_FIELD_VALUE: u32 = 2;

pub enum BinaryWalRecordDecode<E = WalEntry> {
    Entry { entry: E, commit_epoch: u64 },
    Corrupt(String),
}

pub(crate) enum BinaryWalFrameDecode<E = WalEntry> {
    Entry {
        entry: E,
        commit_epoch: u64,
    },
    BatchChunk {
        lsn: u64,
        commit_epoch: u64,
        chunk_index: u32,
    },
    BatchCommit {
        lsn: u64,
        commit_epoch: u64,
        chunk_index: u32,
    },
    Corrupt(String),
}

pub(crate) enum EncodedWalCommit {
    SingleRecord(Vec<u8>),
    ChunkedRecords(Vec<Vec<u8>>),
}

/// Immutable operation bytes prepared without a live WAL position. The
/// sequencer binds only LSN/epoch; framing, admission and sync remain there.
#[derive(Debug)]
pub(crate) struct PreparedWalBatch {
    bytes: Vec<u8>,
    operation_count: u32,
    changes_adjacency: bool,
}

#[cfg(target_pointer_width = "64")]
const _: () = assert!(std::mem::size_of::<PreparedWalBatch>() == 32);

impl PreparedWalBatch {
    pub(crate) fn prepare(ops: &[WalOp]) -> Result<Self> {
        validate_wal_op_values(ops)?;
        let count = u32::try_from(ops.len())
            .map_err(|_| HawDBError::Storage("WAL operation count overflows u32".into()))?;
        let mut bytes = Vec::with_capacity(64);
        bytes.extend_from_slice(&0u64.to_le_bytes());
        bytes.push(RECORD_KIND_BATCH);
        bytes.extend_from_slice(&0u64.to_le_bytes());
        bytes.extend_from_slice(&count.to_le_bytes());
        let mut changes_adjacency = false;
        let mut buffers = MessageEncodeBuffers::default();
        for op in ops {
            encode_op_frame(op, &mut bytes, &mut buffers)?;
            // Classify while each operation is already resident for encoding.
            // A node-property batch otherwise needs another full scan at commit.
            changes_adjacency = changes_adjacency || op.changes_adjacency();
        }
        Ok(Self {
            bytes,
            operation_count: count,
            changes_adjacency,
        })
    }

    pub(crate) fn operation_count(&self) -> usize {
        self.operation_count as usize
    }

    pub(crate) fn changes_adjacency(&self) -> bool {
        self.changes_adjacency
    }

    pub(crate) fn bind(mut self, lsn: u64, commit_epoch: u64) -> Vec<u8> {
        self.bytes[..8].copy_from_slice(&lsn.to_le_bytes());
        self.bytes[9..17].copy_from_slice(&commit_epoch.to_le_bytes());
        self.bytes
    }
}

/// Splits an already-encoded `RECORD_KIND_BATCH` payload into atomic
/// `RECORD_KIND_BATCH_CHUNK` + `RECORD_KIND_BATCH_COMMIT` records whenever the
/// combined batch exceeds `max_record_bytes` and every individual operation
/// fits within `max_record_bytes` (#2160).
///
/// Returns `Ok(SingleRecord)` unchanged when the batch fits within the limit
/// (or when no limit is configured). Returns `Err((requested, maximum))` when
/// a single operation exceeds `max_record_bytes`, so callers refuse with the
/// typed `WalRecordLimitExceeded` before writing any byte.
pub(crate) fn split_encoded_batch_into_chunks(
    payload: Vec<u8>,
    max_record_bytes: Option<usize>,
) -> std::result::Result<EncodedWalCommit, (usize, usize)> {
    let Some(limit) = max_record_bytes else {
        return Ok(EncodedWalCommit::SingleRecord(payload));
    };
    if payload.len() <= limit {
        return Ok(EncodedWalCommit::SingleRecord(payload));
    }
    debug_assert!(payload.len() >= STANDARD_ENVELOPE_BYTES);
    debug_assert_eq!(payload[8], RECORD_KIND_BATCH);
    let lsn = &payload[0..8];
    let commit_epoch = &payload[9..17];
    let op_count = u32::from_le_bytes(payload[17..21].try_into().expect("4-byte op count"));
    if op_count <= 1 {
        return Err((payload.len(), limit));
    }
    let mut pos = STANDARD_ENVELOPE_BYTES;
    let mut frame_ranges = Vec::with_capacity(op_count as usize);
    for _ in 0..op_count {
        let start = pos;
        let _ = decode_varint_u64(&payload, &mut pos).expect("encoded op code");
        let _ = decode_len_body(&payload, &mut pos).expect("encoded op body");
        let frame_len = pos - start;
        let single_chunk_bytes = CHUNK_ENVELOPE_BYTES.saturating_add(frame_len);
        if single_chunk_bytes > limit {
            return Err((single_chunk_bytes, limit));
        }
        frame_ranges.push((start, pos));
    }
    debug_assert_eq!(pos, payload.len());
    let mut chunk_bounds: Vec<(usize, usize, u32)> = Vec::new();
    let mut chunk_start = frame_ranges[0].0;
    let mut chunk_end = frame_ranges[0].1;
    let mut chunk_ops = 1u32;
    for &(start, end) in &frame_ranges[1..] {
        let candidate_bytes = CHUNK_ENVELOPE_BYTES.saturating_add(end - chunk_start);
        if candidate_bytes <= limit {
            chunk_end = end;
            chunk_ops += 1;
        } else {
            chunk_bounds.push((chunk_start, chunk_end, chunk_ops));
            chunk_start = start;
            chunk_end = end;
            chunk_ops = 1;
        }
    }
    chunk_bounds.push((chunk_start, chunk_end, chunk_ops));
    debug_assert!(chunk_bounds.len() >= 2);
    let last_index = chunk_bounds.len() - 1;
    let mut chunks = Vec::with_capacity(chunk_bounds.len());
    for (index, (start, end, count)) in chunk_bounds.into_iter().enumerate() {
        let chunk_index = u32::try_from(index).expect("chunk index fits in u32");
        let kind = if index == last_index {
            RECORD_KIND_BATCH_COMMIT
        } else {
            RECORD_KIND_BATCH_CHUNK
        };
        let mut chunk = Vec::with_capacity(CHUNK_ENVELOPE_BYTES + (end - start));
        chunk.extend_from_slice(lsn);
        chunk.push(kind);
        chunk.extend_from_slice(commit_epoch);
        chunk.extend_from_slice(&count.to_le_bytes());
        chunk.extend_from_slice(&chunk_index.to_le_bytes());
        chunk.extend_from_slice(&payload[start..end]);
        chunks.push(chunk);
    }
    Ok(EncodedWalCommit::ChunkedRecords(chunks))
}

pub fn encode_binary_wal_record(entry: &WalEntry, commit_epoch: u64) -> Result<Vec<u8>> {
    match &entry.op {
        WalOp::Batch(ops) => encode_binary_wal_batch(entry.lsn, ops, commit_epoch),
        op => encode_binary_wal_single(entry.lsn, op, commit_epoch),
    }
}

pub(crate) fn encode_binary_wal_single(lsn: u64, op: &WalOp, commit_epoch: u64) -> Result<Vec<u8>> {
    let mut out = Vec::new();
    encode_binary_wal_single_into(lsn, op, commit_epoch, &mut out)?;
    Ok(out)
}

pub(crate) fn encode_binary_wal_single_into(
    lsn: u64,
    op: &WalOp,
    commit_epoch: u64,
    out: &mut Vec<u8>,
) -> Result<()> {
    validate_wal_op_values(std::slice::from_ref(op))?;
    out.clear();
    if out.capacity() < 64 {
        out.reserve(64);
    }
    out.extend_from_slice(&lsn.to_le_bytes());
    out.push(RECORD_KIND_SINGLE);
    out.extend_from_slice(&commit_epoch.to_le_bytes());
    out.extend_from_slice(&1u32.to_le_bytes());
    let mut buffers = MessageEncodeBuffers::default();
    encode_op_frame(op, out, &mut buffers)?;
    Ok(())
}

pub(crate) fn encode_binary_wal_batch(
    lsn: u64,
    ops: &[WalOp],
    commit_epoch: u64,
) -> Result<Vec<u8>> {
    let mut out = Vec::new();
    encode_binary_wal_batch_into(lsn, ops, commit_epoch, &mut out)?;
    Ok(out)
}

pub(crate) fn encode_binary_wal_batch_into(
    lsn: u64,
    ops: &[WalOp],
    commit_epoch: u64,
    out: &mut Vec<u8>,
) -> Result<()> {
    validate_wal_op_values(ops)?;
    let count = u32::try_from(ops.len())
        .map_err(|_| HawDBError::Storage("WAL operation count overflows u32".into()))?;
    out.clear();
    if out.capacity() < 64 {
        out.reserve(64);
    }
    out.extend_from_slice(&lsn.to_le_bytes());
    out.push(RECORD_KIND_BATCH);
    out.extend_from_slice(&commit_epoch.to_le_bytes());
    out.extend_from_slice(&count.to_le_bytes());
    let mut buffers = MessageEncodeBuffers::default();
    for op in ops {
        encode_op_frame(op, out, &mut buffers)?;
    }
    Ok(())
}

pub fn decode_binary_wal_record(bytes: &[u8]) -> Result<BinaryWalRecordDecode> {
    match decode_binary_wal_record_inner(bytes) {
        Ok(decoded) => Ok(decoded),
        Err(HawDBError::Storage(reason)) => Ok(BinaryWalRecordDecode::Corrupt(reason)),
        Err(error) => Err(error),
    }
}

pub(crate) fn decode_binary_wal_frame_into(
    bytes: &[u8],
    chunk_ops: &mut Vec<WalOp>,
) -> Result<BinaryWalFrameDecode> {
    match record_decode::decode_frame_record_into(bytes, &OrdinaryOpDecoder, chunk_ops) {
        Ok(decoded) => Ok(decoded),
        Err(HawDBError::Storage(reason)) => Ok(BinaryWalFrameDecode::Corrupt(reason)),
        Err(error) => Err(error),
    }
}

fn decode_binary_wal_record_inner(bytes: &[u8]) -> Result<BinaryWalRecordDecode> {
    record_decode::decode_record(bytes, &OrdinaryOpDecoder)
}

// Bound cached scratch between operations or collection entries. Oversized
// values must not retain their capacity solely for later siblings.
const MAX_RETAINED_MESSAGE_BUFFER_BYTES: usize = 64 * 1024;

#[derive(Default)]
struct MessageEncodeBuffers {
    body: Vec<u8>,
    value: Vec<u8>,
    prop_entry: Vec<u8>,
}

impl MessageEncodeBuffers {
    fn release_large_buffers(&mut self) {
        for buffer in [&mut self.body, &mut self.value, &mut self.prop_entry] {
            release_large_message_buffer(buffer);
        }
    }
}

fn release_large_message_buffer(buffer: &mut Vec<u8>) {
    if buffer.capacity() > MAX_RETAINED_MESSAGE_BUFFER_BYTES {
        *buffer = Vec::new();
    }
}

fn prepare_value_buffer(buffer: &mut Vec<u8>, value: &Value) {
    // Match the former fresh-buffer lifetime before recursion. Retaining a
    // preceding scalar's capacity at every ancestor would inflate deep values.
    let recursive = match value {
        Value::List(values) => !values.is_empty(),
        Value::Map(values) => !values.is_empty(),
        _ => false,
    };
    if recursive {
        *buffer = Vec::new();
    } else {
        buffer.clear();
    }
}

fn encode_op_frame(
    op: &WalOp,
    out: &mut Vec<u8>,
    buffers: &mut MessageEncodeBuffers,
) -> Result<()> {
    let direct_record = match op {
        WalOp::Relational { record } => Some((OP_RELATIONAL, record.as_ref())),
        WalOp::RelationalSnapshot { record } => Some((OP_RELATIONAL_SNAPSHOT, record.as_ref())),
        WalOp::Append { record } => Some((OP_APPEND, record.as_ref())),
        _ => None,
    };
    if let Some((op_code, record)) = direct_record {
        // Matches `encode_len_field(1, record, body)`: field tag `(1 << 3) | WIRE_TYPE_LEN`
        // is a single byte (0x0a), followed by varint(record.len()) and `record`.
        let mut prefix = [0u8; 11];
        prefix[0] = ((1_u8) << 3) | WIRE_TYPE_LEN;
        let mut prefix_len = 1_usize;
        let mut remaining = record.len() as u64;
        loop {
            let mut byte = (remaining & 0x7f) as u8;
            remaining >>= 7;
            if remaining != 0 {
                byte |= 0x80;
            }
            prefix[prefix_len] = byte;
            prefix_len += 1;
            if remaining == 0 {
                break;
            }
        }
        let body_len = prefix_len + record.len();
        out.reserve(10 + 10 + body_len);
        encode_varint_u64(op_code, out);
        encode_varint_u64(body_len as u64, out);
        out.extend_from_slice(&prefix[..prefix_len]);
        out.extend_from_slice(record);
        return Ok(());
    }
    buffers.body.clear();
    let op_code = encode_op_body_into(
        op,
        &mut buffers.body,
        &mut buffers.value,
        &mut buffers.prop_entry,
    )?;
    encode_varint_u64(op_code, out);
    encode_varint_u64(buffers.body.len() as u64, out);
    out.extend_from_slice(&buffers.body);
    buffers.release_large_buffers();
    Ok(())
}

fn table_kind_code(kind: TableKind) -> u64 {
    match kind {
        TableKind::Node => 0,
        TableKind::Relationship => 1,
    }
}

fn decode_table_kind_code(code: u64) -> Result<TableKind> {
    match code {
        0 => Ok(TableKind::Node),
        1 => Ok(TableKind::Relationship),
        code => Err(HawDBError::Storage(format!("invalid table kind: {code}"))),
    }
}

fn property_type_code(value_type: PropertyType) -> u64 {
    match value_type {
        PropertyType::Any => 0,
        PropertyType::Bool => 1,
        PropertyType::Int => 2,
        PropertyType::Float => 3,
        PropertyType::String => 4,
        PropertyType::List => 5,
        PropertyType::Text => 6,
        PropertyType::Vector(dimension) => (u64::from(dimension.get()) << 8) | 7,
    }
}

fn decode_property_type_code(code: u64) -> Result<PropertyType> {
    match code {
        0 => Ok(PropertyType::Any),
        1 => Ok(PropertyType::Bool),
        2 => Ok(PropertyType::Int),
        3 => Ok(PropertyType::Float),
        4 => Ok(PropertyType::String),
        5 => Ok(PropertyType::List),
        6 => Ok(PropertyType::Text),
        code if code & 0xff == 7 => u32::try_from(code >> 8)
            .ok()
            .and_then(hawdb_core::VectorDimension::new)
            .map(PropertyType::Vector)
            .ok_or_else(|| HawDBError::Storage("invalid vector property dimension".into())),
        code => Err(HawDBError::Storage(format!(
            "invalid property type: {code}"
        ))),
    }
}

fn schema_object_state_code(state: SchemaObjectState) -> u64 {
    match state {
        SchemaObjectState::DeleteOnly => 0,
        SchemaObjectState::WriteOnly => 1,
        SchemaObjectState::Backfill => 2,
        SchemaObjectState::Validating => 3,
        SchemaObjectState::Public => 4,
        SchemaObjectState::Gc => 5,
    }
}

fn decode_schema_object_state_code(code: u64) -> Result<SchemaObjectState> {
    match code {
        0 => Ok(SchemaObjectState::DeleteOnly),
        1 => Ok(SchemaObjectState::WriteOnly),
        2 => Ok(SchemaObjectState::Backfill),
        3 => Ok(SchemaObjectState::Validating),
        4 => Ok(SchemaObjectState::Public),
        5 => Ok(SchemaObjectState::Gc),
        code => Err(HawDBError::Storage(format!(
            "invalid schema object state: {code}"
        ))),
    }
}

fn encode_value_message(value: &Value, out: &mut Vec<u8>) {
    match value {
        Value::Null => encode_varint_field(VALUE_FIELD_NULL, 0, out),
        Value::Bool(value) => encode_varint_field(VALUE_FIELD_BOOL, u64::from(*value), out),
        Value::Int(value) => encode_varint_field(VALUE_FIELD_INT, zigzag_encode_i64(*value), out),
        Value::Float(value) => encode_fixed64_field(VALUE_FIELD_FLOAT, value.to_bits(), out),
        Value::String(value) => encode_string_field(VALUE_FIELD_STRING, value, out),
        Value::Binary(value) => encode_len_field(VALUE_FIELD_BINARY, value, out),
        Value::Vector(value) => encode_len_field(VALUE_FIELD_VECTOR, value.encoded(), out),
        Value::Uuid(value) => encode_len_field(VALUE_FIELD_UUID, value.as_bytes(), out),
        Value::Decimal(value) => encode_len_field(VALUE_FIELD_DECIMAL, &value.to_le_bytes(), out),
        Value::Date(_)
        | Value::LocalTime(_)
        | Value::LocalDateTime(_)
        | Value::DateTime(_)
        | Value::Duration(_) => encode_temporal_value_message(value, out),
        Value::List(values) => {
            let mut body = Vec::new();
            for value in values {
                prepare_value_buffer(&mut body, value);
                encode_value_message(value, &mut body);
                encode_len_field(VALUE_FIELD_ELEMENT, &body, out);
                release_large_message_buffer(&mut body);
            }
            // A list is identified by its elements; an empty list needs an
            // explicit marker so it does not decode as Null.
            if values.is_empty() {
                encode_len_field(VALUE_FIELD_ELEMENT, &[], out);
            }
        }
        Value::Map(values) => {
            if values.is_empty() {
                encode_len_field(VALUE_FIELD_MAP_ENTRY, &[], out);
            } else {
                encode_properties_fields(VALUE_FIELD_MAP_ENTRY, values, out);
            }
        }
    }
}

// Keep fixed-width framing out of the recursive scalar/container dispatcher.
#[inline(never)]
fn encode_temporal_value_message(value: &Value, out: &mut Vec<u8>) {
    let kind = hawdb_core::temporal::codec::TemporalValueKind::of(value)
        .expect("temporal values have a kind");
    let field = temporal_value_field(kind);
    let payload_len = kind.payload_len();
    // Temporal field tags and lengths each occupy one byte. Reserve the whole
    // frame so an empty output does not grow between payload components.
    debug_assert!(field < 16 && payload_len < 128);
    out.reserve(2 + payload_len);
    encode_tag(field, WIRE_TYPE_LEN, out);
    encode_varint_u64(payload_len as u64, out);
    hawdb_core::temporal::codec::encode_payload(value, out)
        .expect("temporal values have a payload");
}

fn decode_value_message(bytes: &[u8], depth: usize) -> Result<Value> {
    value_decode::decode_value(bytes, depth, &OrdinaryOpDecoder)
}

fn decode_map_entry(bytes: &[u8], value_depth: usize) -> Result<(String, Value)> {
    value_decode::decode_map_entry(bytes, value_depth, &OrdinaryOpDecoder)
}

fn ensure_value_depth(depth: usize) -> Result<()> {
    if depth > MAX_VALUE_DEPTH {
        return Err(HawDBError::Storage(format!(
            "WAL value nesting exceeds {MAX_VALUE_DEPTH}"
        )));
    }
    Ok(())
}

fn encode_properties_fields(
    field_id: u32,
    properties: &BTreeMap<String, Value>,
    out: &mut Vec<u8>,
) {
    let mut entry_body = Vec::new();
    let mut value_body = Vec::new();
    encode_properties_fields_with_buffers(
        field_id,
        properties,
        out,
        &mut entry_body,
        &mut value_body,
    );
}

fn encode_properties_fields_with_buffers(
    field_id: u32,
    properties: &BTreeMap<String, Value>,
    out: &mut Vec<u8>,
    entry_body: &mut Vec<u8>,
    value_body: &mut Vec<u8>,
) {
    for (key, value) in properties {
        prepare_value_buffer(entry_body, value);
        prepare_value_buffer(value_body, value);
        encode_string_field(ENTRY_FIELD_KEY, key, entry_body);
        encode_value_message(value, value_body);
        encode_len_field(ENTRY_FIELD_VALUE, value_body, entry_body);
        encode_len_field(field_id, entry_body, out);
        release_large_message_buffer(entry_body);
        release_large_message_buffer(value_body);
    }
}

#[cfg(test)]
fn encode_op_body(op: &WalOp) -> Result<(u64, Vec<u8>)> {
    let mut buffers = MessageEncodeBuffers::default();
    let code = encode_op_body_into(
        op,
        &mut buffers.body,
        &mut buffers.value,
        &mut buffers.prop_entry,
    )?;
    Ok((code, buffers.body))
}

fn encode_op_body_into(
    op: &WalOp,
    body: &mut Vec<u8>,
    value_body: &mut Vec<u8>,
    prop_entry_body: &mut Vec<u8>,
) -> Result<u64> {
    let op_code = match op {
        WalOp::CreateNodeLabel { label } => {
            encode_string_field(1, label, body);
            OP_CREATE_NODE_LABEL
        }
        WalOp::CreateRelationshipType { rel_type } => {
            encode_string_field(1, rel_type, body);
            OP_CREATE_RELATIONSHIP_TYPE
        }
        WalOp::CreateNodeTable { name } => {
            encode_string_field(1, name, body);
            OP_CREATE_NODE_TABLE
        }
        WalOp::CreateRelationshipTable { name } => {
            encode_string_field(1, name, body);
            OP_CREATE_RELATIONSHIP_TABLE
        }
        WalOp::CreateProperty {
            table_kind,
            table,
            property,
            value_type,
            nullable,
            default,
        } => {
            encode_varint_field(1, table_kind_code(*table_kind), body);
            encode_string_field(2, table, body);
            encode_string_field(3, property, body);
            encode_varint_field(4, property_type_code(*value_type), body);
            encode_varint_field(5, u64::from(*nullable), body);
            match default {
                None => OP_CREATE_PROPERTY,
                Some(default) => {
                    match &default.value {
                        hawdb_core::PropertyDefault::CurrentTimestamp => {
                            encode_varint_field(6, PROPERTY_DEFAULT_KIND_CURRENT_TIMESTAMP, body);
                        }
                        hawdb_core::PropertyDefault::Value(value) => {
                            encode_varint_field(6, PROPERTY_DEFAULT_KIND_CONSTANT, body);
                            value_body.clear();
                            encode_value_message(value, value_body);
                            encode_len_field(7, value_body, body);
                        }
                    }
                    value_body.clear();
                    encode_value_message(&default.backfill_value, value_body);
                    encode_len_field(8, value_body, body);
                    OP_CREATE_PROPERTY_WITH_DEFAULT
                }
            }
        }
        WalOp::AlterTableState {
            table_kind,
            table,
            state,
        } => {
            encode_varint_field(1, table_kind_code(*table_kind), body);
            encode_string_field(2, table, body);
            encode_varint_field(3, schema_object_state_code(*state), body);
            OP_ALTER_TABLE_STATE
        }
        WalOp::AlterPropertyState {
            table_kind,
            table,
            property,
            state,
        } => {
            encode_varint_field(1, table_kind_code(*table_kind), body);
            encode_string_field(2, table, body);
            encode_string_field(3, property, body);
            encode_varint_field(4, schema_object_state_code(*state), body);
            OP_ALTER_PROPERTY_STATE
        }
        WalOp::AdvancePropertyBackfillCursor {
            table_kind,
            table,
            property,
            last_record_id,
        } => {
            encode_varint_field(1, table_kind_code(*table_kind), body);
            encode_string_field(2, table, body);
            encode_string_field(3, property, body);
            encode_varint_field(4, *last_record_id, body);
            OP_ADVANCE_PROPERTY_BACKFILL_CURSOR
        }
        WalOp::SetPropertyDefault {
            table_kind,
            table,
            property,
            default,
        } => {
            encode_varint_field(1, table_kind_code(*table_kind), body);
            encode_string_field(2, table, body);
            encode_string_field(3, property, body);
            match &default.value {
                hawdb_core::PropertyDefault::CurrentTimestamp => {
                    encode_varint_field(4, PROPERTY_DEFAULT_KIND_CURRENT_TIMESTAMP, body);
                }
                hawdb_core::PropertyDefault::Value(value) => {
                    encode_varint_field(4, PROPERTY_DEFAULT_KIND_CONSTANT, body);
                    value_body.clear();
                    encode_value_message(value, value_body);
                    encode_len_field(5, value_body, body);
                }
            }
            value_body.clear();
            encode_value_message(&default.backfill_value, value_body);
            encode_len_field(6, value_body, body);
            OP_SET_PROPERTY_DEFAULT
        }
        WalOp::GcTableDescriptor { table_kind, table } => {
            encode_varint_field(1, table_kind_code(*table_kind), body);
            encode_string_field(2, table, body);
            OP_GC_TABLE_DESCRIPTOR
        }
        WalOp::GcPropertyDescriptor {
            table_kind,
            table,
            property,
        } => {
            encode_varint_field(1, table_kind_code(*table_kind), body);
            encode_string_field(2, table, body);
            encode_string_field(3, property, body);
            OP_GC_PROPERTY_DESCRIPTOR
        }
        WalOp::CreateIndex { label, property } => {
            encode_string_field(1, label, body);
            encode_string_field(2, property, body);
            OP_CREATE_INDEX
        }
        WalOp::CreateCompositeIndex { label, properties } => {
            encode_string_field(1, label, body);
            for property in properties {
                encode_string_field(2, property, body);
            }
            OP_CREATE_COMPOSITE_INDEX
        }
        WalOp::CreateRangeIndex { label, property } => {
            encode_string_field(1, label, body);
            encode_string_field(2, property, body);
            OP_CREATE_RANGE_INDEX
        }
        WalOp::CreateFullTextIndex { label, property } => {
            encode_string_field(1, label, body);
            encode_string_field(2, property, body);
            OP_CREATE_FULL_TEXT_INDEX
        }
        WalOp::CreateUniqueConstraint { label, property } => {
            encode_string_field(1, label, body);
            encode_string_field(2, property, body);
            OP_CREATE_UNIQUE_CONSTRAINT
        }
        WalOp::CreateNodePropertyExistsConstraint { label, property } => {
            encode_string_field(1, label, body);
            encode_string_field(2, property, body);
            OP_CREATE_NODE_PROPERTY_EXISTS_CONSTRAINT
        }
        WalOp::CreateRelationshipUniqueConstraint { rel_type, property } => {
            encode_string_field(1, rel_type, body);
            encode_string_field(2, property, body);
            OP_CREATE_RELATIONSHIP_UNIQUE_CONSTRAINT
        }
        WalOp::CreateRelationshipPropertyExistsConstraint { rel_type, property } => {
            encode_string_field(1, rel_type, body);
            encode_string_field(2, property, body);
            OP_CREATE_RELATIONSHIP_PROPERTY_EXISTS_CONSTRAINT
        }
        WalOp::CreateNode {
            id,
            label,
            properties,
        } => {
            encode_varint_field(1, id.0, body);
            encode_string_field(2, label, body);
            encode_properties_fields_with_buffers(3, properties, body, prop_entry_body, value_body);
            OP_CREATE_NODE
        }
        WalOp::CreateRelationship {
            id,
            source,
            target,
            rel_type,
            properties,
        } => {
            encode_varint_field(1, id.0, body);
            encode_varint_field(2, source.0, body);
            encode_varint_field(3, target.0, body);
            encode_string_field(4, rel_type, body);
            encode_properties_fields_with_buffers(5, properties, body, prop_entry_body, value_body);
            OP_CREATE_RELATIONSHIP
        }
        WalOp::SetNodeProperty {
            id,
            property,
            value,
        } => {
            encode_varint_field(1, id.0, body);
            encode_string_field(2, property, body);
            value_body.clear();
            encode_value_message(value, value_body);
            encode_len_field(3, value_body, body);
            OP_SET_NODE_PROPERTY
        }
        WalOp::SetRelationshipProperty {
            id,
            property,
            value,
        } => {
            encode_varint_field(1, id.0, body);
            encode_string_field(2, property, body);
            value_body.clear();
            encode_value_message(value, value_body);
            encode_len_field(3, value_body, body);
            OP_SET_RELATIONSHIP_PROPERTY
        }
        WalOp::DeleteNode { id } => {
            encode_varint_field(1, id.0, body);
            OP_DELETE_NODE
        }
        WalOp::DeleteRelationship { id } => {
            encode_varint_field(1, id.0, body);
            OP_DELETE_RELATIONSHIP
        }
        WalOp::ProjectGraph {
            name,
            node_labels,
            rel_types,
            relationship_predicates,
        } => {
            encode_string_field(1, name, body);
            for label in node_labels {
                encode_string_field(2, label, body);
            }
            for rel_type in rel_types {
                encode_string_field(3, rel_type, body);
            }
            encode_string_field(
                4,
                &crate::projection::encode_projected_relationship_predicates(
                    relationship_predicates,
                ),
                body,
            );
            OP_PROJECT_GRAPH
        }
        WalOp::MarkInitialImportSource { source_fingerprint } => {
            encode_string_field(1, source_fingerprint, body);
            OP_MARK_INITIAL_IMPORT_SOURCE
        }
        WalOp::Relational { record } => {
            encode_len_field(1, record, body);
            OP_RELATIONAL
        }
        WalOp::RelationalSnapshot { record } => {
            encode_len_field(1, record, body);
            OP_RELATIONAL_SNAPSHOT
        }
        WalOp::Append { record } => {
            encode_len_field(1, record, body);
            OP_APPEND
        }
        WalOp::Batch(_) => {
            return Err(HawDBError::Storage(
                "nested WAL batches cannot be encoded".to_string(),
            ));
        }
    };
    Ok(op_code)
}

const OP_INLINE_STRINGS: usize = 4;
const OP_INLINE_VARINTS: usize = 4;
const OP_INLINE_MESSAGES: usize = 8;

struct OpFields<'a> {
    inline_strings: [Option<(u32, String)>; OP_INLINE_STRINGS],
    inline_strings_len: usize,
    overflow_strings: Vec<(u32, String)>,
    inline_varints: [(u32, u64); OP_INLINE_VARINTS],
    inline_varints_len: usize,
    overflow_varints: Vec<(u32, u64)>,
    inline_messages: [(u32, &'a [u8]); OP_INLINE_MESSAGES],
    inline_messages_len: usize,
    overflow_messages: Vec<(u32, &'a [u8])>,
}

impl<'a> OpFields<'a> {
    fn parse(bytes: &'a [u8], string_fields: &[u32], message_fields: &[u32]) -> Result<Self> {
        let mut fields = Self {
            inline_strings: [const { None }; OP_INLINE_STRINGS],
            inline_strings_len: 0,
            overflow_strings: Vec::new(),
            inline_varints: [(0, 0); OP_INLINE_VARINTS],
            inline_varints_len: 0,
            overflow_varints: Vec::new(),
            inline_messages: [(0, &[]); OP_INLINE_MESSAGES],
            inline_messages_len: 0,
            overflow_messages: Vec::new(),
        };
        let mut pos = 0usize;
        while pos < bytes.len() {
            let (field_id, wire_type) = decode_tag(bytes, &mut pos)?;
            match wire_type {
                WIRE_TYPE_VARINT => {
                    let value = decode_varint_u64(bytes, &mut pos)?;
                    if fields.inline_varints_len < OP_INLINE_VARINTS {
                        fields.inline_varints[fields.inline_varints_len] = (field_id, value);
                        fields.inline_varints_len += 1;
                    } else {
                        fields.overflow_varints.push((field_id, value));
                    }
                }
                WIRE_TYPE_LEN if string_fields.contains(&field_id) => {
                    let value = decode_string_body(bytes, &mut pos)?;
                    if fields.inline_strings_len < OP_INLINE_STRINGS {
                        fields.inline_strings[fields.inline_strings_len] = Some((field_id, value));
                        fields.inline_strings_len += 1;
                    } else {
                        fields.overflow_strings.push((field_id, value));
                    }
                }
                WIRE_TYPE_LEN if message_fields.contains(&field_id) => {
                    let body = decode_len_body(bytes, &mut pos)?;
                    if fields.inline_messages_len < OP_INLINE_MESSAGES {
                        fields.inline_messages[fields.inline_messages_len] = (field_id, body);
                        fields.inline_messages_len += 1;
                    } else {
                        fields.overflow_messages.push((field_id, body));
                    }
                }
                wire_type => skip_field(bytes, &mut pos, wire_type)?,
            }
        }
        Ok(fields)
    }

    fn required_string(&mut self, field_id: u32, name: &str) -> Result<String> {
        for slot in &mut self.inline_strings[..self.inline_strings_len] {
            if matches!(slot, Some((id, _)) if *id == field_id) {
                return Ok(slot.take().expect("checked matching slot").1);
            }
        }
        if let Some(index) = self
            .overflow_strings
            .iter()
            .position(|(id, _)| *id == field_id)
        {
            return Ok(self.overflow_strings.remove(index).1);
        }
        Err(HawDBError::Storage(format!("WAL op is missing {name}")))
    }

    fn strings_for(&mut self, field_id: u32) -> Result<Vec<String>> {
        let mut values = Vec::new();
        for slot in &mut self.inline_strings[..self.inline_strings_len] {
            if matches!(slot, Some((id, _)) if *id == field_id) {
                values.push(slot.take().expect("checked matching slot").1);
            }
        }
        self.overflow_strings.retain_mut(|(id, value)| {
            if *id == field_id {
                values.push(std::mem::take(value));
                false
            } else {
                true
            }
        });
        Ok(values)
    }

    fn required_varint(&self, field_id: u32, name: &str) -> Result<u64> {
        self.inline_varints[..self.inline_varints_len]
            .iter()
            .chain(self.overflow_varints.iter())
            .find(|(id, _)| *id == field_id)
            .map(|(_, value)| *value)
            .ok_or_else(|| HawDBError::Storage(format!("WAL op is missing {name}")))
    }

    fn required_message(&self, field_id: u32, name: &str) -> Result<&'a [u8]> {
        self.inline_messages[..self.inline_messages_len]
            .iter()
            .chain(self.overflow_messages.iter())
            .find(|(id, _)| *id == field_id)
            .map(|(_, body)| *body)
            .ok_or_else(|| HawDBError::Storage(format!("WAL op is missing {name}")))
    }

    fn properties_for(&self, field_id: u32) -> Result<BTreeMap<String, Value>> {
        let mut properties = BTreeMap::new();
        for (id, body) in self.inline_messages[..self.inline_messages_len]
            .iter()
            .chain(self.overflow_messages.iter())
        {
            if *id == field_id {
                let (key, value) = decode_map_entry(body, 1)?;
                properties.insert(key, value);
            }
        }
        Ok(properties)
    }
}

struct OrdinaryOpDecoder;

impl value_decode::ValueDecoder for OrdinaryOpDecoder {
    type MapNodes = ();

    fn string(&self, bytes: &[u8], pos: &mut usize) -> Result<String> {
        decode_string_body(bytes, pos)
    }

    fn bytes(&self, bytes: &[u8]) -> Result<Vec<u8>> {
        Ok(bytes.to_vec())
    }
    fn vector(&self, bytes: &[u8]) -> Result<hawdb_core::Vector> {
        crate::background::validate_vector(bytes, None).map(|value| value.to_owned())
    }

    fn push_value(&self, values: &mut Vec<Value>, value: Value) -> Result<()> {
        values.push(value);
        Ok(())
    }

    fn singleton_value(&self, value: Value) -> Result<Vec<Value>> {
        Ok(vec![value])
    }

    fn before_map_insert(&self, _nodes: &mut (), _len: usize) -> Result<()> {
        Ok(())
    }
}

impl record_decode::RecordDecoder for OrdinaryOpDecoder {
    #[inline]
    fn with_unit<T>(&self, operation: impl FnOnce() -> Result<T>) -> Result<T> {
        operation()
    }

    fn decode_body(&self, code: u64, body: &[u8]) -> Result<WalOp> {
        decode_op_body(code, body)
    }

    fn batch(&self, count: u32) -> Vec<WalOp> {
        Vec::with_capacity(count.min(1024) as usize)
    }

    fn push(&self, batch: &mut Vec<WalOp>, op: WalOp) -> Result<()> {
        batch.push(op);
        Ok(())
    }
}

impl<'a> op_decode::OpDecoder<'a> for OrdinaryOpDecoder {
    type Fields = OpFields<'a>;

    fn parse(
        &self,
        body: &'a [u8],
        strings: &'static [u32],
        messages: &'static [u32],
    ) -> Result<Self::Fields> {
        OpFields::parse(body, strings, messages)
    }
}

impl op_decode::OpFieldsDecode for OpFields<'_> {
    fn required_string(&mut self, id: u32, name: &str) -> Result<String> {
        OpFields::required_string(self, id, name)
    }
    fn strings_for(&mut self, id: u32) -> Result<Vec<String>> {
        OpFields::strings_for(self, id)
    }
    fn required_varint(&self, id: u32, name: &str) -> Result<u64> {
        OpFields::required_varint(self, id, name)
    }
    fn properties_for(&self, id: u32) -> Result<BTreeMap<String, Value>> {
        OpFields::properties_for(self, id)
    }
    fn value(&self, id: u32, name: &str) -> Result<Value> {
        decode_value_message(self.required_message(id, name)?, 1)
    }
    fn record(&self, id: u32, name: &str) -> Result<Arc<[u8]>> {
        Ok(Arc::from(self.required_message(id, name)?.to_vec()))
    }
    fn predicates(
        &mut self,
    ) -> Result<BTreeMap<String, crate::projection::ProjectedRelationshipPredicate>> {
        let encoded = OpFields::strings_for(self, 4)?;
        match encoded.as_slice() {
            [] => Ok(BTreeMap::new()),
            [encoded] => crate::projection::decode_projected_relationship_predicates(encoded),
            _ => Err(HawDBError::Storage(
                "projected graph WAL has duplicate relationship predicate fields".to_string(),
            )),
        }
    }
}

fn decode_op_body(op_code: u64, body: &[u8]) -> Result<WalOp> {
    op_decode::decode_op_body(op_code, body, &OrdinaryOpDecoder)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::wal::wire;

    fn round_trip(entry: &WalEntry, commit_epoch: u64) -> (WalEntry, u64) {
        let encoded = encode_binary_wal_record(entry, commit_epoch).unwrap();
        match decode_binary_wal_record(&encoded).unwrap() {
            BinaryWalRecordDecode::Entry {
                entry,
                commit_epoch,
            } => (entry, commit_epoch),
            BinaryWalRecordDecode::Corrupt(reason) => panic!("corrupt round trip: {reason}"),
        }
    }

    fn assert_op_round_trips(op: WalOp) {
        let entry = WalEntry { lsn: 42, op };
        let (decoded, commit_epoch) = round_trip(&entry, 7);
        assert_eq!(commit_epoch, 7);
        assert_eq!(decoded.lsn, 42);
        // The legacy text renderer remains the canonical identity for
        // comparison because WalOp intentionally does not implement PartialEq.
        assert_eq!(decoded.encode(), entry.encode());
    }

    #[test]
    fn decimal_wal_payload_preserves_scale_and_rejects_malformed_values() {
        let value = Value::Decimal("9007199254740993.0100".parse().unwrap());
        let mut encoded = Vec::new();
        encode_value_message(&value, &mut encoded);
        assert_eq!(&encoded[..3], &[0x82, 0x01, 17]);
        let Value::Decimal(decoded) = decode_value_message(&encoded, 1).unwrap() else {
            panic!("native Decimal");
        };
        assert_eq!(decoded.to_string(), "9007199254740993.0100");
        for end in 0..encoded.len() {
            assert!(decode_value_message(&encoded[..end], 1).is_err());
        }
        let mut corrupt = encoded.clone();
        corrupt[19] = 39;
        assert!(decode_value_message(&corrupt, 1).is_err());
        corrupt = encoded;
        corrupt[3..19].copy_from_slice(&i128::MAX.to_le_bytes());
        assert!(decode_value_message(&corrupt, 1).is_err());
        assert_op_round_trips(WalOp::SetNodeProperty {
            id: NodeId(1),
            property: "amount".into(),
            value,
        });
    }

    #[test]
    fn value_message_wire_fixtures_cover_every_field() {
        // Literal bytes, independent of the codec constants and helpers, pin
        // the append-only field IDs as well as their wire types and payloads.
        let fixtures: Vec<(Value, Vec<u8>)> = vec![
            (Value::Null, vec![0x08, 0x00]),
            (Value::Bool(true), vec![0x10, 0x01]),
            (Value::Int(-3), vec![0x18, 0x05]),
            (
                Value::Float(-0.5),
                vec![0x21, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0xe0, 0xbf],
            ),
            (Value::String("a".to_string()), vec![0x2a, 0x01, b'a']),
            (
                Value::List(vec![Value::Null, Value::Bool(true)]),
                vec![0x32, 0x02, 0x08, 0x00, 0x32, 0x02, 0x10, 0x01],
            ),
            (Value::List(Vec::new()), vec![0x32, 0x00]),
            (
                Value::Map(BTreeMap::from([("k".to_string(), Value::Int(-3))])),
                vec![0x3a, 0x07, 0x0a, 0x01, b'k', 0x12, 0x02, 0x18, 0x05],
            ),
            (Value::Map(BTreeMap::new()), vec![0x3a, 0x00]),
            (
                Value::Binary(vec![0x00, 0x01, 0xfe, 0xff]),
                vec![0x42, 0x04, 0x00, 0x01, 0xfe, 0xff],
            ),
            (Value::Binary(Vec::new()), vec![0x42, 0x00]),
            (
                Value::Uuid(
                    hawdb_core::Uuid::parse_str("00112233-4455-6677-8899-aabbccddeeff").unwrap(),
                ),
                vec![
                    0x4a, 0x10, 0x00, 0x11, 0x22, 0x33, 0x44, 0x55, 0x66, 0x77, 0x88, 0x99, 0xaa,
                    0xbb, 0xcc, 0xdd, 0xee, 0xff,
                ],
            ),
        ];
        for (value, expected) in fixtures {
            let mut encoded = Vec::new();
            encode_value_message(&value, &mut encoded);
            assert_eq!(encoded, expected, "encoding {value:?}");
            assert_eq!(decode_value_message(&expected, 1).unwrap(), value);
            let record = encoded_set_node_property_record(&expected);
            let BinaryWalRecordDecode::Entry { entry, .. } =
                decode_binary_wal_record(&record).unwrap()
            else {
                panic!("literal value fixture was rejected: {value:?}");
            };
            assert!(
                matches!(entry.op, WalOp::SetNodeProperty { value: actual, .. } if actual == value)
            );
        }
    }

    fn temporal_values() -> Vec<Value> {
        use hawdb_core::temporal;
        vec![
            Value::Date(temporal::parse_date("2026-10-30").unwrap()),
            Value::Date(temporal::Date::MIN),
            Value::LocalTime(temporal::parse_local_time("23:59:59.999999999").unwrap()),
            Value::LocalDateTime(temporal::parse_local_datetime("1969-12-31T23:59:59.5").unwrap()),
            Value::DateTime(temporal::parse_datetime("2026-10-30T12:00:00+02:00").unwrap()),
            Value::DateTime(temporal::parse_datetime("2026-10-30T12:00:00-00:30:15").unwrap()),
            Value::duration(temporal::parse_duration("-P1Y2M3DT4H5M6.000000007S").unwrap()),
        ]
    }

    #[test]
    #[cfg(not(target_arch = "wasm32"))]
    fn temporal_value_encoding_reuses_output_capacity() {
        for value in temporal_values() {
            let mut payload = Vec::with_capacity(28);
            let kind = hawdb_core::temporal::codec::encode_payload(&value, &mut payload).unwrap();
            assert_eq!(payload.len(), kind.payload_len());
            let mut expected = vec![0xa5; 13];
            encode_len_field(temporal_value_field(kind), &payload, &mut expected);
            let mut actual = Vec::with_capacity(expected.len());
            actual.extend_from_slice(&expected[..13]);
            let observation = crate::test_allocator::AllocationObservation::start_all();
            encode_value_message(&value, &mut actual);
            let allocations = observation.finish();
            assert_eq!(allocations, 0, "encoding {value:?}");
            assert_eq!(actual, expected);
        }
    }

    #[test]
    #[cfg(not(target_arch = "wasm32"))]
    fn temporal_value_encoding_allocates_empty_output_once() {
        for value in temporal_values() {
            let mut payload = Vec::with_capacity(28);
            let kind = hawdb_core::temporal::codec::encode_payload(&value, &mut payload).unwrap();
            let mut expected = Vec::new();
            encode_len_field(temporal_value_field(kind), &payload, &mut expected);
            let mut actual = Vec::new();
            let observation = crate::test_allocator::AllocationObservation::start_all();
            encode_value_message(&value, &mut actual);
            let allocations = observation.finish_stats();
            assert_eq!(allocations.allocations, 1, "encoding {value:?}");
            assert_eq!(allocations.allocated_bytes, expected.len().max(8));
            assert_eq!(actual, expected);
        }
    }

    #[test]
    #[cfg(not(target_arch = "wasm32"))]
    fn temporal_batch_encoding_allocations_do_not_scale_per_value() {
        for count in [1, 4096] {
            for value in temporal_values() {
                let properties = (0..count)
                    .map(|id| (format!("{id:04}"), value.clone()))
                    .collect::<BTreeMap<_, _>>();
                for ops in [
                    vec![
                        WalOp::SetNodeProperty {
                            id: NodeId(1),
                            property: "created_at".into(),
                            value: value.clone(),
                        };
                        count
                    ],
                    vec![WalOp::SetNodeProperty {
                        id: NodeId(1),
                        property: "dates".into(),
                        value: Value::List(vec![value.clone(); count]),
                    }],
                    vec![WalOp::SetNodeProperty {
                        id: NodeId(1),
                        property: "dates".into(),
                        value: Value::Map(properties.clone()),
                    }],
                    vec![WalOp::CreateNode {
                        id: NodeId(1),
                        label: "Note".into(),
                        properties,
                    }],
                ] {
                    let observation = crate::test_allocator::AllocationObservation::start_all();
                    let prepared = PreparedWalBatch::prepare(&ops).unwrap();
                    let allocations = observation.finish();
                    assert!(
                        allocations < 64,
                        "{count} values allocated {allocations} times"
                    );
                    let entry = WalEntry {
                        lsn: 7,
                        op: WalOp::Batch(ops),
                    };
                    let expected = checkpoint::encode_binary_wal_record_with_work_context(
                        &entry,
                        11,
                        &crate::background::CheckpointWorkContext::default(),
                    )
                    .unwrap();
                    let ordinary = encode_binary_wal_record(&entry, 11).unwrap();
                    assert_eq!(ordinary, &*expected);
                    assert_eq!(prepared.bind(7, 11), ordinary);
                    let BinaryWalRecordDecode::Entry {
                        entry: decoded,
                        commit_epoch,
                    } = decode_binary_wal_record(&ordinary).unwrap()
                    else {
                        panic!("temporal batch rejected")
                    };
                    assert_eq!(commit_epoch, 11);
                    assert_eq!(decoded.encode(), entry.encode());
                }
            }
        }
    }

    #[test]
    fn temporal_value_wire_fixtures_are_append_only_fields() {
        // Field 11 (date, LEN 4 = 0x5a 0x04), 14 (zoned datetime, LEN 16) and
        // 15 (duration, LEN 28) carry the shared fixed-width payload.
        let date = Value::Date(hawdb_core::temporal::parse_date("2026-10-30").unwrap());
        let mut encoded = Vec::new();
        encode_value_message(&date, &mut encoded);
        assert_eq!(encoded, vec![0x5a, 0x04, 0x4f, 0x4a, 0x0b, 0x00]);
        let zoned = Value::DateTime(
            hawdb_core::temporal::parse_datetime("2026-10-30T12:00:00+02:00").unwrap(),
        );
        let mut encoded = Vec::new();
        encode_value_message(&zoned, &mut encoded);
        assert_eq!(&encoded[..2], &[0x72, 0x10]);
        let duration =
            Value::duration(hawdb_core::temporal::parse_duration("P1M2DT-0.5S").unwrap());
        let mut encoded = Vec::new();
        encode_value_message(&duration, &mut encoded);
        assert_eq!(&encoded[..2], &[0x7a, 0x1c]);
        for field in [11u8, 12, 13, 14, 15] {
            assert!(temporal_value_kind(u32::from(field)).is_some());
        }
        assert!(temporal_value_kind(16).is_none());

        let values = temporal_values();
        for value in values.iter().cloned().chain([
            Value::List(values.clone()),
            Value::Map(BTreeMap::from([(
                "nested".to_string(),
                Value::List(values.clone()),
            )])),
        ]) {
            let mut encoded = Vec::new();
            encode_value_message(&value, &mut encoded);
            assert_eq!(decode_value_message(&encoded, 1).unwrap(), value);
            let record = encoded_set_node_property_record(&encoded);
            let BinaryWalRecordDecode::Entry { entry, .. } =
                decode_binary_wal_record(&record).unwrap()
            else {
                panic!("temporal value record was rejected: {value:?}");
            };
            assert!(
                matches!(entry.op, WalOp::SetNodeProperty { value: actual, .. } if actual == value)
            );
        }
    }

    #[test]
    fn temporal_value_records_fail_closed_on_bad_payloads_and_unknown_fields() {
        // Wrong payload lengths and out-of-range contents are corruption.
        for value in [
            vec![0x5a, 0x03, 0x00, 0x00, 0x00],
            vec![0x5a, 0x04, 0xff, 0xff, 0xff, 0x7f],
            vec![0x62, 0x08, 0x00, 0x40, 0x07, 0x2a, 0x95, 0x4e, 0x00, 0x00],
            vec![0x7a, 0x00],
        ] {
            let record = encoded_set_node_property_record(&value);
            assert!(
                matches!(
                    decode_binary_wal_record(&record).unwrap(),
                    BinaryWalRecordDecode::Corrupt(reason) if reason.contains("temporal payload")
                ),
                "{value:02x?}"
            );
        }
        // A binary that predates a value field skips it and then rejects the
        // empty value message: unknown future kinds fail closed, as these
        // temporal fields do in binaries older than them.
        // Field 16 is assigned to Decimal; field 17 remains unknown.
        let record = encoded_set_node_property_record(&[0x8a, 0x01, 0x04, 0, 0, 0, 0]);
        assert!(matches!(
            decode_binary_wal_record(&record).unwrap(),
            BinaryWalRecordDecode::Corrupt(reason) if reason.contains("WAL value message is empty")
        ));
    }

    #[test]
    fn property_type_wire_assignments_are_append_only() {
        for (value_type, code) in [
            (PropertyType::Any, 0),
            (PropertyType::Bool, 1),
            (PropertyType::Int, 2),
            (PropertyType::Float, 3),
            (PropertyType::String, 4),
            (PropertyType::List, 5),
            (PropertyType::Text, 6),
        ] {
            assert_eq!(property_type_code(value_type), code);
            assert_eq!(decode_property_type_code(code).unwrap(), value_type);
        }
    }

    #[test]
    fn uuid_value_records_require_exactly_sixteen_payload_bytes() {
        for len in 0u8..=32 {
            let mut value = vec![0x4a, len];
            value.extend(std::iter::repeat_n(0xa5, usize::from(len)));
            let record = encoded_set_node_property_record(&value);
            match decode_binary_wal_record(&record).unwrap() {
                BinaryWalRecordDecode::Entry { entry, .. } => {
                    assert_eq!(len, 16);
                    assert!(matches!(
                        entry.op,
                        WalOp::SetNodeProperty { value: Value::Uuid(actual), .. }
                            if actual.as_bytes() == &[0xa5; 16]
                    ));
                }
                BinaryWalRecordDecode::Corrupt(reason) => {
                    assert_ne!(len, 16);
                    assert!(reason.contains("WAL UUID value must contain 16 bytes"));
                }
            }
        }
    }

    #[test]
    fn nested_batches_fail_text_and_binary_encoding() {
        let entry = WalEntry {
            lsn: 42,
            op: WalOp::Batch(vec![WalOp::Batch(vec![WalOp::DeleteNode {
                id: NodeId(7),
            }])]),
        };

        let text_error = entry.encode().unwrap_err();
        assert!(text_error.to_string().contains("nested WAL batches"));
        let binary_error = encode_binary_wal_record(&entry, 9).unwrap_err();
        assert!(binary_error.to_string().contains("nested WAL batches"));
    }

    fn sample_properties() -> BTreeMap<String, Value> {
        BTreeMap::from([
            ("empty_list".to_string(), Value::List(Vec::new())),
            ("empty_map".to_string(), Value::Map(BTreeMap::new())),
            ("flag".to_string(), Value::Bool(true)),
            ("weight".to_string(), Value::Float(-0.5)),
            ("count".to_string(), Value::Int(i64::MIN)),
            ("missing".to_string(), Value::Null),
            ("payload".to_string(), Value::Binary(vec![0, 1, 0xfe, 0xff])),
            (
                "nested".to_string(),
                Value::Map(BTreeMap::from([(
                    "inner".to_string(),
                    Value::List(vec![
                        Value::Int(-3),
                        Value::String("täb\there\nand|pipe,comma;semi=eq:colon".to_string()),
                        Value::List(vec![Value::Null]),
                    ]),
                )])),
            ),
        ])
    }

    fn value_at_depth(depth: usize) -> Value {
        assert!(depth > 0);
        (1..depth).fold(Value::Null, |value, _| Value::List(vec![value]))
    }

    fn encoded_value_at_depth(depth: usize) -> Vec<u8> {
        assert!(depth > 0);
        let mut encoded = Vec::new();
        encode_varint_field(VALUE_FIELD_NULL, 0, &mut encoded);
        for _ in 1..depth {
            let inner = encoded;
            encoded = Vec::new();
            encode_len_field(VALUE_FIELD_ELEMENT, &inner, &mut encoded);
        }
        encoded
    }

    fn encoded_set_node_property_record(value: &[u8]) -> Vec<u8> {
        let mut body = Vec::new();
        encode_varint_field(1, 7, &mut body);
        encode_string_field(2, "payload", &mut body);
        encode_len_field(3, value, &mut body);

        let mut encoded = Vec::new();
        encoded.extend_from_slice(&1u64.to_le_bytes());
        encoded.push(RECORD_KIND_SINGLE);
        encoded.extend_from_slice(&1u64.to_le_bytes());
        encoded.extend_from_slice(&1u32.to_le_bytes());
        encode_varint_u64(OP_SET_NODE_PROPERTY, &mut encoded);
        encode_varint_u64(body.len() as u64, &mut encoded);
        encoded.extend_from_slice(&body);
        encoded
    }

    /// One WalOp sample per variant. The match is exhaustive on purpose:
    /// adding a WalOp variant without extending the binary codec (and this
    /// list) fails to compile here.
    pub(super) fn sample_ops() -> Vec<WalOp> {
        let mut samples = Vec::new();
        // Compile-time exhaustiveness pin: every variant must be listed.
        let pin = |op: &WalOp| match op {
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
            | WalOp::ProjectGraph { .. }
            | WalOp::MarkInitialImportSource { .. }
            | WalOp::Relational { .. }
            | WalOp::RelationalSnapshot { .. }
            | WalOp::Append { .. }
            | WalOp::Batch(_) => {}
        };
        samples.push(WalOp::CreateNodeLabel {
            label: "Memory".to_string(),
        });
        samples.push(WalOp::CreateRelationshipType {
            rel_type: "RELATED_TO".to_string(),
        });
        samples.push(WalOp::CreateNodeTable {
            name: "memories".to_string(),
        });
        samples.push(WalOp::CreateRelationshipTable {
            name: "mentions".to_string(),
        });
        for table_kind in [TableKind::Node, TableKind::Relationship] {
            for value_type in [
                PropertyType::Any,
                PropertyType::Bool,
                PropertyType::Int,
                PropertyType::Float,
                PropertyType::String,
                PropertyType::Text,
                PropertyType::List,
            ] {
                samples.push(WalOp::CreateProperty {
                    table_kind,
                    table: "memories".to_string(),
                    property: "title".to_string(),
                    value_type,
                    nullable: value_type == PropertyType::Any,
                    default: None,
                });
                samples.push(WalOp::CreateProperty {
                    table_kind,
                    table: "memories".to_string(),
                    property: "defaulted".to_string(),
                    value_type,
                    nullable: true,
                    default: Some(Box::new(hawdb_core::DeclaredPropertyDefault::declare(
                        hawdb_core::PropertyDefault::Value(match value_type {
                            PropertyType::Bool => Value::Bool(true),
                            PropertyType::Int => Value::Int(-7),
                            PropertyType::Float => Value::Float(0.0),
                            PropertyType::List => Value::List(Vec::new()),
                            _ => Value::String("{}".to_string()),
                        }),
                    ))),
                });
                samples.push(WalOp::CreateProperty {
                    table_kind,
                    table: "memories".to_string(),
                    property: "created_at".to_string(),
                    value_type: PropertyType::Any,
                    nullable: true,
                    default: Some(Box::new(hawdb_core::DeclaredPropertyDefault::declare(
                        hawdb_core::PropertyDefault::CurrentTimestamp,
                    ))),
                });
            }
            for state in [
                SchemaObjectState::DeleteOnly,
                SchemaObjectState::WriteOnly,
                SchemaObjectState::Backfill,
                SchemaObjectState::Validating,
                SchemaObjectState::Public,
                SchemaObjectState::Gc,
            ] {
                samples.push(WalOp::AlterTableState {
                    table_kind,
                    table: "memories".to_string(),
                    state,
                });
                samples.push(WalOp::AlterPropertyState {
                    table_kind,
                    table: "memories".to_string(),
                    property: "title".to_string(),
                    state,
                });
                samples.push(WalOp::AdvancePropertyBackfillCursor {
                    table_kind,
                    table: "memories".to_string(),
                    property: "title".to_string(),
                    last_record_id: 42,
                });
                samples.push(WalOp::SetPropertyDefault {
                    table_kind,
                    table: "memories".to_string(),
                    property: "title".to_string(),
                    default: Box::new(hawdb_core::DeclaredPropertyDefault {
                        value: hawdb_core::PropertyDefault::Value(Value::Int(7)),
                        backfill_value: Value::Int(7),
                    }),
                });
                samples.push(WalOp::SetPropertyDefault {
                    table_kind,
                    table: "memories".to_string(),
                    property: "seen_at".to_string(),
                    default: Box::new(hawdb_core::DeclaredPropertyDefault {
                        value: hawdb_core::PropertyDefault::CurrentTimestamp,
                        backfill_value: Value::Int(1_700_000_000_000),
                    }),
                });
            }
            samples.push(WalOp::GcTableDescriptor {
                table_kind,
                table: "memories".to_string(),
            });
            samples.push(WalOp::GcPropertyDescriptor {
                table_kind,
                table: "memories".to_string(),
                property: "title".to_string(),
            });
        }
        samples.push(WalOp::CreateIndex {
            label: "Memory".to_string(),
            property: "id".to_string(),
        });
        samples.push(WalOp::CreateCompositeIndex {
            label: "Memory".to_string(),
            properties: vec!["space_id".to_string(), "id".to_string()],
        });
        samples.push(WalOp::CreateCompositeIndex {
            label: "Memory".to_string(),
            properties: Vec::new(),
        });
        samples.push(WalOp::CreateRangeIndex {
            label: "Memory".to_string(),
            property: "importance".to_string(),
        });
        samples.push(WalOp::CreateFullTextIndex {
            label: "Memory".to_string(),
            property: "title".to_string(),
        });
        samples.push(WalOp::CreateUniqueConstraint {
            label: "Memory".to_string(),
            property: "id".to_string(),
        });
        samples.push(WalOp::CreateNodePropertyExistsConstraint {
            label: "Memory".to_string(),
            property: "id".to_string(),
        });
        samples.push(WalOp::CreateRelationshipUniqueConstraint {
            rel_type: "MENTIONS".to_string(),
            property: "id".to_string(),
        });
        samples.push(WalOp::CreateRelationshipPropertyExistsConstraint {
            rel_type: "MENTIONS".to_string(),
            property: "id".to_string(),
        });
        samples.push(WalOp::CreateNode {
            id: NodeId(u64::MAX),
            label: "Memory".to_string(),
            properties: sample_properties(),
        });
        samples.push(WalOp::CreateNode {
            id: NodeId(0),
            label: String::new(),
            properties: BTreeMap::new(),
        });
        samples.push(WalOp::CreateRelationship {
            id: RelId(3),
            source: NodeId(1),
            target: NodeId(2),
            rel_type: "MENTIONS".to_string(),
            properties: sample_properties(),
        });
        samples.push(WalOp::SetNodeProperty {
            id: NodeId(9),
            property: "title".to_string(),
            value: Value::String("Graph foundations".to_string()),
        });
        samples.push(WalOp::SetRelationshipProperty {
            id: RelId(9),
            property: "confidence".to_string(),
            value: Value::Float(f64::NAN),
        });
        samples.push(WalOp::DeleteNode { id: NodeId(11) });
        samples.push(WalOp::DeleteRelationship { id: RelId(12) });
        samples.push(WalOp::ProjectGraph {
            name: "mem".to_string(),
            node_labels: vec!["Memory".to_string(), "Entity".to_string()],
            rel_types: vec!["RELATES_TO".to_string()],
            relationship_predicates: BTreeMap::from([(
                "RELATES_TO".to_string(),
                crate::projection::ProjectedRelationshipPredicate::Gte {
                    property: "confidence".to_string(),
                    value: Value::Float(0.7),
                },
            )]),
        });
        samples.push(WalOp::MarkInitialImportSource {
            source_fingerprint: "sha256:abcdef".to_string(),
        });
        samples.push(WalOp::Relational {
            record: Arc::from(vec![0u8, 1, 2, 254, 255]),
        });
        samples.push(WalOp::RelationalSnapshot {
            record: Arc::from(Vec::new()),
        });
        samples.push(WalOp::Append {
            record: Arc::from(vec![7u8, 8, 9]),
        });
        samples.push(WalOp::Batch(vec![
            WalOp::CreateNodeLabel {
                label: "Memory".to_string(),
            },
            WalOp::CreateNode {
                id: NodeId(1),
                label: "Memory".to_string(),
                properties: sample_properties(),
            },
        ]));
        samples.push(WalOp::Batch(Vec::new()));
        for op in &samples {
            pin(op);
        }
        samples
    }

    #[test]
    fn prepared_batch_binds_identical_bytes_for_every_operation_and_final_position() {
        let ops = sample_ops()
            .into_iter()
            .filter(|op| !matches!(op, WalOp::Batch(_)))
            .collect::<Vec<_>>();
        for len in [0, 1, ops.len()] {
            for (lsn, epoch) in [(1, 2), (u64::MAX, u64::MAX)] {
                let prepared = PreparedWalBatch::prepare(&ops[..len]).unwrap();
                assert_eq!(prepared.operation_count(), len);
                assert_eq!(
                    prepared.changes_adjacency(),
                    ops[..len].iter().any(WalOp::changes_adjacency)
                );
                let ordinary = encode_binary_wal_record(
                    &WalEntry {
                        lsn,
                        op: WalOp::Batch(ops[..len].to_vec()),
                    },
                    epoch,
                )
                .unwrap();
                assert_eq!(prepared.bind(lsn, epoch), ordinary);
            }
        }
    }

    #[test]
    fn reused_operation_buffers_match_independent_codec_after_large_and_small_values() {
        let large = WalOp::SetNodeProperty {
            id: NodeId(u64::MAX),
            property: "body".into(),
            value: Value::Binary(vec![7; 2 * MAX_RETAINED_MESSAGE_BUFFER_BYTES]),
        };
        let mut buffers = MessageEncodeBuffers::default();
        encode_op_frame(&large, &mut Vec::new(), &mut buffers).unwrap();
        assert_eq!(buffers.body.capacity(), 0);
        assert_eq!(buffers.value.capacity(), 0);
        let mut ops = vec![large];
        ops.extend(
            sample_ops()
                .into_iter()
                .filter(|op| !matches!(op, WalOp::Batch(_))),
        );
        ops.extend([
            WalOp::SetNodeProperty {
                id: NodeId(1),
                property: String::new(),
                value: Value::Null,
            },
            WalOp::SetRelationshipProperty {
                id: RelId(2),
                property: "empty".into(),
                value: Value::String(String::new()),
            },
        ]);
        let expected = checkpoint::encode_binary_wal_record_with_work_context(
            &WalEntry {
                lsn: 17,
                op: WalOp::Batch(ops.clone()),
            },
            19,
            &crate::background::CheckpointWorkContext::default(),
        )
        .unwrap();
        assert_eq!(
            PreparedWalBatch::prepare(&ops).unwrap().bind(17, 19),
            &*expected
        );
        assert_eq!(
            encode_binary_wal_record(
                &WalEntry {
                    lsn: 17,
                    op: WalOp::Batch(ops)
                },
                19
            )
            .unwrap(),
            &*expected
        );
    }

    #[test]
    #[cfg(not(target_arch = "wasm32"))]
    fn scalar_batch_encoding_allocations_do_not_scale_per_operation() {
        for count in [128, 4096] {
            let ops = vec![
                WalOp::SetNodeProperty {
                    id: NodeId(1),
                    property: "value".into(),
                    value: Value::Int(3),
                };
                count
            ];
            let observation = crate::test_allocator::AllocationObservation::start_all();
            let prepared = PreparedWalBatch::prepare(&ops).unwrap();
            let allocations = observation.finish();
            assert!(
                allocations < 64,
                "{count} operations allocated {allocations} times"
            );
            assert_eq!(prepared.operation_count(), count);
        }
    }

    #[test]
    fn borrowed_wal_single_and_batch_encoders_match_owned_record_bytes() {
        let single_ops: Vec<WalOp> = sample_ops()
            .into_iter()
            .filter(|op| !matches!(op, WalOp::Batch(_)))
            .collect();
        for (index, op) in single_ops.iter().enumerate() {
            let lsn = index as u64 + 1;
            let epoch = lsn + 10;
            let expected = encode_binary_wal_record(
                &WalEntry {
                    lsn,
                    op: op.clone(),
                },
                epoch,
            )
            .unwrap();
            let actual = encode_binary_wal_single(lsn, op, epoch).unwrap();
            assert_eq!(actual, expected);
        }
        for len in [0usize, 1, single_ops.len()] {
            let slice = &single_ops[..len];
            let expected = encode_binary_wal_record(
                &WalEntry {
                    lsn: 99,
                    op: WalOp::Batch(slice.to_vec()),
                },
                105,
            )
            .unwrap();
            let actual = encode_binary_wal_batch(99, slice, 105).unwrap();
            assert_eq!(actual, expected);
        }
    }

    #[test]
    #[cfg(not(target_arch = "wasm32"))]
    fn create_node_and_relationship_batch_encoding_reuses_property_scratch_buffers() {
        let mut properties = BTreeMap::new();
        for idx in 0..6 {
            properties.insert(format!("prop_{idx}"), Value::String(format!("val_{idx}")));
        }
        let node_ops: Vec<WalOp> = (0..1024u64)
            .map(|id| WalOp::CreateNode {
                id: NodeId(id),
                label: "Note".into(),
                properties: properties.clone(),
            })
            .collect();
        let rel_ops: Vec<WalOp> = (0..1024u64)
            .map(|id| WalOp::CreateRelationship {
                id: RelId(id),
                source: NodeId(id),
                target: NodeId(id + 1),
                rel_type: "LINKS".into(),
                properties: properties.clone(),
            })
            .collect();
        for ops in [&node_ops, &rel_ops] {
            let observation = crate::test_allocator::AllocationObservation::start_all();
            let encoded = encode_binary_wal_batch(7, ops, 11).unwrap();
            let allocations = observation.finish();
            assert!(
                allocations < 64,
                "{} create ops allocated {allocations} times",
                ops.len()
            );
            assert_eq!(encoded, PreparedWalBatch::prepare(ops).unwrap().bind(7, 11));
        }

        // Oversized property payloads must still release scratch capacity after the op.
        let oversized = WalOp::CreateNode {
            id: NodeId(1),
            label: "Note".into(),
            properties: BTreeMap::from([(
                "blob".into(),
                Value::Binary(vec![9; 2 * MAX_RETAINED_MESSAGE_BUFFER_BYTES]),
            )]),
        };
        let mut buffers = MessageEncodeBuffers::default();
        encode_op_frame(&oversized, &mut Vec::new(), &mut buffers).unwrap();
        assert_eq!(buffers.body.capacity(), 0);
        assert_eq!(buffers.value.capacity(), 0);
        assert_eq!(buffers.prop_entry.capacity(), 0);
    }

    // Frozen pre-reuse container encoding is the allocation control. Scalar
    // encoding is unchanged; checkpoint encoding independently checks wire bytes.
    fn allocating_container_control(value: &Value, out: &mut Vec<u8>) {
        match value {
            Value::List(values) => {
                for value in values {
                    let mut body = Vec::new();
                    allocating_container_control(value, &mut body);
                    encode_len_field(VALUE_FIELD_ELEMENT, &body, out);
                }
                if values.is_empty() {
                    encode_len_field(VALUE_FIELD_ELEMENT, &[], out);
                }
            }
            Value::Map(values) => {
                for (key, value) in values {
                    let mut body = Vec::new();
                    encode_string_field(ENTRY_FIELD_KEY, key, &mut body);
                    let mut value_body = Vec::new();
                    allocating_container_control(value, &mut value_body);
                    encode_len_field(ENTRY_FIELD_VALUE, &value_body, &mut body);
                    encode_len_field(VALUE_FIELD_MAP_ENTRY, &body, out);
                }
                if values.is_empty() {
                    encode_len_field(VALUE_FIELD_MAP_ENTRY, &[], out);
                }
            }
            _ => encode_value_message(value, out),
        }
    }

    #[test]
    #[cfg(not(target_arch = "wasm32"))]
    fn flat_collection_encoding_allocations_do_not_scale_per_element() {
        let count = 4096;
        for value in [
            Value::List(vec![Value::Int(7); count]),
            Value::List(vec![Value::List(Vec::new()); count]),
            Value::List(vec![Value::Map(BTreeMap::new()); count]),
            Value::Map(
                (0..count)
                    .map(|id| (format!("{id:04}"), Value::Int(7)))
                    .collect(),
            ),
        ] {
            let mut expected = Vec::new();
            let control = crate::test_allocator::AllocationObservation::start_all();
            allocating_container_control(&value, &mut expected);
            let before = control.finish_stats();
            let mut actual = Vec::new();
            let observation = crate::test_allocator::AllocationObservation::start_all();
            encode_value_message(&value, &mut actual);
            let after = observation.finish_stats();
            assert_eq!(actual, expected);
            assert!(before.allocations >= count, "control: {before:?}");
            assert!(after.allocations < 64, "optimized: {after:?}");
            assert!(
                after.allocated_bytes <= before.allocated_bytes,
                "allocation traffic increased: {before:?} -> {after:?}"
            );
        }
    }

    #[test]
    fn reused_collection_buffers_preserve_recursive_values_and_length_boundaries() {
        for length in [
            0,
            127,
            128,
            16_383,
            16_384,
            MAX_RETAINED_MESSAGE_BUFFER_BYTES + 1,
        ] {
            let mut value = Value::List(vec![
                Value::Binary(vec![7; length]),
                Value::Map(BTreeMap::from([
                    ("a".into(), Value::Binary(vec![8; length])),
                    ("b".into(), Value::List(vec![Value::Null, Value::Int(-7)])),
                    ("c".into(), Value::String(String::new())),
                ])),
                Value::List(Vec::new()),
                Value::Map(BTreeMap::new()),
            ]);
            for _ in 0..3 {
                value = Value::Map(BTreeMap::from([
                    ("a".into(), Value::Binary(vec![9; 1024])),
                    ("b".into(), value),
                    ("c".into(), Value::Int(0)),
                ]));
            }
            let mut expected = Vec::new();
            allocating_container_control(&value, &mut expected);
            let mut actual = Vec::new();
            encode_value_message(&value, &mut actual);
            assert_eq!(actual, expected);
            assert_eq!(decode_value_message(&actual, 1).unwrap(), value);
            let entry = WalEntry {
                lsn: 7,
                op: WalOp::SetNodeProperty {
                    id: NodeId(1),
                    property: "nested".into(),
                    value,
                },
            };
            let independent = checkpoint::encode_binary_wal_record_with_work_context(
                &entry,
                11,
                &crate::background::CheckpointWorkContext::default(),
            )
            .unwrap();
            assert_eq!(encode_binary_wal_record(&entry, 11).unwrap(), &*independent);
        }
    }

    #[test]
    fn collection_scratch_does_not_retain_scalar_capacity_across_recursion() {
        for value in [
            Value::List(vec![Value::Null]),
            Value::Map(BTreeMap::from([("key".into(), Value::Null)])),
        ] {
            let mut buffer = Vec::with_capacity(MAX_RETAINED_MESSAGE_BUFFER_BYTES);
            buffer.push(7);
            prepare_value_buffer(&mut buffer, &value);
            assert_eq!(buffer.capacity(), 0);
        }
    }

    #[test]
    fn prepared_adjacency_impact_retains_node_only_and_relationship_controls() {
        let node = WalOp::SetNodeProperty {
            id: NodeId(1),
            property: "value".into(),
            value: Value::Int(2),
        };
        let relationship = WalOp::SetRelationshipProperty {
            id: RelId(1),
            property: "weight".into(),
            value: Value::Int(3),
        };
        let marker = WalOp::MarkInitialImportSource {
            source_fingerprint: "fixture".into(),
        };
        for (ops, expected) in [
            (Vec::new(), false),
            (vec![node.clone(); 128], false),
            (vec![node.clone(), marker], false),
            (vec![relationship.clone(), node.clone()], true),
            (vec![node, relationship], true),
        ] {
            let prepared = PreparedWalBatch::prepare(&ops).unwrap();
            assert_eq!(prepared.changes_adjacency(), expected);
            let ordinary = encode_binary_wal_record(
                &WalEntry {
                    lsn: 3,
                    op: WalOp::Batch(ops),
                },
                4,
            )
            .unwrap();
            assert_eq!(prepared.bind(3, 4), ordinary);
        }
    }

    /// Undefaulted descriptors keep op code 5 and its exact field set, so
    /// pre-#1683 WAL bytes are unchanged; defaulted descriptors use op code
    /// 29, which older binaries reject as unknown instead of dropping it.
    #[test]
    fn property_defaults_use_a_separate_fail_closed_op_code() {
        let plain = WalOp::CreateProperty {
            table_kind: TableKind::Node,
            table: "Memory".to_string(),
            property: "score".to_string(),
            value_type: PropertyType::Float,
            nullable: true,
            default: None,
        };
        let (code, body) = encode_op_body(&plain).unwrap();
        assert_eq!(code, OP_CREATE_PROPERTY);
        let mut legacy = Vec::new();
        encode_varint_field(1, 0, &mut legacy);
        encode_string_field(2, "Memory", &mut legacy);
        encode_string_field(3, "score", &mut legacy);
        encode_varint_field(4, 3, &mut legacy);
        encode_varint_field(5, 1, &mut legacy);
        assert_eq!(body, legacy);
        for value in [
            hawdb_core::PropertyDefault::Value(Value::List(Vec::new())),
            hawdb_core::PropertyDefault::Value(Value::String("{}".to_string())),
            hawdb_core::PropertyDefault::CurrentTimestamp,
        ] {
            let op = WalOp::CreateProperty {
                table_kind: TableKind::Node,
                table: "Memory".to_string(),
                property: "score".to_string(),
                value_type: PropertyType::Float,
                nullable: true,
                default: Some(Box::new(hawdb_core::DeclaredPropertyDefault::declare(
                    value.clone(),
                ))),
            };
            assert_eq!(
                encode_op_body(&op).unwrap().0,
                OP_CREATE_PROPERTY_WITH_DEFAULT
            );
            let entry = WalEntry { lsn: 3, op };
            let (decoded, _) = round_trip(&entry, 1);
            let WalOp::CreateProperty {
                default: Some(decoded),
                ..
            } = decoded.op
            else {
                panic!("defaulted CreateProperty expected");
            };
            let WalOp::CreateProperty {
                default: Some(expected),
                ..
            } = entry.op
            else {
                unreachable!();
            };
            assert_eq!(decoded, expected);
        }
    }

    #[test]
    fn every_wal_op_variant_round_trips() {
        for op in sample_ops() {
            assert_op_round_trips(op);
        }
    }

    #[test]
    fn wal_encoder_rejects_values_beyond_the_canonical_depth_limit() {
        let entry_at_limit = WalEntry {
            lsn: 1,
            op: WalOp::SetNodeProperty {
                id: NodeId(7),
                property: "payload".to_string(),
                value: value_at_depth(MAX_VALUE_DEPTH),
            },
        };
        encode_binary_wal_record(&entry_at_limit, 1).unwrap();

        let entry_over_limit = WalEntry {
            lsn: 1,
            op: WalOp::SetNodeProperty {
                id: NodeId(7),
                property: "payload".to_string(),
                value: value_at_depth(MAX_VALUE_DEPTH + 1),
            },
        };
        let error = encode_binary_wal_record(&entry_over_limit, 1).unwrap_err();
        assert!(error.to_string().contains("nesting exceeds 32"));
    }

    #[test]
    fn wal_decoder_rejects_nested_headers_beyond_the_depth_limit() {
        let at_limit = encoded_set_node_property_record(&encoded_value_at_depth(MAX_VALUE_DEPTH));
        assert!(matches!(
            decode_binary_wal_record(&at_limit).unwrap(),
            BinaryWalRecordDecode::Entry { .. }
        ));

        let over_limit =
            encoded_set_node_property_record(&encoded_value_at_depth(MAX_VALUE_DEPTH + 1));
        assert!(matches!(
            decode_binary_wal_record(&over_limit).unwrap(),
            BinaryWalRecordDecode::Corrupt(reason) if reason.contains("nesting exceeds 32")
        ));
    }

    #[test]
    fn batch_of_one_stays_distinct_from_a_bare_op() {
        let bare = WalEntry {
            lsn: 1,
            op: WalOp::DeleteNode { id: NodeId(5) },
        };
        let batched = WalEntry {
            lsn: 1,
            op: WalOp::Batch(vec![WalOp::DeleteNode { id: NodeId(5) }]),
        };
        let (decoded_bare, _) = round_trip(&bare, 1);
        let (decoded_batched, _) = round_trip(&batched, 1);
        assert!(!matches!(decoded_bare.op, WalOp::Batch(_)));
        assert!(matches!(&decoded_batched.op, WalOp::Batch(ops) if ops.len() == 1));
    }

    #[test]
    fn nan_float_values_round_trip_bitwise() {
        let entry = WalEntry {
            lsn: 8,
            op: WalOp::SetNodeProperty {
                id: NodeId(1),
                property: "score".to_string(),
                value: Value::Float(f64::from_bits(0x7ff8_0000_dead_beef)),
            },
        };
        let (decoded, _) = round_trip(&entry, 3);
        match decoded.op {
            WalOp::SetNodeProperty {
                value: Value::Float(value),
                ..
            } => assert_eq!(value.to_bits(), 0x7ff8_0000_dead_beef),
            op => panic!("unexpected op {op:?}"),
        }
    }

    #[test]
    fn unknown_op_fields_are_skipped_for_forward_compatibility() {
        // Hand-build a DeleteNode body with an extra unknown field of every
        // wire type; the decoder must ignore them.
        let mut body = Vec::new();
        wire::encode_varint_field(1, 77, &mut body);
        wire::encode_varint_field(63, 12345, &mut body);
        wire::encode_fixed64_field(64, u64::MAX, &mut body);
        wire::encode_len_field(65, b"future-extension", &mut body);
        let mut record = Vec::new();
        record.extend_from_slice(&5u64.to_le_bytes());
        record.push(RECORD_KIND_SINGLE);
        record.extend_from_slice(&9u64.to_le_bytes());
        record.extend_from_slice(&1u32.to_le_bytes());
        wire::encode_varint_u64(OP_DELETE_NODE, &mut record);
        wire::encode_varint_u64(body.len() as u64, &mut record);
        record.extend_from_slice(&body);
        match decode_binary_wal_record(&record).unwrap() {
            BinaryWalRecordDecode::Entry { entry, .. } => match entry.op {
                WalOp::DeleteNode { id } => assert_eq!(id, NodeId(77)),
                op => panic!("unexpected op {op:?}"),
            },
            BinaryWalRecordDecode::Corrupt(reason) => panic!("corrupt: {reason}"),
        }
    }

    #[test]
    fn unknown_op_codes_fail_closed_as_corruption() {
        let mut record = Vec::new();
        record.extend_from_slice(&5u64.to_le_bytes());
        record.push(RECORD_KIND_SINGLE);
        record.extend_from_slice(&9u64.to_le_bytes());
        record.extend_from_slice(&1u32.to_le_bytes());
        wire::encode_varint_u64(9999, &mut record);
        wire::encode_varint_u64(0, &mut record);
        match decode_binary_wal_record(&record).unwrap() {
            BinaryWalRecordDecode::Corrupt(reason) => {
                assert!(reason.contains("unknown WAL op code 9999"));
            }
            BinaryWalRecordDecode::Entry { .. } => panic!("decoded an unknown op code"),
        }
    }

    #[test]
    fn truncated_envelopes_and_trailing_bytes_are_corrupt() {
        let entry = WalEntry {
            lsn: 3,
            op: WalOp::DeleteNode { id: NodeId(4) },
        };
        let encoded = encode_binary_wal_record(&entry, 2).unwrap();
        assert!(matches!(
            decode_binary_wal_record(&encoded[..encoded.len() - 1]).unwrap(),
            BinaryWalRecordDecode::Corrupt(_)
        ));
        let mut padded = encoded;
        padded.push(0);
        assert!(matches!(
            decode_binary_wal_record(&padded).unwrap(),
            BinaryWalRecordDecode::Corrupt(reason) if reason.contains("trailing bytes")
        ));
    }

    #[test]
    fn direct_op_frame_matches_buffered_encoder_across_varint_boundaries() {
        for len in [0usize, 1, 127, 128, 16_383, 16_384] {
            let payload: std::sync::Arc<[u8]> =
                std::sync::Arc::from((0..len).map(|i| (i % 251) as u8).collect::<Vec<_>>());
            for (kind_idx, op) in [
                WalOp::Relational {
                    record: std::sync::Arc::clone(&payload),
                },
                WalOp::RelationalSnapshot {
                    record: std::sync::Arc::clone(&payload),
                },
                WalOp::Append {
                    record: std::sync::Arc::clone(&payload),
                },
            ]
            .into_iter()
            .enumerate()
            {
                let mut direct = Vec::new();
                let mut buffers = MessageEncodeBuffers::default();
                encode_op_frame(&op, &mut direct, &mut buffers).unwrap();

                let mut body = Vec::new();
                let mut value = Vec::new();
                let mut prop_entry = Vec::new();
                let op_code =
                    encode_op_body_into(&op, &mut body, &mut value, &mut prop_entry).unwrap();
                let mut buffered = Vec::new();
                encode_varint_u64(op_code, &mut buffered);
                encode_varint_u64(body.len() as u64, &mut buffered);
                buffered.extend_from_slice(&body);

                assert_eq!(direct, buffered, "len={len} op_code={op_code}");

                let entry = WalEntry { lsn: 1, op };
                let encoded = encode_binary_wal_record(&entry, 1).unwrap();
                match decode_binary_wal_record(&encoded).unwrap() {
                    BinaryWalRecordDecode::Entry {
                        entry: decoded,
                        commit_epoch,
                    } => {
                        assert_eq!(commit_epoch, 1);
                        assert_eq!(decoded.lsn, 1);
                        match (kind_idx, decoded.op) {
                            (0, WalOp::Relational { record })
                            | (1, WalOp::RelationalSnapshot { record })
                            | (2, WalOp::Append { record }) => {
                                assert_eq!(record.as_ref(), payload.as_ref());
                            }
                            other => panic!(
                                "unexpected decoded op for kind_idx={kind_idx} len={len}: {other:?}"
                            ),
                        }
                    }
                    BinaryWalRecordDecode::Corrupt(reason) => {
                        panic!("direct WAL frame failed round-trip at len={len}: {reason}")
                    }
                }
            }
        }
    }

    #[test]
    fn encode_binary_wal_into_matches_allocating_and_clears_prior_bytes() {
        let ops = vec![
            WalOp::CreateNode {
                id: NodeId(1),
                label: "Person".into(),
                properties: BTreeMap::from([("name".into(), Value::String("Ada".into()))]),
            },
            WalOp::CreateRelationship {
                id: RelId(2),
                source: NodeId(1),
                target: NodeId(1),
                rel_type: "SELF".into(),
                properties: BTreeMap::new(),
            },
        ];
        let mut scratch = vec![0xaa; 512];
        let ptr_before = scratch.as_ptr();
        let cap_before = scratch.capacity();

        let expected_single = encode_binary_wal_single(7, &ops[0], 11).unwrap();
        encode_binary_wal_single_into(7, &ops[0], 11, &mut scratch).unwrap();
        assert_eq!(scratch, expected_single);
        assert_eq!(scratch.as_ptr(), ptr_before);
        assert_eq!(scratch.capacity(), cap_before);

        let expected_batch = encode_binary_wal_batch(8, &ops, 12).unwrap();
        encode_binary_wal_batch_into(8, &ops, 12, &mut scratch).unwrap();
        assert_eq!(scratch, expected_batch);
        assert_eq!(scratch.as_ptr(), ptr_before);
        assert_eq!(scratch.capacity(), cap_before);
    }

    #[test]
    fn op_fields_inline_and_overflow_preserve_order_and_duplicate_semantics() {
        let mut body = Vec::new();
        // 6 varints (4 inline + 2 overflow); field 1 duplicated across inline/overflow.
        encode_varint_field(1, 11, &mut body);
        encode_varint_field(2, 22, &mut body);
        encode_varint_field(3, 33, &mut body);
        encode_varint_field(4, 44, &mut body);
        encode_varint_field(1, 99, &mut body);
        encode_varint_field(5, 55, &mut body);

        // 6 strings (4 inline + 2 overflow); field 10 duplicated, field 11 repeated.
        encode_string_field(10, "first", &mut body);
        encode_string_field(11, "s1", &mut body);
        encode_string_field(11, "s2", &mut body);
        encode_string_field(11, "s3", &mut body);
        encode_string_field(10, "second", &mut body);
        encode_string_field(11, "s4", &mut body);

        // Unknown LEN field carrying invalid UTF-8 bytes must be skipped safely.
        encode_len_field(99, &[0xff, 0xfe], &mut body);

        // 10 property messages (8 inline + 2 overflow); key "k0" overwritten in overflow.
        let mut entry_buf = Vec::new();
        for idx in 0..10u64 {
            entry_buf.clear();
            let key = if idx == 9 {
                "k0".to_string()
            } else {
                format!("k{idx}")
            };
            encode_string_field(ENTRY_FIELD_KEY, &key, &mut entry_buf);
            let mut val_buf = Vec::new();
            encode_value_message(&Value::Int(idx as i64), &mut val_buf);
            encode_len_field(ENTRY_FIELD_VALUE, &val_buf, &mut entry_buf);
            encode_len_field(20, &entry_buf, &mut body);
        }

        let mut fields = OpFields::parse(&body, &[10, 11], &[20]).unwrap();
        assert_eq!(fields.required_varint(1, "f1").unwrap(), 11);
        assert_eq!(fields.required_varint(5, "f5").unwrap(), 55);
        assert_eq!(fields.required_string(10, "f10").unwrap(), "first");
        assert_eq!(fields.required_string(10, "f10-dup").unwrap(), "second");
        assert_eq!(
            fields.strings_for(11).unwrap(),
            vec!["s1", "s2", "s3", "s4"]
        );
        let props = fields.properties_for(20).unwrap();
        assert_eq!(props.len(), 9);
        assert_eq!(props.get("k0"), Some(&Value::Int(9)));
        assert_eq!(props.get("k8"), Some(&Value::Int(8)));

        // Declared string field with invalid UTF-8 still fails closed.
        let mut bad = Vec::new();
        encode_len_field(10, &[0xff], &mut bad);
        let err = OpFields::parse(&bad, &[10], &[]).err().unwrap();
        assert!(err.to_string().contains("wire string is not valid UTF-8"));
    }
}
