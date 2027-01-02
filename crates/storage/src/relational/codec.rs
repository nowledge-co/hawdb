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

use super::{
    column_positions, rebuild_indexes, validate_foreign_keys, validate_row, validate_table_schema,
    MaterializedViewColumn, MaterializedViewDefinition, MaterializedViewExpression,
    RelationalBigIntArithmeticOperator, RelationalBigIntOperand, RelationalColumnDefault,
    RelationalColumnSchema, RelationalComparisonOp, RelationalConflictAction, RelationalError,
    RelationalForeignKeySchema, RelationalIndexSchema, RelationalInsertMode, RelationalKey,
    RelationalOverflowRef, RelationalOverflowSegment, RelationalPredicate,
    RelationalPrimaryKeyChangeCapture, RelationalPrimaryKeyChangeRebuildReason,
    RelationalReferentialAction, RelationalReplayAccess, RelationalReplayAccessSet, RelationalRow,
    RelationalRowComparisonField, RelationalScalarType, RelationalState,
    RelationalTablePrimaryKeyChanges, RelationalTableSchema, RelationalTableSegment,
    RelationalTransaction, RelationalUpdateAssignment, RelationalUpdateValue,
    RelationalUpsertAssignment, RelationalUpsertValue, RelationalValue, RelationalWrite, Uuid,
};
use crate::file_io::File;
use crate::{
    cache::ContentDigest,
    config::{DEFAULT_MAX_CHECKPOINT_ENCODED_BYTES, DEFAULT_MAX_WAL_RECORD_BYTES},
    scan::{FileSegmentRangeReader, SegmentReadRange},
};
use hawdb_integrity::{integrity_digest, IntegrityHasher, Sha256Digest, SHA256_BYTES};
use std::collections::{BTreeMap, BTreeSet};
use std::io::{Cursor, Read, Seek, SeekFrom, Write};
use std::num::NonZeroU64;
use std::path::Path;
use std::sync::Arc;

pub(crate) mod schema_encoding;

#[cfg(test)]
mod decimal_tests;
#[cfg(test)]
mod read_ahead_tests;
#[cfg(test)]
mod timestamp_tests;
#[cfg(test)]
mod vector_schema_tests;

#[cfg(test)]
mod compatibility_tests;

#[cfg(test)]
pub(crate) use checkpoint::{
    decode_relational_table_schema_with_work_context,
    encode_relational_table_schema_with_work_context,
};
mod checkpoint;
mod numeric;
mod row_root;
pub(crate) use checkpoint::{
    clone_string_with_work_context, decode_relational_checkpoint_file_with_work_context,
    decode_relational_table_schema_with_layout_and_work, decode_row_owned, decode_schema_owned,
    encode_relational_checkpoint_with_work_context,
    encode_relational_row_payload_with_work_context,
    encode_relational_table_schema_with_layout_and_work,
    validate_relational_table_schema_codec_shape_with_work_context, CheckpointOutputIo,
};
pub use row_root::decode_relational_checkpoint_from_row_root;
pub(in crate::relational) use row_root::{
    overflow_segment_is_root_backed, overflow_segments_by_digest_from_root,
};

const WAL_MAGIC: &[u8; 8] = b"SKRLWAL1";
const CHECKPOINT_MAGIC: &[u8; 8] = b"SKRLCKP1";
const CODEC_VERSION: u16 = 6;
/// The two legacy extensions were written independently, in different slots.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum IndexSchemaLayout {
    Full,
    Predicate,
    Include,
    Combined,
}
impl IndexSchemaLayout {
    fn from_codec(version: u16) -> Result<Self, RelationalError> {
        match version {
            3 => Ok(Self::Full),
            4 => Ok(Self::Predicate),
            5 => Ok(Self::Include),
            CODEC_VERSION => Ok(Self::Combined),
            found => Err(RelationalError::UnsupportedFormat(
                hawdb_core::error::StorageFormatError::UnsupportedVersion {
                    format: "relational durable codec",
                    found,
                    supported: CODEC_VERSION,
                },
            )),
        }
    }
    pub(super) fn has_includes(self) -> bool {
        matches!(self, Self::Include | Self::Combined)
    }
    fn has_predicates(self) -> bool {
        matches!(self, Self::Predicate | Self::Combined)
    }
}
const HEADER_BYTES: usize = 64;
const RELATIONAL_CHECKPOINT_ARTIFACT_ID: u64 = 1;

pub(crate) fn encode_relational_table_schema(
    schema: &RelationalTableSchema,
) -> Result<Vec<u8>, RelationalError> {
    validate_table_schema(schema)?;
    let mut encoder = Encoder::default();
    encoder.table_schema(schema)?;
    Ok(encoder.finish())
}

pub(crate) fn encode_relational_table_schema_for_layout(
    schema: &RelationalTableSchema,
    layout: IndexSchemaLayout,
) -> Result<Vec<u8>, RelationalError> {
    validate_table_schema(schema)?;
    let mut encoder = Encoder::default();
    schema_encoding::schema_for_layout(&mut encoder, schema.into(), layout)?;
    Ok(encoder.finish())
}

pub(crate) fn decode_relational_table_schema(
    encoded: &[u8],
    max_encoded_bytes: usize,
    max_schema_items: usize,
) -> Result<RelationalTableSchema, RelationalError> {
    decode_relational_table_schema_for_layout(
        encoded,
        max_encoded_bytes,
        max_schema_items,
        IndexSchemaLayout::Combined,
    )
}

pub(crate) fn decode_relational_table_schema_for_layout(
    encoded: &[u8],
    max_encoded_bytes: usize,
    max_schema_items: usize,
    layout: IndexSchemaLayout,
) -> Result<RelationalTableSchema, RelationalError> {
    if encoded.len() > max_encoded_bytes {
        return Err(RelationalError::Admission(format!(
            "relational table schema contains {} bytes, exceeding limit {max_encoded_bytes}",
            encoded.len()
        )));
    }
    let limits = RelationalDecodeLimits {
        max_record_bytes: max_encoded_bytes,
        max_tables: 1,
        max_writes: 0,
        max_rows: 0,
        max_values: max_schema_items,
        max_value_bytes: max_encoded_bytes,
        max_overflow_segments: 0,
        max_overflow_bytes: 0,
    };
    let mut decoder = Decoder::from_slice(encoded, limits, true);
    let schema = decoder.table_schema_for_layout(layout)?;
    decoder.finish()?;
    validate_table_schema(&schema)?;
    Ok(schema)
}

pub(crate) fn encode_relational_row_payload(
    row: &RelationalRow,
) -> Result<Vec<u8>, RelationalError> {
    let mut encoder = Encoder::default();
    encoder.row(row)?;
    Ok(encoder.finish())
}

pub(crate) fn decode_relational_row_payload(
    encoded: &[u8],
    max_values: usize,
    max_value_bytes: usize,
) -> Result<RelationalRow, RelationalError> {
    let limits = RelationalDecodeLimits {
        max_record_bytes: encoded.len(),
        max_tables: 0,
        max_writes: 0,
        max_rows: 1,
        max_values,
        max_value_bytes,
        max_overflow_segments: 0,
        max_overflow_bytes: 0,
    };
    let mut decoder = Decoder::from_slice(encoded, limits, false);
    let row = decoder.row()?;
    decoder.finish()?;
    Ok(row)
}

pub(super) fn validate_relational_table_schema_codec_shape(
    schema: &RelationalTableSchema,
    max_schema_items: usize,
) -> Result<(), RelationalError> {
    validate_table_schema(schema)?;
    for (context, count) in [
        ("columns", schema.columns.len()),
        ("primary-key columns", schema.primary_key.len()),
        ("unique constraints", schema.unique_constraints.len()),
        ("foreign keys", schema.foreign_keys.len()),
        ("indexes", schema.indexes.len()),
    ] {
        if count > max_schema_items {
            return Err(RelationalError::Admission(format!(
                "relational table schema contains {count} {context}, exceeding limit {max_schema_items}"
            )));
        }
    }
    Ok(())
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RelationalDecodeLimits {
    pub max_record_bytes: usize,
    pub max_tables: usize,
    pub max_writes: usize,
    pub max_rows: usize,
    pub max_values: usize,
    pub max_value_bytes: usize,
    pub max_overflow_segments: usize,
    pub max_overflow_bytes: usize,
}

impl RelationalDecodeLimits {
    pub fn wal() -> Self {
        Self {
            max_record_bytes: DEFAULT_MAX_WAL_RECORD_BYTES,
            max_tables: 1_024,
            max_writes: 100_000,
            // Tightening foreground work admission must not shrink durable
            // replay's decode allowance. Keep compatibility checked in tests.
            max_rows: 1_000_000,
            max_values: 2_000_000,
            max_value_bytes: 64 * 1024 * 1024,
            max_overflow_segments: 0,
            max_overflow_bytes: 0,
        }
    }

    pub fn checkpoint() -> Self {
        Self {
            max_record_bytes: usize::try_from(DEFAULT_MAX_CHECKPOINT_ENCODED_BYTES)
                .unwrap_or(usize::MAX),
            max_tables: 4_096,
            max_writes: 0,
            max_rows: 10_000_000,
            max_values: 100_000_000,
            max_value_bytes: 64 * 1024 * 1024,
            max_overflow_segments: 10_000_000,
            max_overflow_bytes: usize::try_from(DEFAULT_MAX_CHECKPOINT_ENCODED_BYTES)
                .unwrap_or(usize::MAX),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RelationalWalBatch {
    pub epoch: u64,
    pub transaction: RelationalTransaction,
    pub replay_access: Option<RelationalReplayAccessSet>,
    pub primary_key_changes: Option<RelationalPrimaryKeyChangeCapture>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EncodedRelationalWalBatch {
    pub record: Vec<u8>,
    pub primary_key_changes: RelationalPrimaryKeyChangeCapture,
}

#[derive(Debug, Clone)]
pub struct RelationalCheckpoint {
    pub epoch: u64,
    pub state: RelationalState,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum RelationalCheckpointIndexLoad {
    #[default]
    MaterializedPostings,
    OmitMaterializedPostings,
}

pub fn encode_relational_wal_batch(
    epoch: u64,
    transaction: &RelationalTransaction,
) -> Result<Vec<u8>, RelationalError> {
    encode_relational_wal_batch_inner(
        epoch,
        transaction,
        None,
        None,
        RelationalDecodeLimits::wal(),
    )
}

pub fn encode_relational_wal_batch_with_replay_access(
    epoch: u64,
    transaction: &RelationalTransaction,
    replay_access: Option<&RelationalReplayAccessSet>,
) -> Result<Vec<u8>, RelationalError> {
    encode_relational_wal_batch_inner(
        epoch,
        transaction,
        replay_access,
        None,
        RelationalDecodeLimits::wal(),
    )
}

pub fn encode_relational_wal_batch_with_captures(
    epoch: u64,
    transaction: &RelationalTransaction,
    replay_access: Option<&RelationalReplayAccessSet>,
    primary_key_changes: &RelationalPrimaryKeyChangeCapture,
) -> Result<EncodedRelationalWalBatch, RelationalError> {
    encode_wal_with_captures(
        epoch,
        transaction,
        replay_access,
        std::borrow::Cow::Borrowed(primary_key_changes),
    )
}

/// Like [`encode_relational_wal_batch_with_captures`], consuming
/// `primary_key_changes` by value so callers avoid cloning captured key vectors
/// on the hot commit path.
pub fn encode_relational_wal_batch_with_owned_captures(
    epoch: u64,
    transaction: &RelationalTransaction,
    replay_access: Option<&RelationalReplayAccessSet>,
    primary_key_changes: RelationalPrimaryKeyChangeCapture,
) -> Result<EncodedRelationalWalBatch, RelationalError> {
    encode_wal_with_captures(
        epoch,
        transaction,
        replay_access,
        std::borrow::Cow::Owned(primary_key_changes),
    )
}

#[doc(hidden)]
pub fn encode_relational_wal_batch_with_pending(
    epoch: u64,
    writes: &[super::bound_write::PendingRelationalWrite],
    replay_access: Option<&RelationalReplayAccessSet>,
    primary_key_changes: RelationalPrimaryKeyChangeCapture,
) -> Result<EncodedRelationalWalBatch, RelationalError> {
    let limits = RelationalDecodeLimits::wal();
    match encode_relational_wal_batch_pending_inner(
        epoch,
        writes,
        replay_access,
        Some(&primary_key_changes),
        limits,
    ) {
        Ok(record) => Ok(EncodedRelationalWalBatch {
            record,
            primary_key_changes,
        }),
        Err(exact_error @ RelationalError::Admission(_))
            if matches!(
                primary_key_changes,
                RelationalPrimaryKeyChangeCapture::Captured { .. }
            ) =>
        {
            let fallback = RelationalPrimaryKeyChangeCapture::RequiresRebuild {
                reason: RelationalPrimaryKeyChangeRebuildReason::WalEncodingLimitExceeded,
            };
            match encode_relational_wal_batch_pending_inner(
                epoch,
                writes,
                replay_access,
                Some(&fallback),
                limits,
            ) {
                Ok(record) => Ok(EncodedRelationalWalBatch {
                    record,
                    primary_key_changes: fallback,
                }),
                Err(_) => Err(exact_error),
            }
        }
        Err(error) => Err(error),
    }
}

fn encode_relational_wal_batch_pending_inner(
    epoch: u64,
    writes: &[super::bound_write::PendingRelationalWrite],
    replay_access: Option<&RelationalReplayAccessSet>,
    primary_key_changes: Option<&RelationalPrimaryKeyChangeCapture>,
    limits: RelationalDecodeLimits,
) -> Result<Vec<u8>, RelationalError> {
    if writes.len() > limits.max_writes {
        return Err(RelationalError::Admission(format!(
            "WAL contains {} writes, exceeding decoder limit {}",
            writes.len(),
            limits.max_writes
        )));
    }
    let rows = super::estimated_pending_mutation_rows(writes);
    if rows > limits.max_rows {
        return Err(RelationalError::Admission(format!(
            "WAL contains {rows} rows, exceeding decoder limit {} before WAL append",
            limits.max_rows
        )));
    }
    if replay_access.is_some_and(|access| access.entries().len() > limits.max_rows) {
        return Err(RelationalError::Admission(format!(
            "WAL replay access set exceeds decoder entry limit {} before WAL append",
            limits.max_rows
        )));
    }
    let mut payload = Encoder::with_reserved_header();
    payload.count(writes.len(), "WAL writes")?;
    for entry in writes {
        match entry {
            super::bound_write::PendingRelationalWrite::Write(write) => payload.write(write)?,
            super::bound_write::PendingRelationalWrite::Bound(bound) => {
                payload.bound_write(bound)?
            }
        }
    }
    payload.u8(u8::from(replay_access.is_some()));
    if let Some(replay_access) = replay_access {
        payload.count(replay_access.entries().len(), "WAL replay access entries")?;
        for entry in replay_access.entries() {
            payload.string(&entry.table)?;
            payload.key(&entry.primary_key)?;
        }
    }
    encode_primary_key_changes(&mut payload, primary_key_changes, limits)?;
    if payload.value_count > limits.max_values {
        return Err(RelationalError::Admission(format!(
            "WAL contains {} values, exceeding decoder limit {} before WAL append",
            payload.value_count, limits.max_values
        )));
    }
    let record = payload.finish();
    let record_bytes = record.len();
    if record_bytes > limits.max_record_bytes {
        return Err(RelationalError::Admission(format!(
            "relational WAL record contains {record_bytes} bytes, exceeding decoder limit {} before WAL append",
            limits.max_record_bytes
        )));
    }
    encode_envelope_in_place(WAL_MAGIC, epoch, record)
}

fn encode_wal_with_captures(
    epoch: u64,
    transaction: &RelationalTransaction,
    replay_access: Option<&RelationalReplayAccessSet>,
    primary_key_changes: std::borrow::Cow<'_, RelationalPrimaryKeyChangeCapture>,
) -> Result<EncodedRelationalWalBatch, RelationalError> {
    match encode_relational_wal_batch_inner(
        epoch,
        transaction,
        replay_access,
        Some(primary_key_changes.as_ref()),
        RelationalDecodeLimits::wal(),
    ) {
        Ok(record) => Ok(EncodedRelationalWalBatch {
            record,
            primary_key_changes: primary_key_changes.into_owned(),
        }),
        Err(exact_error @ RelationalError::Admission(_))
            if matches!(
                primary_key_changes.as_ref(),
                RelationalPrimaryKeyChangeCapture::Captured { .. }
            ) =>
        {
            let fallback = RelationalPrimaryKeyChangeCapture::RequiresRebuild {
                reason: RelationalPrimaryKeyChangeRebuildReason::WalEncodingLimitExceeded,
            };
            match encode_relational_wal_batch_inner(
                epoch,
                transaction,
                replay_access,
                Some(&fallback),
                RelationalDecodeLimits::wal(),
            ) {
                Ok(record) => Ok(EncodedRelationalWalBatch {
                    record,
                    primary_key_changes: fallback,
                }),
                Err(_) => Err(exact_error),
            }
        }
        Err(error) => Err(error),
    }
}

pub(super) fn encode_relational_wal_batch_inner(
    epoch: u64,
    transaction: &RelationalTransaction,
    replay_access: Option<&RelationalReplayAccessSet>,
    primary_key_changes: Option<&RelationalPrimaryKeyChangeCapture>,
    limits: RelationalDecodeLimits,
) -> Result<Vec<u8>, RelationalError> {
    if transaction.writes.len() > limits.max_writes {
        return Err(RelationalError::Admission(format!(
            "WAL contains {} writes, exceeding decoder limit {}",
            transaction.writes.len(),
            limits.max_writes
        )));
    }
    let rows = transaction.estimated_mutation_rows();
    if rows > limits.max_rows {
        return Err(RelationalError::Admission(format!(
            "WAL contains {rows} rows, exceeding decoder limit {} before WAL append",
            limits.max_rows
        )));
    }
    if replay_access.is_some_and(|access| access.entries().len() > limits.max_rows) {
        return Err(RelationalError::Admission(format!(
            "WAL replay access set exceeds decoder entry limit {} before WAL append",
            limits.max_rows
        )));
    }
    let mut payload = Encoder::with_reserved_header();
    payload.count(transaction.writes.len(), "WAL writes")?;
    for write in &transaction.writes {
        payload.write(write)?;
    }
    payload.u8(u8::from(replay_access.is_some()));
    if let Some(replay_access) = replay_access {
        payload.count(replay_access.entries().len(), "WAL replay access entries")?;
        for entry in replay_access.entries() {
            payload.string(&entry.table)?;
            payload.key(&entry.primary_key)?;
        }
    }
    encode_primary_key_changes(&mut payload, primary_key_changes, limits)?;
    if payload.value_count > limits.max_values {
        return Err(RelationalError::Admission(format!(
            "WAL contains {} values, exceeding decoder limit {} before WAL append",
            payload.value_count, limits.max_values
        )));
    }
    let record = payload.finish();
    let record_bytes = record.len();
    if record_bytes > limits.max_record_bytes {
        return Err(RelationalError::Admission(format!(
            "relational WAL record contains {record_bytes} bytes, exceeding decoder limit {} before WAL append",
            limits.max_record_bytes
        )));
    }
    encode_envelope_in_place(WAL_MAGIC, epoch, record)
}

fn encode_primary_key_changes(
    payload: &mut Encoder,
    capture: Option<&RelationalPrimaryKeyChangeCapture>,
    limits: RelationalDecodeLimits,
) -> Result<(), RelationalError> {
    match capture {
        None => payload.u8(0),
        Some(RelationalPrimaryKeyChangeCapture::Captured { tables, .. }) => {
            if !tables.windows(2).all(|pair| pair[0].table < pair[1].table) {
                return Err(RelationalError::Corruption(
                    "relational primary-key change tables must be strictly ordered".to_string(),
                ));
            }
            if let Some(table) = tables.iter().find(|table| {
                table.primary_keys.is_empty()
                    || !table.primary_keys.windows(2).all(|pair| pair[0] < pair[1])
            }) {
                return Err(RelationalError::Corruption(format!(
                    "relational primary-key changes for table {} must be non-empty and strictly ordered",
                    table.table
                )));
            }
            let entry_count = tables
                .iter()
                .map(|table| table.primary_keys.len())
                .try_fold(0usize, usize::checked_add)
                .ok_or_else(|| {
                    RelationalError::Admission(
                        "relational primary-key change count overflow".to_string(),
                    )
                })?;
            if tables.len() > limits.max_tables || entry_count > limits.max_rows {
                return Err(RelationalError::Admission(format!(
                    "relational primary-key changes contain {} tables and {entry_count} keys, exceeding decoder limits {}/{}",
                    tables.len(), limits.max_tables, limits.max_rows
                )));
            }
            payload.u8(1);
            payload.count(tables.len(), "relational primary-key change tables")?;
            for table in tables {
                payload.string(&table.table)?;
                payload.count(table.primary_keys.len(), "relational primary-key changes")?;
                for primary_key in &table.primary_keys {
                    payload.key(primary_key)?;
                }
            }
        }
        Some(RelationalPrimaryKeyChangeCapture::RequiresRebuild { reason }) => {
            payload.u8(2);
            payload.u8(primary_key_rebuild_reason_tag(*reason));
        }
    }
    Ok(())
}

const fn primary_key_rebuild_reason_tag(reason: RelationalPrimaryKeyChangeRebuildReason) -> u8 {
    match reason {
        RelationalPrimaryKeyChangeRebuildReason::SchemaRewrite => 0,
        RelationalPrimaryKeyChangeRebuildReason::CaptureLimitExceeded => 1,
        RelationalPrimaryKeyChangeRebuildReason::UnsupportedKeyEncoding => 2,
        RelationalPrimaryKeyChangeRebuildReason::WalEncodingLimitExceeded => 3,
        RelationalPrimaryKeyChangeRebuildReason::MissingWalCapture => 4,
        RelationalPrimaryKeyChangeRebuildReason::SnapshotReplacement => 5,
        RelationalPrimaryKeyChangeRebuildReason::MultipleRelationalTransactions => 6,
    }
}

fn decode_primary_key_rebuild_reason(
    tag: u8,
) -> Result<RelationalPrimaryKeyChangeRebuildReason, RelationalError> {
    match tag {
        0 => Ok(RelationalPrimaryKeyChangeRebuildReason::SchemaRewrite),
        1 => Ok(RelationalPrimaryKeyChangeRebuildReason::CaptureLimitExceeded),
        2 => Ok(RelationalPrimaryKeyChangeRebuildReason::UnsupportedKeyEncoding),
        3 => Ok(RelationalPrimaryKeyChangeRebuildReason::WalEncodingLimitExceeded),
        4 => Ok(RelationalPrimaryKeyChangeRebuildReason::MissingWalCapture),
        5 => Ok(RelationalPrimaryKeyChangeRebuildReason::SnapshotReplacement),
        6 => Ok(RelationalPrimaryKeyChangeRebuildReason::MultipleRelationalTransactions),
        _ => Err(RelationalError::Corruption(format!(
            "unknown relational primary-key rebuild reason tag {tag}"
        ))),
    }
}

pub fn decode_relational_wal_batch(
    bytes: &[u8],
    limits: RelationalDecodeLimits,
) -> Result<RelationalWalBatch, RelationalError> {
    let (epoch, payload, version) = decode_envelope(bytes, WAL_MAGIC, limits.max_record_bytes)?;
    decode_relational_wal_payload(
        epoch,
        Decoder::from_slice(payload, limits, false)
            .with_layout(IndexSchemaLayout::from_codec(version)?),
    )
}

pub(crate) fn decode_relational_wal_batch_owned(
    bytes: &[u8],
    limits: RelationalDecodeLimits,
    allocations: &crate::background::CheckpointDecodeContext,
) -> Result<RelationalWalBatch, RelationalError> {
    let (epoch, payload, version) = decode_envelope_with_work_context(
        bytes,
        WAL_MAGIC,
        limits.max_record_bytes,
        Some(allocations),
    )?;
    let input = checkpoint::schema::Input {
        source: SliceDecodeInput {
            bytes: payload,
            offset: 0,
        },
        work: allocations,
        allocations: Some(allocations),
    };
    decode_relational_wal_payload(
        epoch,
        Decoder::new(input, limits, false).with_layout(IndexSchemaLayout::from_codec(version)?),
    )
}

fn decode_relational_wal_payload<I: DecodeInput>(
    epoch: u64,
    mut decoder: Decoder<I>,
) -> Result<RelationalWalBatch, RelationalError> {
    let limits = decoder.limits;
    let write_count = decoder.count(limits.max_writes, "WAL writes")?;
    let writes = decoder.repeated(write_count, Decoder::write)?;
    let replay_access = if decoder.boolean("WAL replay access presence")? {
        let entry_count = decoder.count(limits.max_rows, "WAL replay access entries")?;
        let mut entries = decoder.vector_capacity(entry_count)?;
        for _ in 0..entry_count {
            entries.push(RelationalReplayAccess {
                table: decoder.string()?,
                primary_key: decoder.key()?,
            });
        }
        Some(RelationalReplayAccessSet::from_decoded_entries(entries)?)
    } else {
        None
    };
    let primary_key_changes = match decoder.u8()? {
        0 => None,
        1 => {
            const TABLE_FIXED_BYTES: usize = 4;
            const KEY_FIXED_BYTES: usize = 4;
            let table_count =
                decoder.count(limits.max_tables, "relational primary-key change tables")?;
            let mut tables = decoder.vector_capacity(table_count)?;
            let mut encoded_bytes = 0usize;
            let mut entry_count = 0usize;
            for _ in 0..table_count {
                let table = decoder.string()?;
                let key_count = decoder.count(
                    limits.max_rows.saturating_sub(entry_count),
                    "relational primary-key changes",
                )?;
                if key_count == 0 {
                    return Err(RelationalError::Corruption(format!(
                        "relational primary-key change table {table} contains no keys"
                    )));
                }
                entry_count = entry_count.checked_add(key_count).ok_or_else(|| {
                    RelationalError::Corruption(
                        "relational primary-key change count overflow".to_string(),
                    )
                })?;
                encoded_bytes = encoded_bytes
                    .checked_add(TABLE_FIXED_BYTES)
                    .and_then(|bytes| bytes.checked_add(table.len()))
                    .ok_or_else(|| {
                        RelationalError::Corruption(
                            "relational primary-key change byte count overflow".to_string(),
                        )
                    })?;
                let mut primary_keys = decoder.vector_capacity(key_count)?;
                for _ in 0..key_count {
                    let primary_key = decoder.key()?;
                    let key_bytes = if let Some(work) = decoder.input.checkpoint_work_context() {
                        super::ordered_key::CheckpointKeyEncoding::new(&primary_key, &[], work)
                            .map_err(|error| match error {
                                super::ordered_key::CheckpointKeyEncodeError::Key(error) => error,
                                super::ordered_key::CheckpointKeyEncodeError::Work(error) => {
                                    checkpoint::work_error(error)
                                }
                            })?
                            .encoded_len()
                    } else {
                        super::ordered_key::encoded_ordered_relational_key_len(&primary_key)
                            .map_err(|error| RelationalError::Corruption(error.to_string()))?
                    };
                    encoded_bytes = encoded_bytes
                        .checked_add(KEY_FIXED_BYTES)
                        .and_then(|bytes| bytes.checked_add(key_bytes))
                        .ok_or_else(|| {
                            RelationalError::Corruption(
                                "relational primary-key change byte count overflow".to_string(),
                            )
                        })?;
                    primary_keys.push(primary_key);
                }
                if !primary_keys.windows(2).all(|pair| pair[0] < pair[1]) {
                    return Err(RelationalError::Corruption(format!(
                        "relational primary-key changes for table {table} are unordered or duplicated"
                    )));
                }
                tables.push(RelationalTablePrimaryKeyChanges {
                    table,
                    primary_keys,
                });
            }
            if !tables.windows(2).all(|pair| pair[0].table < pair[1].table) {
                return Err(RelationalError::Corruption(
                    "relational primary-key change tables are unordered or duplicated".to_string(),
                ));
            }
            Some(RelationalPrimaryKeyChangeCapture::Captured {
                tables,
                encoded_bytes,
            })
        }
        2 => Some(RelationalPrimaryKeyChangeCapture::RequiresRebuild {
            reason: decode_primary_key_rebuild_reason(decoder.u8()?)?,
        }),
        tag => {
            return Err(RelationalError::Corruption(format!(
                "unknown relational primary-key change capture tag {tag}"
            )))
        }
    };
    decoder.finish()?;
    Ok(RelationalWalBatch {
        epoch,
        transaction: RelationalTransaction { writes },
        replay_access,
        primary_key_changes,
    })
}

pub fn encode_relational_checkpoint(
    epoch: u64,
    state: &RelationalState,
) -> Result<Vec<u8>, RelationalError> {
    let mut cursor = Cursor::new(Vec::new());
    encode_relational_checkpoint_to_writer(
        &mut cursor,
        epoch,
        state,
        RelationalDecodeLimits::checkpoint().max_record_bytes,
    )?;
    Ok(cursor.into_inner())
}

pub fn encode_relational_checkpoint_to_writer<W: Write + Seek>(
    writer: &mut W,
    epoch: u64,
    state: &RelationalState,
    max_record_bytes: usize,
) -> Result<u64, RelationalError> {
    validate_checkpoint_overflow_reachability(state)?;
    if max_record_bytes < HEADER_BYTES {
        return Err(RelationalError::Admission(format!(
            "relational checkpoint max_record_bytes {max_record_bytes} is smaller than its header"
        )));
    }
    writer
        .seek(SeekFrom::Start(HEADER_BYTES as u64))
        .map_err(|error| {
            RelationalError::from_io("failed to reserve relational checkpoint header", error)
        })?;
    let mut payload = CheckpointPayloadWriter::new(writer, max_record_bytes - HEADER_BYTES);

    let mut tables = Encoder::default();
    tables.count(state.schemas.len(), "checkpoint tables")?;
    payload.write_all(&tables.finish())?;
    for (name, schema) in state.schemas.iter() {
        let segment = state.segments.get(name.as_str()).ok_or_else(|| {
            RelationalError::Corruption(format!("table {name} is missing its row segment"))
        })?;
        let mut table = Encoder::default();
        table.string(name)?;
        table.table_schema(schema)?;
        table.u64(segment.last_row_id as u64);
        table.count(segment.rows.len(), "checkpoint rows")?;
        payload.write_all(&table.finish())?;
        for (key, row) in segment.rows.iter() {
            let mut encoded_row = Encoder::default();
            if schema.primary_key.is_empty() {
                super::validate_hidden_row_handle(key, segment.last_row_id)?;
                encoded_row.key(key)?;
            }
            encoded_row.row(row)?;
            payload.write_all(&encoded_row.finish())?;
        }
    }
    let mut overflow_count = Encoder::default();
    overflow_count.count(
        state.overflow_segments.len(),
        "checkpoint overflow segments",
    )?;
    payload.write_all(&overflow_count.finish())?;
    for (digest, envelope) in state.overflow_segments.iter() {
        let envelope = envelope.read()?;
        if integrity_digest(envelope.as_ref()).sha256 != *digest {
            return Err(RelationalError::Corruption(format!(
                "relational checkpoint overflow segment {digest} has an invalid digest"
            )));
        }
        let mut metadata = Encoder::default();
        metadata.sha256(*digest);
        metadata.u64(u64::try_from(envelope.len()).map_err(|_| {
            RelationalError::Admission("overflow envelope length does not fit u64".to_string())
        })?);
        payload.write_all(&metadata.finish())?;
        payload.write_all(&envelope)?;
    }
    let (payload_len, digest, writer) = payload.finish();
    let total_len = HEADER_BYTES
        .checked_add(payload_len)
        .ok_or_else(|| RelationalError::Admission("checkpoint size overflow".to_string()))?;
    let mut header = Vec::with_capacity(HEADER_BYTES);
    encode_envelope_header(
        &mut header,
        CHECKPOINT_MAGIC,
        epoch,
        payload_len as u64,
        digest,
    );
    writer.seek(SeekFrom::Start(0)).map_err(|error| {
        RelationalError::from_io("failed to seek relational checkpoint header", error)
    })?;
    writer.write_all(&header).map_err(|error| {
        RelationalError::from_io("failed to write relational checkpoint header", error)
    })?;
    writer
        .seek(SeekFrom::Start(total_len as u64))
        .map_err(|error| {
            RelationalError::from_io("failed to finish relational checkpoint", error)
        })?;
    Ok(total_len as u64)
}

pub fn decode_relational_checkpoint(
    bytes: &[u8],
    limits: RelationalDecodeLimits,
) -> Result<RelationalCheckpoint, RelationalError> {
    decode_relational_checkpoint_with_index_load(
        bytes,
        limits,
        RelationalCheckpointIndexLoad::MaterializedPostings,
    )
}

pub fn decode_relational_checkpoint_with_index_load(
    bytes: &[u8],
    limits: RelationalDecodeLimits,
    index_load: RelationalCheckpointIndexLoad,
) -> Result<RelationalCheckpoint, RelationalError> {
    decode_relational_checkpoint_with_storage(
        bytes,
        limits,
        OverflowDecodeStorage::Inline,
        index_load,
    )
}

/// Check a selected checkpoint's envelope and schemas without retaining its rows.
pub(crate) fn validate_relational_checkpoint_file_format(
    path: &Path,
) -> Result<(), RelationalError> {
    let limits = RelationalDecodeLimits::checkpoint();
    let length = crate::file_io::metadata(path)
        .map_err(|error| RelationalError::from_io("inspect relational checkpoint", error))?
        .len();
    if length > limits.max_record_bytes as u64 {
        return Err(RelationalError::Admission(
            "relational checkpoint format admission byte limit exceeded".into(),
        ));
    }
    let (_, input) = FileDecodeInput::open_checkpoint(path, length, limits)?;
    if let Err(error) = validate_codec_version(input.version) {
        input.verify_remaining()?;
        return Err(error);
    }
    let layout = IndexSchemaLayout::from_codec(input.version)?;
    let mut decoder =
        Decoder::new(ReadAheadFileInput::new(input), limits, false).with_layout(layout);
    let table_count = decoder.count(limits.max_tables, "checkpoint tables")?;
    for _ in 0..table_count {
        let name = decoder.string()?;
        let schema = match decoder.table_schema() {
            Err(error @ RelationalError::UnsupportedFormat(_)) => {
                decoder.input.verify_remaining()?;
                return Err(error);
            }
            result => result?,
        };
        if name != schema.name {
            return Err(RelationalError::Corruption(format!(
                "checkpoint has a mismatched table {name}"
            )));
        }
        let last_row_id = i64::try_from(decoder.u64()?)
            .map_err(|_| RelationalError::Corruption("invalid row ID high-water mark".into()))?;
        if !schema.primary_key.is_empty() && last_row_id != 0 {
            return Err(RelationalError::Corruption(
                "primary-key table has a hidden row ID allocator".into(),
            ));
        }
        let row_count = decoder.row_count()?;
        for _ in 0..row_count {
            if schema.primary_key.is_empty() {
                super::validate_hidden_row_handle(&decoder.key()?, last_row_id)?;
            }
            // Reuse value decoding to reach the next schema without building row maps.
            drop(decoder.row()?);
        }
    }
    decoder.input.verify_remaining()
}

pub fn decode_relational_checkpoint_file(
    path: &Path,
    limits: RelationalDecodeLimits,
) -> Result<RelationalCheckpoint, RelationalError> {
    decode_relational_checkpoint_file_with_index_load(
        path,
        limits,
        RelationalCheckpointIndexLoad::MaterializedPostings,
    )
}

pub fn decode_relational_checkpoint_file_with_index_load(
    path: &Path,
    limits: RelationalDecodeLimits,
    index_load: RelationalCheckpointIndexLoad,
) -> Result<RelationalCheckpoint, RelationalError> {
    let encoded_len = crate::file_io::metadata(path)
        .map_err(|error| {
            RelationalError::from_io(
                &format!("failed to inspect relational checkpoint {}", path.display()),
                error,
            )
        })?
        .len();
    if encoded_len > limits.max_record_bytes as u64 {
        return Err(RelationalError::Admission(format!(
            "relational checkpoint {} contains {encoded_len} bytes, exceeding max_record_bytes {}",
            path.display(),
            limits.max_record_bytes
        )));
    }
    let (epoch, input) = FileDecodeInput::open_checkpoint(path, encoded_len, limits)?;
    let mut reader = FileSegmentRangeReader::new();
    reader.register(RELATIONAL_CHECKPOINT_ARTIFACT_ID, path);
    decode_relational_checkpoint_from_decoder(
        epoch,
        Decoder::new(ReadAheadFileInput::new(input), limits, false),
        limits,
        OverflowDecodeStorage::File(Arc::new(reader)),
        index_load,
    )
}

enum OverflowDecodeStorage {
    Inline,
    File(Arc<FileSegmentRangeReader>),
}

fn decode_relational_checkpoint_with_storage(
    bytes: &[u8],
    limits: RelationalDecodeLimits,
    storage: OverflowDecodeStorage,
    index_load: RelationalCheckpointIndexLoad,
) -> Result<RelationalCheckpoint, RelationalError> {
    let (epoch, payload, version) =
        decode_envelope(bytes, CHECKPOINT_MAGIC, limits.max_record_bytes)?;
    decode_relational_checkpoint_from_decoder(
        epoch,
        Decoder::from_slice(payload, limits, true)
            .with_layout(IndexSchemaLayout::from_codec(version)?),
        limits,
        storage,
        index_load,
    )
}

fn decode_relational_checkpoint_from_decoder<I: DecodeInput>(
    epoch: u64,
    mut decoder: Decoder<I>,
    limits: RelationalDecodeLimits,
    storage: OverflowDecodeStorage,
    index_load: RelationalCheckpointIndexLoad,
) -> Result<RelationalCheckpoint, RelationalError> {
    if let Some(version) = decoder.input.codec_version() {
        if let Err(error) = validate_codec_version(version) {
            decoder.input.verify_remaining()?;
            return Err(error);
        }
        decoder.layout = IndexSchemaLayout::from_codec(version)?;
    }
    let work = decoder.input.checkpoint_work_context().cloned();
    let table_count = decoder.count(limits.max_tables, "checkpoint tables")?;
    let mut state = RelationalState::default();
    for _ in 0..table_count {
        let name = decoder.string()?;
        let schema = match decoder.table_schema() {
            Err(error @ RelationalError::UnsupportedFormat(_)) => {
                decoder.input.verify_remaining()?;
                return Err(error);
            }
            result => result?,
        };
        let unit = work
            .as_ref()
            .map(|work| work.start_unit().map_err(checkpoint::work_error))
            .transpose()?;
        if name != schema.name || state.schemas.contains_key(&name) {
            return Err(RelationalError::Corruption(format!(
                "checkpoint has a duplicate or mismatched table {name}"
            )));
        }
        if let Some(unit) = unit {
            unit.finish();
        }
        let positions = if let Some(work) = &work {
            Some(checkpoint::validate_table_schema_with_work_context(
                &schema, work,
            )?)
        } else {
            validate_table_schema(&schema)?;
            None
        };
        let last_row_id = i64::try_from(decoder.u64()?)
            .map_err(|_| RelationalError::Corruption("invalid row ID high-water mark".into()))?;
        if !schema.primary_key.is_empty() && last_row_id != 0 {
            return Err(RelationalError::Corruption(
                "primary-key table has a hidden row ID allocator".into(),
            ));
        }
        let row_count = decoder.row_count()?;
        let primary_key = if let (Some(work), Some(positions)) = (&work, &positions) {
            checkpoint::primary_key_positions_with_work_context(&schema, positions, work)?
        } else {
            column_positions(&schema, &schema.primary_key)?
        };
        let mut rows = BTreeMap::new();
        for _ in 0..row_count {
            let hidden_key = if schema.primary_key.is_empty() {
                let key = decoder.key()?;
                super::validate_hidden_row_handle(&key, last_row_id)?;
                Some(key)
            } else {
                None
            };
            let row = decoder.row()?;
            if let Some(work) = &work {
                checkpoint::validate_row_with_work_context(&schema, &row, work)?;
            } else {
                validate_row(&schema, &row)?;
            }
            let key = if let Some(key) = hidden_key {
                key
            } else if let Some(work) = &work {
                checkpoint::row_key_with_work_context(&row, &primary_key, work)?
            } else {
                super::row_key(&row, &primary_key)
            };
            let unit = work
                .as_ref()
                .map(|work| work.start_unit().map_err(checkpoint::work_error))
                .transpose()?;
            if rows.insert(key, row).is_some() {
                return Err(RelationalError::Corruption(format!(
                    "checkpoint table {name} contains duplicate primary keys"
                )));
            }
            if let Some(unit) = unit {
                unit.finish();
            }
        }
        let rows = if let Some(work) = &work {
            checkpoint::row_pages_with_work_context(rows, work)?
        } else {
            super::RelationalRowPages::from_map(rows)
        };
        let schema_name = if let Some(work) = &work {
            checkpoint::clone_string_with_work_context(&name, work)?
        } else {
            name.clone()
        };
        let unit = work
            .as_ref()
            .map(|work| work.start_unit().map_err(checkpoint::work_error))
            .transpose()?;
        state.schemas.insert(schema_name, Arc::new(schema.into()));
        state.bump_schema_epoch();
        state.segments.insert(
            Arc::from(name.as_str()),
            Arc::new(RelationalTableSegment {
                last_row_id,
                rows,
                indexes: BTreeMap::new(),
                _memory: Default::default(),
            }),
        );
        if let Some(unit) = unit {
            unit.finish();
        }
    }
    let overflow_count =
        decoder.count(limits.max_overflow_segments, "checkpoint overflow segments")?;
    for ordinal in 0..overflow_count {
        let digest = decoder.sha256()?;
        let overflow = decoder.overflow_segment()?;
        let unit = work
            .as_ref()
            .map(|work| work.start_unit().map_err(checkpoint::work_error))
            .transpose()?;
        if overflow.digest.sha256 != digest {
            return Err(RelationalError::Corruption(format!(
                "checkpoint overflow segment {digest} has an invalid digest"
            )));
        }
        let segment = match &storage {
            OverflowDecodeStorage::Inline => {
                RelationalOverflowSegment::Inline(Arc::from(overflow.bytes.ok_or_else(|| {
                    RelationalError::Corruption(
                        "inline checkpoint decoder discarded overflow bytes".to_string(),
                    )
                })?))
            }
            OverflowDecodeStorage::File(reader) => {
                let offset = HEADER_BYTES
                    .checked_add(overflow.payload_offset)
                    .ok_or_else(|| {
                        RelationalError::Corruption(
                            "checkpoint overflow file offset overflow".to_string(),
                        )
                    })?;
                let length = NonZeroU64::new(u64::try_from(overflow.len).map_err(|_| {
                    RelationalError::Corruption(
                        "checkpoint overflow length does not fit u64".to_string(),
                    )
                })?)
                .ok_or_else(|| {
                    RelationalError::Corruption(
                        "checkpoint contains an empty overflow segment".to_string(),
                    )
                })?;
                let range = SegmentReadRange::new(
                    RELATIONAL_CHECKPOINT_ARTIFACT_ID,
                    ordinal as u64,
                    offset as u64,
                    length,
                )
                .with_content_digest(ContentDigest(overflow.digest.crc32c.as_u64()));
                RelationalOverflowSegment::FileRange {
                    reader: Arc::clone(reader),
                    range,
                }
            }
        };
        if state.overflow_segments.insert(digest, segment).is_some() {
            return Err(RelationalError::Corruption(format!(
                "checkpoint contains duplicate overflow segment {digest}"
            )));
        }
        if let Some(unit) = unit {
            unit.finish();
        }
    }
    decoder.finish()?;
    if let Some(work) = &work {
        checkpoint::validate_reachability(&state, work)?;
    } else {
        validate_checkpoint_overflow_reachability(&state)?;
    }
    for schema in state.table_schemas() {
        super::materialized_view::validate_definition(&state, schema)?;
        if schema.materialized_view.is_some()
            && schema.search_index().is_none()
            && index_load == RelationalCheckpointIndexLoad::OmitMaterializedPostings
        {
            return Err(RelationalError::Admission(
                "materialized views do not support authoritative relational indexes".into(),
            ));
        }
    }
    if index_load == RelationalCheckpointIndexLoad::MaterializedPostings {
        if let Some(work) = &work {
            for table in state.schemas.keys() {
                checkpoint::rebuild_indexes_with_work_context(
                    &state.schemas,
                    &mut state.segments,
                    table,
                    work,
                )?;
            }
        } else {
            let table_names = state.schemas.keys().cloned().collect::<Vec<_>>();
            for table in table_names {
                rebuild_indexes(&mut state, &table)?;
            }
        }
    } else {
        state.materialized_index_postings_resident = false;
    }
    if let Some(work) = &work {
        checkpoint::validate_foreign_keys_with_work_context(&state, work)?;
        work.checkpoint().map_err(checkpoint::work_error)?;
    } else {
        validate_foreign_keys(&state)?;
    }
    Ok(RelationalCheckpoint { epoch, state })
}

fn validate_checkpoint_overflow_reachability(
    state: &RelationalState,
) -> Result<(), RelationalError> {
    let reachable = state
        .segments
        .values()
        .flat_map(|segment| segment.rows.values())
        .flat_map(|row| row.values())
        .filter_map(|value| match value {
            RelationalValue::Overflow(reference) => Some(&reference.digest),
            _ => None,
        })
        .collect::<BTreeSet<_>>();
    validate_overflow_digests(state, reachable.into_iter())
}

/// Each caller supplies distinct digests from the rows it validated.
fn validate_overflow_digests<'a>(
    state: &RelationalState,
    reachable: impl ExactSizeIterator<Item = &'a Sha256Digest>,
) -> Result<(), RelationalError> {
    let count = reachable.len();
    for digest in reachable {
        if !state.overflow_segments.contains_key(digest) {
            return Err(RelationalError::Corruption(format!(
                "checkpoint row references missing overflow segment {digest}"
            )));
        }
    }
    if count != state.overflow_segments.len() {
        return Err(RelationalError::Corruption(
            "checkpoint contains unreachable overflow segments".to_string(),
        ));
    }
    Ok(())
}

struct CheckpointPayloadWriter<'a, W> {
    writer: &'a mut W,
    max_payload_bytes: usize,
    payload_bytes: usize,
    hasher: IntegrityHasher,
}

impl<'a, W: Write> CheckpointPayloadWriter<'a, W> {
    fn new(writer: &'a mut W, max_payload_bytes: usize) -> Self {
        Self {
            writer,
            max_payload_bytes,
            payload_bytes: 0,
            hasher: IntegrityHasher::new(),
        }
    }

    fn write_all(&mut self, bytes: &[u8]) -> Result<(), RelationalError> {
        let next = self.payload_bytes.checked_add(bytes.len()).ok_or_else(|| {
            RelationalError::Admission("relational checkpoint size overflow".to_string())
        })?;
        if next > self.max_payload_bytes {
            return Err(RelationalError::Admission(format!(
                "relational checkpoint payload contains {next} bytes, exceeding limit {}",
                self.max_payload_bytes
            )));
        }
        self.writer.write_all(bytes).map_err(|error| {
            RelationalError::from_io("failed to stream relational checkpoint payload", error)
        })?;
        self.hasher.update(bytes);
        self.payload_bytes = next;
        Ok(())
    }

    fn finish(self) -> (usize, hawdb_integrity::IntegrityDigest, &'a mut W) {
        (self.payload_bytes, self.hasher.finish(), self.writer)
    }
}

fn encode_envelope_in_place(
    magic: &[u8; 8],
    epoch: u64,
    mut record: Vec<u8>,
) -> Result<Vec<u8>, RelationalError> {
    debug_assert!(record.len() >= HEADER_BYTES);
    let payload_len = u64::try_from(record.len() - HEADER_BYTES).map_err(|_| {
        RelationalError::Admission("relational durable payload is too large".to_string())
    })?;
    let digest = integrity_digest(&record[HEADER_BYTES..]);
    let mut header = [0u8; HEADER_BYTES];
    header[..8].copy_from_slice(magic);
    header[8..10].copy_from_slice(&CODEC_VERSION.to_le_bytes());
    header[10..12].copy_from_slice(&0_u16.to_le_bytes());
    header[12..20].copy_from_slice(&epoch.to_le_bytes());
    header[20..28].copy_from_slice(&payload_len.to_le_bytes());
    header[28..32].copy_from_slice(&digest.crc32c.get().to_le_bytes());
    header[32..HEADER_BYTES].copy_from_slice(digest.sha256.as_bytes());
    record[..HEADER_BYTES].copy_from_slice(&header);
    Ok(record)
}

#[cfg(test)]
fn encode_envelope(
    magic: &[u8; 8],
    epoch: u64,
    payload: Vec<u8>,
) -> Result<Vec<u8>, RelationalError> {
    let mut record = Vec::with_capacity(HEADER_BYTES + payload.len());
    record.resize(HEADER_BYTES, 0);
    record.extend_from_slice(&payload);
    encode_envelope_in_place(magic, epoch, record)
}

fn encode_envelope_header(
    output: &mut Vec<u8>,
    magic: &[u8; 8],
    epoch: u64,
    payload_len: u64,
    digest: hawdb_integrity::IntegrityDigest,
) {
    output.extend_from_slice(magic);
    output.extend_from_slice(&CODEC_VERSION.to_le_bytes());
    output.extend_from_slice(&0_u16.to_le_bytes());
    output.extend_from_slice(&epoch.to_le_bytes());
    output.extend_from_slice(&payload_len.to_le_bytes());
    output.extend_from_slice(&digest.crc32c.get().to_le_bytes());
    output.extend_from_slice(digest.sha256.as_bytes());
    debug_assert_eq!(output.len(), HEADER_BYTES);
}

fn decode_envelope<'a>(
    bytes: &'a [u8],
    expected_magic: &[u8; 8],
    max_record_bytes: usize,
) -> Result<(u64, &'a [u8], u16), RelationalError> {
    decode_envelope_with_work_context(bytes, expected_magic, max_record_bytes, None)
}

fn decode_envelope_with_work_context<'a>(
    bytes: &'a [u8],
    expected_magic: &[u8; 8],
    max_record_bytes: usize,
    work: Option<&crate::background::CheckpointWorkContext>,
) -> Result<(u64, &'a [u8], u16), RelationalError> {
    if let Some(work) = work {
        work.checkpoint().map_err(checkpoint::work_error)?;
    }
    if bytes.len() > max_record_bytes {
        return Err(RelationalError::Admission(format!(
            "relational durable record contains {} bytes, exceeding max_record_bytes {max_record_bytes}",
            bytes.len()
        )));
    }
    if bytes.len() < HEADER_BYTES || &bytes[..8] != expected_magic {
        return Err(RelationalError::Corruption(
            "invalid relational durable record header".to_string(),
        ));
    }
    let version = u16::from_le_bytes(bytes[8..10].try_into().expect("fixed header"));
    let flags = u16::from_le_bytes(bytes[10..12].try_into().expect("fixed header"));
    let epoch = u64::from_le_bytes(bytes[12..20].try_into().expect("fixed header"));
    let payload_len = usize::try_from(u64::from_le_bytes(
        bytes[20..28].try_into().expect("fixed header"),
    ))
    .map_err(|_| RelationalError::Corruption("durable payload length overflows usize".into()))?;
    let expected_len = HEADER_BYTES
        .checked_add(payload_len)
        .ok_or_else(|| RelationalError::Corruption("durable record length overflow".to_string()))?;
    if bytes.len() != expected_len {
        return Err(RelationalError::Corruption(format!(
            "relational durable record length mismatch: expected {expected_len}, got {}",
            bytes.len()
        )));
    }
    let payload = &bytes[HEADER_BYTES..];
    let digest = if let Some(work) = work {
        let mut hasher = IntegrityHasher::new();
        for block in payload.chunks(64 * 1024) {
            let unit = work.start_unit().map_err(checkpoint::work_error)?;
            hasher.update(block);
            unit.finish();
        }
        work.checkpoint().map_err(checkpoint::work_error)?;
        hasher.finish()
    } else {
        integrity_digest(payload)
    };
    let expected_crc = u32::from_le_bytes(bytes[28..32].try_into().expect("fixed header"));
    if digest.crc32c.get() != expected_crc
        || digest.sha256.as_bytes() != &bytes[32..32 + SHA256_BYTES]
    {
        return Err(RelationalError::Corruption(
            "relational durable record checksum mismatch".to_string(),
        ));
    }
    validate_codec_version(version)?;
    validate_codec_flags(flags)?;
    Ok((epoch, payload, version))
}

fn validate_codec_version(version: u16) -> Result<(), RelationalError> {
    if !matches!(version, 3..=CODEC_VERSION) {
        return Err(RelationalError::UnsupportedFormat(
            hawdb_core::StorageFormatError::UnsupportedVersion {
                format: hawdb_core::RELATIONAL_DURABLE_CODEC_FORMAT,
                found: version,
                supported: CODEC_VERSION,
            },
        ));
    }
    Ok(())
}

fn validate_codec_flags(flags: u16) -> Result<(), RelationalError> {
    if flags != 0 {
        return Err(RelationalError::Corruption(format!(
            "non-zero relational durable codec reserved flags {flags}"
        )));
    }
    Ok(())
}

#[derive(Default)]
struct Encoder {
    bytes: Vec<u8>,
    value_count: usize,
}

impl Encoder {
    fn with_reserved_header() -> Self {
        Self {
            bytes: vec![0_u8; HEADER_BYTES],
            value_count: 0,
        }
    }

    fn finish(self) -> Vec<u8> {
        self.bytes
    }

    fn count(&mut self, count: usize, context: &str) -> Result<(), RelationalError> {
        let count = u32::try_from(count).map_err(|_| {
            RelationalError::Admission(format!("{context} count exceeds durable codec limit"))
        })?;
        self.u32(count);
        Ok(())
    }

    fn u8(&mut self, value: u8) {
        self.bytes.push(value);
    }

    fn u32(&mut self, value: u32) {
        self.bytes.extend_from_slice(&value.to_le_bytes());
    }

    fn u64(&mut self, value: u64) {
        self.bytes.extend_from_slice(&value.to_le_bytes());
    }

    fn sha256(&mut self, digest: Sha256Digest) {
        self.bytes.extend_from_slice(digest.as_bytes());
    }

    fn string(&mut self, value: &str) -> Result<(), RelationalError> {
        self.bytes(value.as_bytes())
    }

    fn bytes(&mut self, value: &[u8]) -> Result<(), RelationalError> {
        let len = u64::try_from(value.len()).map_err(|_| {
            RelationalError::Admission("durable byte string is too large".to_string())
        })?;
        self.u64(len);
        self.bytes.extend_from_slice(value);
        Ok(())
    }

    fn string_list(&mut self, values: &[String]) -> Result<(), RelationalError> {
        self.count(values.len(), "string list")?;
        for value in values {
            self.string(value)?;
        }
        Ok(())
    }

    fn scalar_type(&mut self, scalar_type: RelationalScalarType) {
        self.u8(match scalar_type {
            RelationalScalarType::Boolean => 1,
            RelationalScalarType::BigInt => 2,
            RelationalScalarType::DoublePrecision => 3,
            RelationalScalarType::Text => 4,
            RelationalScalarType::Bytea => 5,
            RelationalScalarType::Uuid => 6,
            RelationalScalarType::Vector(_) => 7,
            RelationalScalarType::Decimal(_) => 8,
            RelationalScalarType::Timestamp(_) => 9,
            RelationalScalarType::TimestampTz(_) => 10,
        });
        if let RelationalScalarType::Vector(dimension) = scalar_type {
            self.u32(dimension.get());
        }
        if let RelationalScalarType::Decimal(kind) = scalar_type {
            self.u8(kind.precision());
            self.u8(kind.scale());
        }
        if let RelationalScalarType::Timestamp(precision)
        | RelationalScalarType::TimestampTz(precision) = scalar_type
        {
            self.u8(precision.get());
        }
    }

    fn value(&mut self, value: &RelationalValue) -> Result<(), RelationalError> {
        self.value_count = self.value_count.checked_add(1).ok_or_else(|| {
            RelationalError::Admission("encoded value count overflow".to_string())
        })?;
        schema_encoding::value(self, value)
    }

    fn row(&mut self, row: &RelationalRow) -> Result<(), RelationalError> {
        schema_encoding::row(self, row)
    }

    fn key(&mut self, key: &RelationalKey) -> Result<(), RelationalError> {
        self.count(key.0.len(), "key values")?;
        for value in &key.0 {
            self.value(value)?;
        }
        Ok(())
    }

    fn table_schema(&mut self, schema: &RelationalTableSchema) -> Result<(), RelationalError> {
        schema_encoding::schema(self, schema.into())
    }

    fn column_default_logical(
        &mut self,
        default: &Option<RelationalColumnDefault>,
    ) -> Result<(), RelationalError> {
        match default {
            None => self.u8(0),
            Some(RelationalColumnDefault::Literal(value)) => {
                self.u8(1);
                self.logical_value(value)?;
            }
            Some(RelationalColumnDefault::UuidV7) => self.u8(2),
            Some(RelationalColumnDefault::CurrentTimestamp(kind)) => {
                self.u8(3);
                for byte in super::clock_default_bytes(*kind) {
                    self.u8(byte);
                }
            }
            Some(RelationalColumnDefault::Identity(spec)) => {
                self.u8(4);
                for byte in super::identity_default_bytes(*spec) {
                    self.u8(byte);
                }
            }
        }
        Ok(())
    }

    fn index(&mut self, index: &RelationalIndexSchema) -> Result<(), RelationalError> {
        self.string(&index.name)?;
        self.string_list(&index.columns)?;
        self.string_list(&index.included_columns)?;
        self.u8(u8::from(index.unique));
        self.u8(u8::from(index.predicate.is_some()));
        if let Some(predicate) = &index.predicate {
            self.predicate(predicate)?;
        }
        Ok(())
    }

    fn write(&mut self, write: &RelationalWrite) -> Result<(), RelationalError> {
        match write {
            RelationalWrite::DropMaterializedView { table } => {
                self.u8(9);
                self.string(table)?;
            }
            RelationalWrite::DropTable { table } => {
                self.u8(12);
                self.string(table)?;
            }
            RelationalWrite::DropIndex { table, index } => {
                self.u8(13);
                self.string(table)?;
                self.string(index)?;
            }
            RelationalWrite::RenameTable { table, new_name } => {
                self.u8(14);
                self.string(table)?;
                self.string(new_name)?;
            }
            RelationalWrite::RenameColumn {
                table,
                old_name,
                new_name,
            } => {
                self.u8(15);
                self.string(table)?;
                self.string(old_name)?;
                self.string(new_name)?;
            }
            RelationalWrite::DropColumn { table, column } => {
                self.u8(16);
                self.string(table)?;
                self.string(column)?;
            }
            RelationalWrite::AdvanceIdentity {
                table,
                column,
                next_value,
            } => {
                self.u8(17);
                self.string(table)?;
                self.string(column)?;
                match next_value {
                    Some(value) => {
                        self.u8(1);
                        self.u64(*value as u64);
                    }
                    None => {
                        self.u8(0);
                    }
                }
            }
            RelationalWrite::CreateTable(schema) => {
                self.u8(1);
                self.table_schema(schema)?;
            }
            RelationalWrite::CreateSearchIndexDeferred(schema) => {
                self.u8(10);
                self.table_schema(schema)?;
            }
            RelationalWrite::BackfillSearchIndexChunk {
                table,
                max_rows,
                max_work_units,
            } => {
                self.u8(11);
                self.string(table)?;
                self.u64(u64::try_from(*max_rows).map_err(|_| {
                    RelationalError::Corruption("search index backfill max_rows overflow".into())
                })?);
                self.u64(u64::try_from(*max_work_units).map_err(|_| {
                    RelationalError::Corruption(
                        "search index backfill max_work_units overflow".into(),
                    )
                })?);
            }
            RelationalWrite::AddColumn { table, column } => {
                self.u8(8);
                self.string(table)?;
                self.string(&column.name)?;
                self.scalar_type(column.scalar_type);
                self.u8(u8::from(column.nullable));
                self.column_default_logical(&column.default)?;
            }
            RelationalWrite::CreateIndex { table, index } => {
                self.u8(2);
                self.string(table)?;
                self.index(index)?;
            }
            RelationalWrite::Insert { table, rows, mode } => {
                self.u8(3);
                self.string(table)?;
                self.u8(match mode {
                    RelationalInsertMode::Error => 0,
                    RelationalInsertMode::Replace => 1,
                });
                self.count(rows.len(), "insert rows")?;
                for row in rows {
                    if row
                        .values()
                        .iter()
                        .any(|value| matches!(value, RelationalValue::Overflow(_)))
                    {
                        return Err(RelationalError::Durability(
                            "WAL transactions must contain logical values, not overflow references"
                                .to_string(),
                        ));
                    }
                    self.row(row)?;
                }
            }
            RelationalWrite::Upsert {
                table,
                rows,
                conflict_columns,
                action,
            } => {
                self.u8(5);
                self.string(table)?;
                self.string_list(conflict_columns)?;
                match action {
                    RelationalConflictAction::DoNothing => self.u8(0),
                    RelationalConflictAction::Update(assignments) => {
                        self.u8(1);
                        self.count(assignments.len(), "upsert assignments")?;
                        for assignment in assignments {
                            self.string(&assignment.column)?;
                            match &assignment.value {
                                RelationalUpsertValue::ExcludedColumn(column) => {
                                    self.u8(0);
                                    self.string(column)?;
                                }
                                RelationalUpsertValue::Value(value) => {
                                    self.u8(1);
                                    self.logical_value(value)?;
                                }
                            }
                        }
                    }
                }
                self.count(rows.len(), "upsert rows")?;
                for row in rows {
                    if row
                        .values()
                        .iter()
                        .any(|value| matches!(value, RelationalValue::Overflow(_)))
                    {
                        return Err(RelationalError::Durability(
                            "WAL transactions must contain logical values, not overflow references"
                                .to_string(),
                        ));
                    }
                    self.row(row)?;
                }
            }
            RelationalWrite::DeleteByPrimaryKey { table, keys } => {
                self.u8(4);
                self.string(table)?;
                self.count(keys.len(), "delete keys")?;
                for key in keys {
                    self.count(key.0.len(), "key values")?;
                    for value in &key.0 {
                        self.value(value)?;
                    }
                }
            }
            RelationalWrite::DeleteWhere { table, predicate } => {
                self.u8(6);
                self.string(table)?;
                self.predicate(predicate)?;
            }
            RelationalWrite::UpdateWhere {
                table,
                assignments,
                predicate,
            } => {
                self.u8(7);
                self.string(table)?;
                self.count(assignments.len(), "update assignments")?;
                for assignment in assignments {
                    self.string(&assignment.column)?;
                    match &assignment.value {
                        RelationalUpdateValue::Numeric(expression) => {
                            self.u8(3);
                            numeric::encode(self, expression)?;
                        }
                        RelationalUpdateValue::Column(column) => {
                            self.u8(0);
                            self.string(column)?;
                        }
                        RelationalUpdateValue::Value(value) => {
                            self.u8(1);
                            self.logical_value(value)?;
                        }
                        RelationalUpdateValue::BigIntArithmetic {
                            left,
                            operator,
                            right,
                        } => {
                            self.u8(2);
                            self.bigint_arithmetic_operand(left)?;
                            self.u8(match operator {
                                RelationalBigIntArithmeticOperator::Add => 0,
                                RelationalBigIntArithmeticOperator::Subtract => 1,
                            });
                            self.bigint_arithmetic_operand(right)?;
                        }
                    }
                }
                self.predicate(predicate)?;
            }
        }
        Ok(())
    }

    fn logical_value(&mut self, value: &RelationalValue) -> Result<(), RelationalError> {
        if matches!(value, RelationalValue::Overflow(_)) {
            return Err(RelationalError::Durability(
                "WAL predicates and assignments must contain logical values".to_string(),
            ));
        }
        self.value(value)
    }

    fn bigint_arithmetic_operand(
        &mut self,
        operand: &RelationalBigIntOperand,
    ) -> Result<(), RelationalError> {
        match operand {
            RelationalBigIntOperand::Column(column) => {
                self.u8(0);
                self.string(column)
            }
            RelationalBigIntOperand::Value(value) => {
                self.u8(1);
                self.logical_value(value)
            }
        }
    }

    fn predicate(&mut self, predicate: &RelationalPredicate) -> Result<(), RelationalError> {
        schema_encoding::predicate(self, predicate)
    }

    fn bound_write(
        &mut self,
        write: &super::bound_write::BoundRelationalWrite,
    ) -> Result<(), RelationalError> {
        use super::bound_write::{BoundUpdateValue, BoundWritePlan};
        let params = &write.params;
        match write.plan.as_ref() {
            BoundWritePlan::Insert { table, mode } => {
                self.u8(3);
                self.string(table.as_ref())?;
                self.u8(match mode {
                    RelationalInsertMode::Error => 0,
                    RelationalInsertMode::Replace => 1,
                });
                let row_count = usize::from(write.insert_row.is_some());
                self.count(row_count, "insert rows")?;
                if let Some(row) = write.insert_row.as_ref() {
                    if row
                        .values()
                        .iter()
                        .any(|value| matches!(value, RelationalValue::Overflow(_)))
                    {
                        return Err(RelationalError::Durability(
                            "WAL transactions must contain logical values, not overflow references"
                                .to_string(),
                        ));
                    }
                    self.row(row)?;
                }
            }
            BoundWritePlan::DeleteWhere { table, predicate } => {
                self.u8(6);
                self.string(table.as_ref())?;
                self.bound_predicate(predicate, params)?;
            }
            BoundWritePlan::UpdateWhere {
                table,
                assignments,
                predicate,
            } => {
                self.u8(7);
                self.string(table.as_ref())?;
                self.count(assignments.len(), "update assignments")?;
                for assignment in assignments.iter() {
                    self.string(assignment.column.as_ref())?;
                    match &assignment.value {
                        BoundUpdateValue::Numeric(expression) => {
                            self.u8(3);
                            expression.node_count()?;
                            self.bound_numeric_node(expression, params)?;
                        }
                        BoundUpdateValue::Column(column) => {
                            self.u8(0);
                            self.string(column.as_ref())?;
                        }
                        BoundUpdateValue::Value(value) => {
                            self.u8(1);
                            self.logical_value(value)?;
                        }
                        BoundUpdateValue::Param(slot) => {
                            self.u8(1);
                            self.logical_value(params.get(*slot))?;
                        }
                        BoundUpdateValue::BigIntArithmetic {
                            left,
                            operator,
                            right,
                        } => {
                            self.u8(2);
                            self.bound_bigint_arithmetic_operand(left, params)?;
                            self.u8(match operator {
                                RelationalBigIntArithmeticOperator::Add => 0,
                                RelationalBigIntArithmeticOperator::Subtract => 1,
                            });
                            self.bound_bigint_arithmetic_operand(right, params)?;
                        }
                    }
                }
                self.bound_predicate(predicate, params)?;
            }
        }
        Ok(())
    }

    fn bound_bigint_arithmetic_operand(
        &mut self,
        operand: &super::bound_write::BoundBigIntOperand,
        params: &super::bound_write::BoundParams,
    ) -> Result<(), RelationalError> {
        use super::bound_write::BoundBigIntOperand as O;
        match operand {
            O::Column(column) => {
                self.u8(0);
                self.string(column.as_ref())
            }
            O::Value(value) => {
                self.u8(1);
                self.logical_value(value)
            }
            O::Param(slot) => {
                self.u8(1);
                self.logical_value(params.get(*slot))
            }
        }
    }

    fn bound_numeric_node(
        &mut self,
        expression: &super::bound_write::BoundNumericExpr,
        params: &super::bound_write::BoundParams,
    ) -> Result<(), RelationalError> {
        use super::bound_write::BoundNumericExpr as B;
        match expression {
            B::Value(value) => self.bound_numeric_value(value),
            B::Param(slot) => self.bound_numeric_value(params.get(*slot)),
            B::Column(column) => {
                self.u8(1);
                self.string(column.as_ref())
            }
            B::Binary { left, op, right } => {
                self.u8(2);
                self.u8(match op {
                    hawdb_core::numeric::NumericBinaryOp::Add => 0,
                    hawdb_core::numeric::NumericBinaryOp::Subtract => 1,
                    hawdb_core::numeric::NumericBinaryOp::Multiply => 2,
                    hawdb_core::numeric::NumericBinaryOp::Divide => 3,
                    hawdb_core::numeric::NumericBinaryOp::Remainder => 4,
                });
                self.bound_numeric_node(left, params)?;
                self.bound_numeric_node(right, params)
            }
            B::Negate(inner) => {
                self.u8(3);
                self.bound_numeric_node(inner, params)
            }
            B::Cast { expression, target } => {
                self.u8(4);
                match target {
                    hawdb_core::numeric::NumericType::BigInt => self.u8(0),
                    hawdb_core::numeric::NumericType::DoublePrecision => self.u8(1),
                    hawdb_core::numeric::NumericType::Decimal(kind) => {
                        self.u8(2);
                        self.u8(kind.precision());
                        self.u8(kind.scale());
                    }
                }
                self.bound_numeric_node(expression, params)
            }
        }
    }

    fn bound_numeric_value(&mut self, value: &RelationalValue) -> Result<(), RelationalError> {
        if !matches!(
            value,
            RelationalValue::Null
                | RelationalValue::BigInt(_)
                | RelationalValue::DoublePrecision(_)
                | RelationalValue::Decimal(_)
                | RelationalValue::Text(_)
        ) {
            return Err(RelationalError::Durability(
                "numeric expression contains an unsupported value".into(),
            ));
        }
        self.u8(0);
        self.value(value)
    }

    fn bound_predicate(
        &mut self,
        predicate: &super::bound_write::BoundPredicate,
        params: &super::bound_write::BoundParams,
    ) -> Result<(), RelationalError> {
        use super::bound_write::BoundPredicate as P;
        match predicate {
            P::And(left, right) => {
                self.u8(0);
                self.bound_predicate(left, params)?;
                self.bound_predicate(right, params)
            }
            P::Or(left, right) => {
                self.u8(1);
                self.bound_predicate(left, params)?;
                self.bound_predicate(right, params)
            }
            P::Not(inner) => {
                self.u8(2);
                self.bound_predicate(inner, params)
            }
            P::CompareConst { column, op, value } => {
                self.u8(3);
                self.string(column.as_ref())?;
                self.u8(schema_encoding::comparison_tag(*op));
                self.logical_value(value)
            }
            P::CompareParam { column, op, slot } => {
                self.u8(3);
                self.string(column.as_ref())?;
                self.u8(schema_encoding::comparison_tag(*op));
                self.logical_value(params.get(*slot))
            }
            P::IsNull { column, negated } => {
                self.u8(4);
                self.string(column.as_ref())?;
                self.u8(u8::from(*negated));
                Ok(())
            }
        }
    }
}

trait DecodeInput {
    fn codec_version(&self) -> Option<u16> {
        None
    }
    fn checkpoint_work_context(&self) -> Option<&crate::background::CheckpointWorkContext> {
        None
    }
    fn checkpoint_allocation_context(&self) -> Option<&crate::background::CheckpointDecodeContext> {
        None
    }
    fn len(&self) -> usize;
    fn position(&self) -> usize;
    fn read_exact(&mut self, output: &mut [u8]) -> Result<(), RelationalError>;
    fn finish(self) -> Result<(), RelationalError>;

    /// Verify the envelope before reporting an unsupported schema capability.
    /// Streaming readers may not have reached the checksum boundary yet.
    fn verify_remaining(mut self) -> Result<(), RelationalError>
    where
        Self: Sized,
    {
        let mut buffer = [0_u8; 8192];
        while self.position() < self.len() {
            let count = (self.len() - self.position()).min(buffer.len());
            self.read_exact(&mut buffer[..count])?;
        }
        self.finish()
    }
}

/// Read-ahead for the ordinary (uncontrolled) checkpoint decode and format
/// validation passes. The decoder pulls fields of a few bytes each; reading
/// them straight from `FileDecodeInput` costs one positioned read and one
/// checksum update per field (#1440). This reads and hashes the payload in
/// blocks of at most `READ_AHEAD_BYTES`, the block size of the controlled
/// `CheckpointFileInput`, and serves fields from the block. The block is
/// a fixed allocation, not charged to a memory owner: the ordinary path has
/// none, like the WAL reader's `BufReader`.
struct ReadAheadFileInput {
    inner: FileDecodeInput,
    buffer: Vec<u8>,
    buffer_position: usize,
    consumed: usize,
}

impl ReadAheadFileInput {
    const READ_AHEAD_BYTES: usize = 64 * 1024;

    fn new(inner: FileDecodeInput) -> Self {
        Self {
            buffer: Vec::with_capacity(inner.payload_len.min(Self::READ_AHEAD_BYTES)),
            inner,
            buffer_position: 0,
            consumed: 0,
        }
    }

    fn refill(&mut self) -> Result<(), RelationalError> {
        let length = self
            .inner
            .payload_len
            .saturating_sub(self.inner.offset)
            .min(Self::READ_AHEAD_BYTES);
        self.buffer.resize(length, 0);
        self.inner.read_exact(&mut self.buffer)?;
        self.buffer_position = 0;
        Ok(())
    }
}

impl DecodeInput for ReadAheadFileInput {
    fn codec_version(&self) -> Option<u16> {
        self.inner.codec_version()
    }

    fn len(&self) -> usize {
        self.inner.payload_len
    }

    fn position(&self) -> usize {
        self.consumed
    }

    fn read_exact(&mut self, output: &mut [u8]) -> Result<(), RelationalError> {
        // Check the whole request first, so truncation and overflow keep the
        // diagnostics and logical offsets of the unbuffered input.
        let end = self
            .consumed
            .checked_add(output.len())
            .ok_or_else(|| RelationalError::Corruption("durable decoder offset overflow".into()))?;
        if end > self.len() {
            return Err(RelationalError::Corruption(
                "truncated relational durable payload".into(),
            ));
        }
        let mut written = 0;
        while written < output.len() {
            if self.buffer_position == self.buffer.len() {
                self.refill()?;
            }
            let length = (output.len() - written).min(self.buffer.len() - self.buffer_position);
            output[written..written + length]
                .copy_from_slice(&self.buffer[self.buffer_position..self.buffer_position + length]);
            self.buffer_position += length;
            written += length;
        }
        self.consumed = end;
        Ok(())
    }

    fn finish(self) -> Result<(), RelationalError> {
        self.inner.finish()
    }
}

struct SliceDecodeInput<'a> {
    bytes: &'a [u8],
    offset: usize,
}

impl DecodeInput for SliceDecodeInput<'_> {
    fn len(&self) -> usize {
        self.bytes.len()
    }

    fn position(&self) -> usize {
        self.offset
    }

    fn read_exact(&mut self, output: &mut [u8]) -> Result<(), RelationalError> {
        let end = self.offset.checked_add(output.len()).ok_or_else(|| {
            RelationalError::Corruption("durable decoder offset overflow".to_string())
        })?;
        let bytes = self.bytes.get(self.offset..end).ok_or_else(|| {
            RelationalError::Corruption("truncated relational durable payload".to_string())
        })?;
        output.copy_from_slice(bytes);
        self.offset = end;
        Ok(())
    }

    fn finish(self) -> Result<(), RelationalError> {
        Ok(())
    }
}

struct FileDecodeInput {
    version: u16,
    file: File,
    payload_len: usize,
    offset: usize,
    expected_crc32c: u32,
    expected_sha256: [u8; SHA256_BYTES],
    hasher: IntegrityHasher,
}

impl FileDecodeInput {
    fn open_checkpoint(
        path: &Path,
        encoded_len: u64,
        limits: RelationalDecodeLimits,
    ) -> Result<(u64, Self), RelationalError> {
        let mut file = File::open(path).map_err(|error| {
            RelationalError::from_io(
                &format!("failed to open relational checkpoint {}", path.display()),
                error,
            )
        })?;
        let mut header = [0_u8; HEADER_BYTES];
        file.read_exact(&mut header).map_err(|error| {
            RelationalError::corrupt_io(
                &format!(
                    "failed to read relational checkpoint header {}",
                    path.display()
                ),
                error,
            )
        })?;
        if &header[..8] != CHECKPOINT_MAGIC {
            return Err(RelationalError::Corruption(
                "invalid relational durable record header".to_string(),
            ));
        }
        let version = u16::from_le_bytes(header[8..10].try_into().expect("fixed header"));
        let flags = u16::from_le_bytes(header[10..12].try_into().expect("fixed header"));
        let epoch = u64::from_le_bytes(header[12..20].try_into().expect("fixed header"));
        let payload_len = usize::try_from(u64::from_le_bytes(
            header[20..28].try_into().expect("fixed header"),
        ))
        .map_err(|_| {
            RelationalError::Corruption("durable payload length overflows usize".into())
        })?;
        let expected_len = HEADER_BYTES
            .checked_add(payload_len)
            .ok_or_else(|| RelationalError::Corruption("durable record length overflow".into()))?;
        if encoded_len != expected_len as u64 || expected_len > limits.max_record_bytes {
            return Err(RelationalError::Corruption(format!(
                "relational durable record length mismatch: expected {expected_len}, got {encoded_len}"
            )));
        }
        let expected_crc32c = u32::from_le_bytes(header[28..32].try_into().expect("fixed header"));
        let expected_sha256 = header[32..32 + SHA256_BYTES]
            .try_into()
            .expect("fixed SHA-256 digest");
        let input = Self {
            version,
            file,
            payload_len,
            offset: 0,
            expected_crc32c,
            expected_sha256,
            hasher: IntegrityHasher::new(),
        };
        if matches!(version, 3..=CODEC_VERSION) {
            validate_codec_flags(flags)?;
        }
        Ok((epoch, input))
    }
}

impl DecodeInput for FileDecodeInput {
    fn codec_version(&self) -> Option<u16> {
        Some(self.version)
    }
    fn len(&self) -> usize {
        self.payload_len
    }

    fn position(&self) -> usize {
        self.offset
    }

    fn read_exact(&mut self, output: &mut [u8]) -> Result<(), RelationalError> {
        let end = self.offset.checked_add(output.len()).ok_or_else(|| {
            RelationalError::Corruption("durable decoder offset overflow".to_string())
        })?;
        if end > self.payload_len {
            return Err(RelationalError::Corruption(
                "truncated relational durable payload".to_string(),
            ));
        }
        self.file.read_exact(output).map_err(|error| {
            RelationalError::corrupt_io("failed to read relational durable payload", error)
        })?;
        self.hasher.update(output);
        self.offset = end;
        Ok(())
    }

    fn finish(self) -> Result<(), RelationalError> {
        let digest = self.hasher.finish();
        if digest.crc32c.get() != self.expected_crc32c
            || digest.sha256.as_bytes() != &self.expected_sha256
        {
            return Err(RelationalError::Corruption(
                "relational durable record checksum mismatch".to_string(),
            ));
        }
        Ok(())
    }
}

struct DecodedOverflowSegment {
    payload_offset: usize,
    len: usize,
    bytes: Option<Vec<u8>>,
    digest: hawdb_integrity::IntegrityDigest,
}

struct Decoder<I> {
    input: I,
    limits: RelationalDecodeLimits,
    rows: usize,
    values: usize,
    value_bytes: usize,
    overflow_bytes: usize,
    retain_overflow_bytes: bool,
    layout: IndexSchemaLayout,
}

impl<'a> Decoder<SliceDecodeInput<'a>> {
    fn from_slice(
        bytes: &'a [u8],
        limits: RelationalDecodeLimits,
        retain_overflow_bytes: bool,
    ) -> Self {
        Self::new(
            SliceDecodeInput { bytes, offset: 0 },
            limits,
            retain_overflow_bytes,
        )
    }
}

impl<I: DecodeInput> Decoder<I> {
    fn vector_capacity<T>(&self, count: usize) -> Result<Vec<T>, RelationalError> {
        match self.input.checkpoint_allocation_context() {
            Some(context) => context
                .vector_capacity(count)
                .map_err(RelationalError::from_admission),
            None => Ok(Vec::with_capacity(count)),
        }
    }
    fn new(input: I, limits: RelationalDecodeLimits, retain_overflow_bytes: bool) -> Self {
        Self {
            input,
            limits,
            rows: 0,
            values: 0,
            value_bytes: 0,
            overflow_bytes: 0,
            retain_overflow_bytes,
            layout: IndexSchemaLayout::Combined,
        }
    }

    fn with_layout(mut self, layout: IndexSchemaLayout) -> Self {
        self.layout = layout;
        self
    }

    fn finish(self) -> Result<(), RelationalError> {
        if self.input.position() != self.input.len() {
            return Err(RelationalError::Corruption(format!(
                "relational durable payload has {} trailing bytes",
                self.input.len() - self.input.position()
            )));
        }
        self.input.finish()
    }

    fn fixed<const N: usize>(&mut self) -> Result<[u8; N], RelationalError> {
        let mut bytes = [0_u8; N];
        self.input.read_exact(&mut bytes)?;
        Ok(bytes)
    }

    fn u8(&mut self) -> Result<u8, RelationalError> {
        Ok(self.fixed::<1>()?[0])
    }

    fn u32(&mut self) -> Result<u32, RelationalError> {
        Ok(u32::from_le_bytes(self.fixed()?))
    }

    fn u64(&mut self) -> Result<u64, RelationalError> {
        Ok(u64::from_le_bytes(self.fixed()?))
    }

    fn sha256(&mut self) -> Result<Sha256Digest, RelationalError> {
        Ok(Sha256Digest::from_bytes(self.fixed()?))
    }

    fn count(&mut self, max: usize, context: &str) -> Result<usize, RelationalError> {
        let count = self.u32()? as usize;
        if count > max {
            return Err(RelationalError::Admission(format!(
                "decoded {context} count {count} exceeds limit {max}"
            )));
        }
        Ok(count)
    }

    fn bounded_bytes(&mut self, max: usize, context: &str) -> Result<Vec<u8>, RelationalError> {
        if let Some(work) = self.input.checkpoint_work_context().cloned() {
            return checkpoint::decode_bytes_with_work_context(self, max, context, &work);
        }
        let len = self.bounded_byte_length(max, context)?;
        let mut bytes = vec![0_u8; len];
        self.input.read_exact(&mut bytes)?;
        Ok(bytes)
    }

    fn bounded_byte_length(&mut self, max: usize, context: &str) -> Result<usize, RelationalError> {
        let len = usize::try_from(self.u64()?).map_err(|_| {
            RelationalError::Corruption(format!("decoded {context} length overflows usize"))
        })?;
        if len > max {
            return Err(RelationalError::Admission(format!(
                "decoded {context} contains {len} bytes, exceeding limit {max}"
            )));
        }
        Ok(len)
    }

    fn string(&mut self) -> Result<String, RelationalError> {
        if let Some(work) = self.input.checkpoint_work_context().cloned() {
            return checkpoint::decode_string_with_work_context(self, &work);
        }
        let bytes = self.bounded_bytes(self.limits.max_value_bytes, "string")?;
        self.charge_string_bytes(bytes.len())?;
        String::from_utf8(bytes).map_err(|error| {
            RelationalError::Corruption(format!("durable string is not valid UTF-8: {error}"))
        })
    }

    fn charge_string_bytes(&mut self, len: usize) -> Result<(), RelationalError> {
        self.value_bytes = self.value_bytes.checked_add(len).ok_or_else(|| {
            RelationalError::Admission("decoded value byte count overflow".to_string())
        })?;
        if self.value_bytes > self.limits.max_record_bytes {
            return Err(RelationalError::Admission(
                "decoded string bytes exceed record budget".to_string(),
            ));
        }
        Ok(())
    }

    fn overflow_segment(&mut self) -> Result<DecodedOverflowSegment, RelationalError> {
        let remaining = self
            .limits
            .max_overflow_bytes
            .saturating_sub(self.overflow_bytes);
        let len = usize::try_from(self.u64()?).map_err(|_| {
            RelationalError::Corruption(
                "decoded overflow segment length overflows usize".to_string(),
            )
        })?;
        if len > remaining {
            return Err(RelationalError::Admission(format!(
                "decoded overflow segment contains {len} bytes, exceeding remaining overflow budget {remaining}"
            )));
        }
        let payload_offset = self.input.position();
        let work = self.input.checkpoint_work_context().cloned();
        let unit = work
            .as_ref()
            .map(|work| work.start_unit().map_err(checkpoint::work_error))
            .transpose()?;
        let mut bytes = self.retain_overflow_bytes.then(|| Vec::with_capacity(len));
        if let Some(unit) = unit {
            unit.finish();
        }
        let mut hasher = IntegrityHasher::new();
        let mut remaining = len;
        let mut chunk = [0_u8; 64 * 1024];
        while remaining != 0 {
            let chunk_len = remaining.min(chunk.len());
            self.input.read_exact(&mut chunk[..chunk_len])?;
            let unit = work
                .as_ref()
                .map(|work| work.start_unit().map_err(checkpoint::work_error))
                .transpose()?;
            hasher.update(&chunk[..chunk_len]);
            if let Some(bytes) = &mut bytes {
                bytes.extend_from_slice(&chunk[..chunk_len]);
            }
            remaining -= chunk_len;
            if let Some(unit) = unit {
                unit.finish();
            }
        }
        self.overflow_bytes += len;
        if let Some(work) = work {
            work.checkpoint().map_err(checkpoint::work_error)?;
        }
        Ok(DecodedOverflowSegment {
            payload_offset,
            len,
            bytes,
            digest: hasher.finish(),
        })
    }

    fn repeated<T>(
        &mut self,
        count: usize,
        mut decode: impl FnMut(&mut Self) -> Result<T, RelationalError>,
    ) -> Result<Vec<T>, RelationalError> {
        let Some(work) = self.input.checkpoint_work_context().cloned() else {
            return (0..count).map(|_| decode(self)).collect();
        };
        // Reserve before holding a decode unit: admission consumes its own unit.
        let owned = self
            .input
            .checkpoint_allocation_context()
            .map(|context| {
                context
                    .vector_capacity(count)
                    .map_err(RelationalError::from_admission)
            })
            .transpose()?;
        let unit = work.start_unit().map_err(checkpoint::work_error)?;
        let mut values = owned.unwrap_or_else(|| Vec::with_capacity(count));
        unit.finish();
        for _ in 0..count {
            let value = decode(self)?;
            let unit = work.start_unit().map_err(checkpoint::work_error)?;
            values.push(value);
            unit.finish();
        }
        work.checkpoint().map_err(checkpoint::work_error)?;
        Ok(values)
    }

    fn string_list(&mut self) -> Result<Vec<String>, RelationalError> {
        let count = self.count(self.limits.max_values, "string list")?;
        self.repeated(count, Self::string)
    }

    fn scalar_type(&mut self) -> Result<RelationalScalarType, RelationalError> {
        match self.u8()? {
            1 => Ok(RelationalScalarType::Boolean),
            2 => Ok(RelationalScalarType::BigInt),
            3 => Ok(RelationalScalarType::DoublePrecision),
            4 => Ok(RelationalScalarType::Text),
            5 => Ok(RelationalScalarType::Bytea),
            6 => Ok(RelationalScalarType::Uuid),
            8 => hawdb_core::DecimalType::new(self.u8()?, self.u8()?)
                .map(RelationalScalarType::Decimal)
                .map_err(|error| RelationalError::Corruption(error.to_string())),
            7 => hawdb_core::VectorDimension::new(self.u32()?)
                .map(RelationalScalarType::Vector)
                .ok_or_else(|| RelationalError::Corruption("zero VECTOR dimension".into())),
            tag @ (9 | 10) => super::decode_timestamp_type(tag, self.u8()?),
            tag => Err(RelationalError::Corruption(format!(
                "invalid relational scalar type tag {tag} (corrupt, or written by a newer HawDB)"
            ))),
        }
    }

    fn value(&mut self) -> Result<RelationalValue, RelationalError> {
        self.values = self.values.checked_add(1).ok_or_else(|| {
            RelationalError::Admission("decoded value count overflow".to_string())
        })?;
        if self.values > self.limits.max_values {
            return Err(RelationalError::Admission(format!(
                "decoded value count exceeds limit {}",
                self.limits.max_values
            )));
        }
        match self.u8()? {
            0 => Ok(RelationalValue::Null),
            1 => match self.u8()? {
                0 => Ok(RelationalValue::Boolean(false)),
                1 => Ok(RelationalValue::Boolean(true)),
                tag => Err(RelationalError::Corruption(format!(
                    "invalid boolean tag {tag}"
                ))),
            },
            2 => Ok(RelationalValue::BigInt(i64::from_le_bytes(self.fixed()?))),
            3 => Ok(RelationalValue::DoublePrecision(f64::from_bits(
                self.u64()?,
            ))),
            4 => Ok(RelationalValue::Text(self.string()?)),
            5 => {
                let bytes = self.bounded_bytes(self.limits.max_value_bytes, "BYTEA value")?;
                self.value_bytes = self.value_bytes.checked_add(bytes.len()).ok_or_else(|| {
                    RelationalError::Admission("decoded value byte count overflow".to_string())
                })?;
                Ok(RelationalValue::Bytea(bytes))
            }
            6 => {
                let digest = self.sha256()?;
                let scalar_type = self.scalar_type()?;
                if !matches!(
                    scalar_type,
                    RelationalScalarType::Text | RelationalScalarType::Bytea
                ) {
                    return Err(RelationalError::Corruption(
                        "overflow values require TEXT or BYTEA".into(),
                    ));
                }
                let compressed_bytes = self.u64()?;
                let uncompressed_bytes = self.u64()?;
                let max_value_bytes = u64::try_from(self.limits.max_value_bytes).map_err(|_| {
                    RelationalError::Admission(
                        "relational value limit does not fit u64".to_string(),
                    )
                })?;
                if uncompressed_bytes == 0
                    || compressed_bytes == 0
                    || uncompressed_bytes > max_value_bytes
                    || compressed_bytes > max_value_bytes
                {
                    return Err(RelationalError::Admission(format!(
                        "overflow reference contains {compressed_bytes} compressed and {uncompressed_bytes} decoded bytes, outside limit {}",
                        self.limits.max_value_bytes
                    )));
                }
                Ok(RelationalValue::Overflow(RelationalOverflowRef {
                    digest,
                    scalar_type,
                    compressed_bytes,
                    uncompressed_bytes,
                }))
            }
            7 => Ok(RelationalValue::Uuid(Uuid::from_bytes(self.fixed()?))),
            9 => hawdb_core::Decimal::from_le_bytes(self.fixed()?)
                .map(RelationalValue::Decimal)
                .map_err(|error| RelationalError::Corruption(error.to_string())),
            tag @ (10 | 11) => {
                let narrow = i64::from_le_bytes(self.fixed()?);
                let excess = if narrow == hawdb_core::sql_timestamp::EXTENDED_MICROS {
                    Some(u64::from_le_bytes(self.fixed()?))
                } else {
                    None
                };
                let micros = hawdb_core::sql_timestamp::join_micros(narrow, excess)
                    .map_err(|error| RelationalError::Corruption(error.to_string()))?;
                super::decode_timestamp_value(tag, micros)
            }
            8 => {
                let bytes = self.bounded_bytes(self.limits.max_value_bytes, "VECTOR value")?;
                self.value_bytes = self.value_bytes.checked_add(bytes.len()).ok_or_else(|| {
                    RelationalError::Admission("decoded value byte count overflow".into())
                })?;
                decode_vector(bytes, self.input.checkpoint_work_context())
                    .map(RelationalValue::Vector)
            }
            tag => Err(RelationalError::Corruption(format!(
                "invalid relational value tag {tag} (corrupt, or written by a newer HawDB)"
            ))),
        }
    }

    fn row_count(&mut self) -> Result<usize, RelationalError> {
        let count = self.count(self.limits.max_rows.saturating_sub(self.rows), "rows")?;
        self.rows += count;
        Ok(count)
    }

    fn row(&mut self) -> Result<RelationalRow, RelationalError> {
        let count = self.count(
            self.limits.max_values.saturating_sub(self.values),
            "row values",
        )?;
        let values = self.repeated(count, Self::value)?;
        if let Some(work) = self.input.checkpoint_work_context().cloned() {
            if let Some(owned) = self.input.checkpoint_allocation_context() {
                owned
                    .reserve(
                        std::mem::size_of::<Vec<RelationalValue>>()
                            + 2 * std::mem::size_of::<usize>(),
                    )
                    .map_err(RelationalError::from_admission)?;
            }
            let unit = work.start_unit().map_err(checkpoint::work_error)?;
            let row = RelationalRow::from_checkpoint_values(values);
            unit.finish();
            work.checkpoint().map_err(checkpoint::work_error)?;
            Ok(row)
        } else {
            Ok(RelationalRow::new(values))
        }
    }

    fn key(&mut self) -> Result<RelationalKey, RelationalError> {
        let value_count = self.count(
            self.limits.max_values.saturating_sub(self.values),
            "key values",
        )?;
        let values = self.repeated(value_count, Self::value)?;
        Ok(RelationalKey(values))
    }

    fn table_schema(&mut self) -> Result<RelationalTableSchema, RelationalError> {
        self.table_schema_for_layout(self.layout)
    }

    fn table_schema_for_layout(
        &mut self,
        layout: IndexSchemaLayout,
    ) -> Result<RelationalTableSchema, RelationalError> {
        let name = self.string()?;
        let column_count = self.count(self.limits.max_values, "table columns")?;
        let columns = if self.input.checkpoint_work_context().is_some() {
            self.repeated(column_count, |decoder| {
                let name = decoder.string()?;
                let scalar_type = decoder.scalar_type()?;
                let nullable = decoder.boolean("column nullable")?;
                let default = decoder.column_default()?;
                Ok(RelationalColumnSchema {
                    name,
                    scalar_type,
                    nullable,
                    default,
                })
            })?
        } else {
            let mut columns = Vec::with_capacity(column_count);
            for _ in 0..column_count {
                let name = self.string()?;
                let scalar_type = self.scalar_type()?;
                let nullable = self.boolean("column nullable")?;
                let default = self.column_default()?;
                columns.push(RelationalColumnSchema {
                    name,
                    scalar_type,
                    nullable,
                    default,
                });
            }
            columns
        };
        let primary_key = self.string_list()?;
        let unique_count = self.count(self.limits.max_values, "unique constraints")?;
        let unique_constraints = self.repeated(unique_count, Self::string_list)?;
        let foreign_key_count = self.count(self.limits.max_values, "foreign keys")?;
        let foreign_keys = self.repeated(foreign_key_count, Self::foreign_key)?;
        let index_count = self.count(self.limits.max_values, "indexes")?;
        let indexes = self.repeated(index_count, |decoder| decoder.index(layout))?;
        let derived_relation = self.u8()?;
        let materialized_view = if derived_relation == 2 {
            let source = self.string()?;
            let column = self.string()?;
            let tag = self.u8()?;
            let analyzer = super::materialized_view::SearchIndexAnalyzer::from_tag(tag)
                .ok_or_else(|| {
                    RelationalError::UnsupportedFormat(
                        hawdb_core::StorageFormatError::UnsupportedFeature {
                            format: hawdb_core::RELATIONAL_SCHEMA_FORMAT,
                            feature: "search index analyzer",
                            tag: u64::from(tag),
                        },
                    )
                })?;
            let layout = self.u8()?;
            let (filter_columns, backfill_pending) = match layout {
                super::materialized_view::SEARCH_INDEX_LAYOUT_TAG => (Vec::new(), false),
                super::materialized_view::SEARCH_INDEX_FILTERED_LAYOUT_TAG => {
                    let columns = self.string_list()?;
                    if columns.is_empty() {
                        return Err(RelationalError::Corruption(
                            "filtered search index definition must declare at least one filter column"
                                .into(),
                        ));
                    }
                    (columns, false)
                }
                super::materialized_view::SEARCH_INDEX_PENDING_BACKFILL_LAYOUT_TAG => {
                    (Vec::new(), true)
                }
                super::materialized_view::SEARCH_INDEX_FILTERED_PENDING_BACKFILL_LAYOUT_TAG => {
                    let columns = self.string_list()?;
                    if columns.is_empty() {
                        return Err(RelationalError::Corruption(
                            "filtered search index definition must declare at least one filter column"
                                .into(),
                        ));
                    }
                    (columns, true)
                }
                _ => {
                    return Err(RelationalError::UnsupportedFormat(
                        hawdb_core::StorageFormatError::UnsupportedFeature {
                            format: hawdb_core::RELATIONAL_SCHEMA_FORMAT,
                            feature: "search index layout",
                            tag: u64::from(layout),
                        },
                    ));
                }
            };
            if let Some(context) = self.input.checkpoint_allocation_context() {
                context
                    .reserve(std::mem::size_of::<MaterializedViewDefinition>())
                    .map_err(RelationalError::from_admission)?;
            }
            Some(Box::new(MaterializedViewDefinition {
                source,
                group_by: Vec::new(),
                columns: Vec::new(),
                filter: None,
                search: Some(super::materialized_view::SearchIndexSpec {
                    column,
                    analyzer,
                    filter_columns,
                    backfill_pending,
                }),
            }))
        } else if derived_relation > 1 {
            return Err(RelationalError::UnsupportedFormat(
                hawdb_core::StorageFormatError::UnsupportedFeature {
                    format: hawdb_core::RELATIONAL_SCHEMA_FORMAT,
                    feature: "derived relation",
                    tag: u64::from(derived_relation),
                },
            ));
        } else if derived_relation == 1 {
            let source = self.string()?;
            let group_by = self.string_list()?;
            let count = self.count(self.limits.max_values, "materialized view columns")?;
            let columns = self.repeated(count, |decoder| {
                let name = decoder.string()?;
                let expression = match decoder.u8()? {
                    0 => MaterializedViewExpression::Column(decoder.string()?),
                    1 => MaterializedViewExpression::Count(None),
                    2 => MaterializedViewExpression::Count(Some(decoder.string()?)),
                    3 => MaterializedViewExpression::Sum(decoder.string()?),
                    4 => MaterializedViewExpression::Min(decoder.string()?),
                    5 => MaterializedViewExpression::Max(decoder.string()?),
                    tag => {
                        return Err(RelationalError::UnsupportedFormat(
                            hawdb_core::StorageFormatError::UnsupportedFeature {
                                format: hawdb_core::RELATIONAL_SCHEMA_FORMAT,
                                feature: "materialized view expression",
                                tag: u64::from(tag),
                            },
                        ))
                    }
                };
                Ok(MaterializedViewColumn { name, expression })
            })?;
            let filter = if self.boolean("materialized view filter")? {
                Some(self.predicate()?)
            } else {
                None
            };
            if let Some(context) = self.input.checkpoint_allocation_context() {
                context
                    .reserve(std::mem::size_of::<MaterializedViewDefinition>())
                    .map_err(RelationalError::from_admission)?;
            }
            Some(Box::new(MaterializedViewDefinition {
                source,
                group_by,
                columns,
                filter,
                search: None,
            }))
        } else {
            None
        };
        Ok(RelationalTableSchema {
            materialized_view,
            name,
            columns,
            primary_key,
            unique_constraints,
            foreign_keys,
            indexes,
        })
    }

    fn boolean(&mut self, context: &str) -> Result<bool, RelationalError> {
        match self.u8()? {
            0 => Ok(false),
            1 => Ok(true),
            tag => Err(RelationalError::Corruption(format!(
                "invalid {context} tag {tag}"
            ))),
        }
    }

    fn column_default(&mut self) -> Result<Option<RelationalColumnDefault>, RelationalError> {
        match self.u8()? {
            0 => Ok(None),
            1 => Ok(Some(RelationalColumnDefault::Literal(self.value()?))),
            2 => Ok(Some(RelationalColumnDefault::UuidV7)),
            3 => super::decode_clock_default(self.u8()?, self.u8()?).map(Some),
            4 => {
                let mut bytes = [0u8; 26];
                for byte in &mut bytes {
                    *byte = self.u8()?;
                }
                super::decode_identity_default(bytes).map(Some)
            }
            tag => Err(RelationalError::Corruption(format!(
                "invalid column default tag {tag} (corrupt, or written by a newer HawDB)"
            ))),
        }
    }

    fn column_default_logical(
        &mut self,
    ) -> Result<Option<RelationalColumnDefault>, RelationalError> {
        match self.u8()? {
            0 => Ok(None),
            1 => Ok(Some(RelationalColumnDefault::Literal(
                self.logical_value()?,
            ))),
            2 => Ok(Some(RelationalColumnDefault::UuidV7)),
            3 => super::decode_clock_default(self.u8()?, self.u8()?).map(Some),
            4 => {
                let mut bytes = [0u8; 26];
                for byte in &mut bytes {
                    *byte = self.u8()?;
                }
                super::decode_identity_default(bytes).map(Some)
            }
            tag => Err(RelationalError::Corruption(format!(
                "invalid column default tag {tag} (corrupt, or written by a newer HawDB)"
            ))),
        }
    }

    fn foreign_key(&mut self) -> Result<RelationalForeignKeySchema, RelationalError> {
        Ok(RelationalForeignKeySchema {
            columns: self.string_list()?,
            referenced_table: self.string()?,
            referenced_columns: self.string_list()?,
            on_delete: self.referential_action()?,
            on_update: self.referential_action()?,
        })
    }

    fn referential_action(&mut self) -> Result<RelationalReferentialAction, RelationalError> {
        match self.u8()? {
            0 => Ok(RelationalReferentialAction::NoAction),
            1 => Ok(RelationalReferentialAction::Restrict),
            2 => Ok(RelationalReferentialAction::Cascade),
            tag => Err(RelationalError::Corruption(format!(
                "invalid referential action tag {tag}"
            ))),
        }
    }

    fn index(
        &mut self,
        layout: IndexSchemaLayout,
    ) -> Result<RelationalIndexSchema, RelationalError> {
        Ok(RelationalIndexSchema {
            name: self.string()?,
            columns: self.string_list()?,
            included_columns: if layout.has_includes() {
                self.string_list()?
            } else {
                Vec::new()
            },
            unique: self.boolean("index unique")?,
            predicate: if layout.has_predicates() && self.boolean("partial index predicate")? {
                Some(self.predicate()?)
            } else {
                None
            },
        })
    }

    fn write(&mut self) -> Result<RelationalWrite, RelationalError> {
        match self.u8()? {
            9 => Ok(RelationalWrite::DropMaterializedView {
                table: self.string()?,
            }),
            12 => Ok(RelationalWrite::DropTable {
                table: self.string()?,
            }),
            13 => Ok(RelationalWrite::DropIndex {
                table: self.string()?,
                index: self.string()?,
            }),
            14 => Ok(RelationalWrite::RenameTable {
                table: self.string()?,
                new_name: self.string()?,
            }),
            15 => Ok(RelationalWrite::RenameColumn {
                table: self.string()?,
                old_name: self.string()?,
                new_name: self.string()?,
            }),
            16 => Ok(RelationalWrite::DropColumn {
                table: self.string()?,
                column: self.string()?,
            }),
            17 => {
                let table = self.string()?;
                let column = self.string()?;
                let next_value = match self.u8()? {
                    0 => None,
                    1 => Some(self.u64()? as i64),
                    tag => {
                        return Err(RelationalError::Corruption(format!(
                            "invalid AdvanceIdentity state tag {tag}"
                        )));
                    }
                };
                Ok(RelationalWrite::AdvanceIdentity {
                    table,
                    column,
                    next_value,
                })
            }
            10 => Ok(RelationalWrite::CreateSearchIndexDeferred(
                self.table_schema()?,
            )),
            11 => {
                let table = self.string()?;
                let max_rows = usize::try_from(self.u64()?).map_err(|_| {
                    RelationalError::Corruption("invalid search index backfill max_rows".into())
                })?;
                let max_work_units = usize::try_from(self.u64()?).map_err(|_| {
                    RelationalError::Corruption(
                        "invalid search index backfill max_work_units".into(),
                    )
                })?;
                if max_rows == 0 || max_work_units == 0 {
                    return Err(RelationalError::Corruption(
                        "search index backfill limits must be positive".into(),
                    ));
                }
                Ok(RelationalWrite::BackfillSearchIndexChunk {
                    table,
                    max_rows,
                    max_work_units,
                })
            }
            1 => Ok(RelationalWrite::CreateTable(self.table_schema()?)),
            2 => Ok(RelationalWrite::CreateIndex {
                table: self.string()?,
                index: self.index(self.layout)?,
            }),
            3 => {
                let table = self.string()?;
                let mode = match self.u8()? {
                    0 => RelationalInsertMode::Error,
                    1 => RelationalInsertMode::Replace,
                    tag => {
                        return Err(RelationalError::Corruption(format!(
                            "invalid relational insert mode {tag}"
                        )))
                    }
                };
                let row_count = self.row_count()?;
                let rows = self.repeated(row_count, Self::row)?;
                Ok(RelationalWrite::Insert { table, rows, mode })
            }
            4 => {
                let table = self.string()?;
                let key_count = self.row_count()?;
                let mut keys = self.vector_capacity(key_count)?;
                for _ in 0..key_count {
                    let value_count = self.count(
                        self.limits.max_values.saturating_sub(self.values),
                        "key values",
                    )?;
                    let values = self.repeated(value_count, Self::value)?;
                    keys.push(RelationalKey(values));
                }
                Ok(RelationalWrite::DeleteByPrimaryKey { table, keys })
            }
            5 => {
                let table = self.string()?;
                let conflict_columns = self.string_list()?;
                let action = match self.u8()? {
                    0 => RelationalConflictAction::DoNothing,
                    1 => {
                        let count = self.count(self.limits.max_values, "upsert assignments")?;
                        let mut assignments = self.vector_capacity(count)?;
                        for _ in 0..count {
                            let column = self.string()?;
                            let value = match self.u8()? {
                                0 => RelationalUpsertValue::ExcludedColumn(self.string()?),
                                1 => RelationalUpsertValue::Value(self.logical_value()?),
                                tag => {
                                    return Err(RelationalError::Corruption(format!(
                                        "invalid upsert assignment tag {tag}"
                                    )))
                                }
                            };
                            assignments.push(RelationalUpsertAssignment { column, value });
                        }
                        RelationalConflictAction::Update(assignments)
                    }
                    tag => {
                        return Err(RelationalError::Corruption(format!(
                            "invalid upsert action tag {tag}"
                        )))
                    }
                };
                let row_count = self.row_count()?;
                let rows = self.repeated(row_count, Self::row)?;
                Ok(RelationalWrite::Upsert {
                    table,
                    rows,
                    conflict_columns,
                    action,
                })
            }
            6 => Ok(RelationalWrite::DeleteWhere {
                table: self.string()?,
                predicate: self.predicate()?,
            }),
            7 => {
                let table = self.string()?;
                let count = self.count(self.limits.max_values, "update assignments")?;
                let mut assignments = self.vector_capacity(count)?;
                for _ in 0..count {
                    let column = self.string()?;
                    let value = match self.u8()? {
                        3 => RelationalUpdateValue::Numeric(self.numeric_expression()?),
                        0 => RelationalUpdateValue::Column(self.string()?),
                        1 => RelationalUpdateValue::Value(self.logical_value()?),
                        2 => RelationalUpdateValue::BigIntArithmetic {
                            left: self.bigint_arithmetic_operand()?,
                            operator: match self.u8()? {
                                0 => RelationalBigIntArithmeticOperator::Add,
                                1 => RelationalBigIntArithmeticOperator::Subtract,
                                tag => {
                                    return Err(RelationalError::Corruption(format!(
                                        "invalid BIGINT arithmetic operator tag {tag}"
                                    )))
                                }
                            },
                            right: self.bigint_arithmetic_operand()?,
                        },
                        tag => {
                            return Err(RelationalError::Corruption(format!(
                                "invalid update assignment tag {tag}"
                            )))
                        }
                    };
                    assignments.push(RelationalUpdateAssignment { column, value });
                }
                Ok(RelationalWrite::UpdateWhere {
                    table,
                    assignments,
                    predicate: self.predicate()?,
                })
            }
            8 => {
                let table = self.string()?;
                let name = self.string()?;
                let scalar_type = self.scalar_type()?;
                let nullable = self.boolean("column nullable")?;
                let default = self.column_default_logical()?;
                Ok(RelationalWrite::AddColumn {
                    table,
                    column: RelationalColumnSchema {
                        name,
                        scalar_type,
                        nullable,
                        default,
                    },
                })
            }
            tag => Err(RelationalError::Corruption(format!(
                "invalid relational WAL write tag {tag}"
            ))),
        }
    }

    fn bigint_arithmetic_operand(&mut self) -> Result<RelationalBigIntOperand, RelationalError> {
        match self.u8()? {
            0 => Ok(RelationalBigIntOperand::Column(self.string()?)),
            1 => Ok(RelationalBigIntOperand::Value(self.logical_value()?)),
            tag => Err(RelationalError::Corruption(format!(
                "invalid BIGINT arithmetic operand tag {tag}"
            ))),
        }
    }

    fn logical_value(&mut self) -> Result<RelationalValue, RelationalError> {
        let value = self.value()?;
        if matches!(value, RelationalValue::Overflow(_)) {
            return Err(RelationalError::Corruption(
                "WAL contains a physical overflow reference".to_string(),
            ));
        }
        Ok(value)
    }

    fn boxed_predicate(&mut self) -> Result<Box<RelationalPredicate>, RelationalError> {
        let predicate = self.predicate()?;
        if let Some(context) = self.input.checkpoint_allocation_context() {
            context
                .reserve(std::mem::size_of::<RelationalPredicate>())
                .map_err(RelationalError::from_admission)?;
        }
        Ok(Box::new(predicate))
    }

    fn comparison_op(&mut self) -> Result<RelationalComparisonOp, RelationalError> {
        match self.u8()? {
            0 => Ok(RelationalComparisonOp::Eq),
            1 => Ok(RelationalComparisonOp::NotEq),
            2 => Ok(RelationalComparisonOp::Lt),
            3 => Ok(RelationalComparisonOp::Lte),
            4 => Ok(RelationalComparisonOp::Gt),
            5 => Ok(RelationalComparisonOp::Gte),
            tag => Err(RelationalError::Corruption(format!(
                "invalid comparison operator tag {tag}"
            ))),
        }
    }

    fn predicate(&mut self) -> Result<RelationalPredicate, RelationalError> {
        match self.u8()? {
            5 => Ok(RelationalPredicate::NumericCompare {
                left: self.numeric_expression()?,
                op: self.comparison_op()?,
                right: self.numeric_expression()?,
            }),
            6 => Ok(RelationalPredicate::NumericIsNull {
                expression: self.numeric_expression()?,
                negated: self.boolean("numeric predicate negation")?,
            }),
            7 => {
                let op = self.comparison_op()?;
                let count = self.count(self.limits.max_values, "row comparison fields")?;
                let ordered = !matches!(
                    op,
                    RelationalComparisonOp::Eq | RelationalComparisonOp::NotEq
                );
                let fields = self.repeated(count, |decoder| {
                    Ok(RelationalRowComparisonField {
                        equality: decoder.predicate()?,
                        ordering: ordered.then(|| decoder.predicate()).transpose()?,
                    })
                })?;
                Ok(RelationalPredicate::RowCompare { fields, op })
            }
            0 => Ok(RelationalPredicate::And(
                self.boxed_predicate()?,
                self.boxed_predicate()?,
            )),
            1 => Ok(RelationalPredicate::Or(
                self.boxed_predicate()?,
                self.boxed_predicate()?,
            )),
            2 => Ok(RelationalPredicate::Not(self.boxed_predicate()?)),
            3 => {
                let column = self.string()?;
                let op = self.comparison_op()?;
                Ok(RelationalPredicate::Compare {
                    column,
                    op,
                    value: self.logical_value()?,
                })
            }
            4 => Ok(RelationalPredicate::IsNull {
                column: self.string()?,
                negated: self.boolean("predicate negation")?,
            }),
            tag => Err(RelationalError::Corruption(format!(
                "invalid relational predicate tag {tag}"
            ))),
        }
    }
}

fn decode_vector(
    bytes: Vec<u8>,
    work: Option<&crate::background::CheckpointWorkContext>,
) -> Result<hawdb_core::Vector, RelationalError> {
    let corrupt = |error: hawdb_core::HawDBError| RelationalError::Corruption(error.to_string());
    let Some(work) = work else {
        return hawdb_core::Vector::from_encoded(bytes).map_err(corrupt);
    };
    hawdb_core::Vector::from_encoded_with_work(
        bytes,
        || work.start_unit().map_err(checkpoint::work_error),
        |unit| {
            unit.finish();
            work.checkpoint().map_err(checkpoint::work_error)
        },
        corrupt,
    )
}
