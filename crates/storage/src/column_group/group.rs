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

//! Node group artifact: id-ordered rows stored column-wise (§3.1, §3.5.2).
//!
//! File layout:
//!
//! ```text
//! SKNCOLG01 | id chunk | column chunks ... | directory
//!           | u64 directory length | u32 crc32c(directory) | SKNCOLG01
//! ```
//!
//! The directory is a fixed-layout offset table in the FlatBuffers style:
//! scalars at fixed offsets, the column-entry array addressed by an
//! (offset, stride, count) triple, and per-entry zone maps as fixed-size
//! records — a reader opens the checksummed footer and addresses any chunk
//! directly without materializing a parsed object graph. Columns are keyed
//! by interned `PropertyId` (§3.5.3(c)); key strings never appear in the
//! artifact.

use super::deletion::DeletionVector;
use super::encoding::{
    bits_for, decode_byte_chunk_with, decode_chunk, encode_byte_chunk_auto_with_encoder,
    encode_chunk_auto_with_encoder, pack_values, unpack_values, validate_compression_level,
    validate_writable_decoded_bytes, value_decoded_footprint_bytes, ChunkEncoding, Cursor,
    MAX_CHUNK_DECODED_BYTES,
};
use super::zone::{ChunkZoneMap, ZONE_MAP_RECORD_BYTES};
#[cfg(test)]
use super::DeletionVectorBinding;
use super::{corrupt, unsupported, ColumnGroupError, COLUMN_GROUP_MAGIC};
use crate::cache::ManifestGeneration;
use crate::durability::durable_replace_file;
use crate::file_io::{self as fs, File};
use crate::io::read_exact_at;
use crate::scan::RangeBound;
use hawdb_core::{PropertyId, Value};
use hawdb_integrity::crc32c;
use std::io::Write;
use std::ops::Range;
use std::path::{Path, PathBuf};

/// Default fixed row capacity of one node group (§2: node group).
pub const DEFAULT_GROUP_ROW_CAPACITY: u32 = 65_536;
/// Encoding id of the delta-encoded, bit-packed id column.
pub const ID_CHUNK_ENCODING: u8 = 8;

const DIRECTORY_VERSION: u32 = 1;
const DIRECTORY_HEADER_BYTES: usize = 88;
const COLUMN_ENTRY_STRIDE: usize = 32 + ZONE_MAP_RECORD_BYTES;
const FOOTER_BYTES: usize = 8 + 4 + COLUMN_GROUP_MAGIC.len();
const HEADER_BYTES: u64 = COLUMN_GROUP_MAGIC.len() as u64;
const MAX_GROUP_DIRECTORY_BYTES: u64 = 16 * 1024 * 1024;

/// Configuration of the group writer.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ColumnGroupConfig {
    /// Maximum rows in one group.
    pub row_capacity: u32,
    /// Whether chunk bodies may be zstd-compressed.
    pub compress: bool,
    /// Zstd compression level used when `compress` is `true`.
    ///
    /// Defaults to [`crate::compression::DEFAULT_COMPRESSION_LEVEL`] (`3`).
    /// Higher qualified levels such as
    /// [`crate::compression::ARCHIVE_COMPRESSION_LEVEL`] (`12`) trade extra
    /// write CPU and encoder workspace for smaller immutable `.colgrp`
    /// artifacts while emitting standard Zstd frames (`flags = 1`) readable by
    /// every existing reader.
    pub compression_level: i32,
}

impl Default for ColumnGroupConfig {
    fn default() -> Self {
        Self {
            row_capacity: DEFAULT_GROUP_ROW_CAPACITY,
            compress: true,
            compression_level: crate::compression::DEFAULT_COMPRESSION_LEVEL,
        }
    }
}

impl ColumnGroupConfig {
    /// Returns a configuration using
    /// [`crate::compression::ARCHIVE_COMPRESSION_LEVEL`] (`12`) for cold or
    /// immutable column groups.
    pub const fn archive() -> Self {
        Self {
            row_capacity: DEFAULT_GROUP_ROW_CAPACITY,
            compress: true,
            compression_level: crate::compression::ARCHIVE_COMPRESSION_LEVEL,
        }
    }

    /// Overrides the Zstd compression level used when `compress` is `true`.
    pub const fn with_compression_level(mut self, compression_level: i32) -> Self {
        self.compression_level = compression_level;
        self
    }
}

/// Extent and integrity facts of the id column chunk.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct IdChunkDescriptor {
    pub offset: u64,
    pub length: u64,
    pub crc32c: u32,
}

/// Directory entry of one column chunk, addressable independently of its
/// siblings (§3.1.2).
#[derive(Debug, Clone, PartialEq)]
pub struct ColumnChunkDescriptor {
    pub property_id: PropertyId,
    pub encoding: ChunkEncoding,
    pub compressed: bool,
    pub offset: u64,
    pub length: u64,
    pub crc32c: u32,
    pub zone_map: ChunkZoneMap,
}

/// The decoded group directory: every fact needed to plan and execute reads
/// without touching chunk bytes (§3.5.3(b)).
#[derive(Debug, Clone, PartialEq)]
pub struct ColumnGroupDirectory {
    pub group_id: u64,
    pub generation: ManifestGeneration,
    pub row_capacity: u32,
    pub row_count: u32,
    pub min_id: u64,
    pub max_id: u64,
    pub id_chunk: IdChunkDescriptor,
    /// Sorted by ascending property id.
    pub columns: Vec<ColumnChunkDescriptor>,
}

impl ColumnGroupDirectory {
    /// The directory entry for a property, if the group stores it.
    pub fn column(&self, property_id: PropertyId) -> Option<&ColumnChunkDescriptor> {
        self.columns
            .binary_search_by_key(&property_id.0, |column| column.property_id.0)
            .ok()
            .map(|index| &self.columns[index])
    }

    fn encode(&self) -> Result<Vec<u8>, ColumnGroupError> {
        let mut bytes =
            Vec::with_capacity(DIRECTORY_HEADER_BYTES + self.columns.len() * COLUMN_ENTRY_STRIDE);
        bytes.extend(DIRECTORY_VERSION.to_le_bytes());
        bytes.extend(self.row_capacity.to_le_bytes());
        bytes.extend(self.group_id.to_le_bytes());
        bytes.extend(self.generation.0.to_le_bytes());
        bytes.extend(self.row_count.to_le_bytes());
        let column_count = u32::try_from(self.columns.len())
            .map_err(|_| unsupported("group column count exceeds u32".to_string()))?;
        bytes.extend(column_count.to_le_bytes());
        bytes.extend(self.min_id.to_le_bytes());
        bytes.extend(self.max_id.to_le_bytes());
        bytes.extend(self.id_chunk.offset.to_le_bytes());
        bytes.extend(self.id_chunk.length.to_le_bytes());
        bytes.extend(self.id_chunk.crc32c.to_le_bytes());
        bytes.push(ID_CHUNK_ENCODING);
        bytes.push(0);
        bytes.extend(0u16.to_le_bytes());
        bytes.extend((DIRECTORY_HEADER_BYTES as u64).to_le_bytes());
        bytes.extend((COLUMN_ENTRY_STRIDE as u32).to_le_bytes());
        bytes.extend(0u32.to_le_bytes());
        debug_assert_eq!(bytes.len(), DIRECTORY_HEADER_BYTES);
        for column in &self.columns {
            bytes.extend(column.property_id.0.to_le_bytes());
            bytes.push(column.encoding.id());
            bytes.push(u8::from(column.compressed));
            bytes.extend(0u16.to_le_bytes());
            bytes.extend(column.offset.to_le_bytes());
            bytes.extend(column.length.to_le_bytes());
            bytes.extend(column.crc32c.to_le_bytes());
            bytes.extend(0u32.to_le_bytes());
            bytes.extend(column.zone_map.encode()?);
        }
        Ok(bytes)
    }

    fn decode(bytes: &[u8], data_end: u64) -> Result<Self, ColumnGroupError> {
        let mut cursor = Cursor::new(bytes);
        let version = cursor.read_u32("group directory version")?;
        if version != DIRECTORY_VERSION {
            return Err(corrupt(format!(
                "unsupported group directory version {version}"
            )));
        }
        let row_capacity = cursor.read_u32("group row capacity")?;
        let group_id = cursor.read_u64("group id")?;
        let generation = ManifestGeneration(cursor.read_u64("group generation")?);
        let row_count = cursor.read_u32("group row count")?;
        let column_count = cursor.read_u32("group column count")?;
        let min_id = cursor.read_u64("group min record id")?;
        let max_id = cursor.read_u64("group max record id")?;
        if row_capacity == 0 || row_count > row_capacity {
            return Err(corrupt(format!(
                "group row count {row_count} exceeds its capacity {row_capacity}"
            )));
        }
        if row_count > 0 && min_id > max_id {
            return Err(corrupt("group record id bounds are inverted".to_string()));
        }
        let id_chunk = IdChunkDescriptor {
            offset: cursor.read_u64("id chunk offset")?,
            length: cursor.read_u64("id chunk length")?,
            crc32c: cursor.read_u32("id chunk checksum")?,
        };
        validate_extent(id_chunk.offset, id_chunk.length, data_end, "id chunk")?;
        let id_encoding = cursor.read_u8("id chunk encoding")?;
        if id_encoding != ID_CHUNK_ENCODING {
            return Err(corrupt(format!("unknown id chunk encoding {id_encoding}")));
        }
        let id_flags = cursor.read_u8("id chunk flags")?;
        if id_flags != 0 {
            return Err(corrupt("id chunk flags are invalid".to_string()));
        }
        cursor.read_bytes(2, "id chunk reserved bytes")?;
        let entries_offset = cursor.read_u64("column entry array offset")?;
        let entry_stride = cursor.read_u32("column entry stride")?;
        cursor.read_bytes(4, "directory reserved bytes")?;
        if entries_offset != DIRECTORY_HEADER_BYTES as u64
            || entry_stride != COLUMN_ENTRY_STRIDE as u32
        {
            return Err(corrupt(
                "group directory column array layout is invalid".to_string(),
            ));
        }
        let expected_len = DIRECTORY_HEADER_BYTES
            .checked_add(
                (column_count as usize)
                    .checked_mul(COLUMN_ENTRY_STRIDE)
                    .ok_or_else(|| corrupt("group column count overflows".to_string()))?,
            )
            .ok_or_else(|| corrupt("group column count overflows".to_string()))?;
        if bytes.len() != expected_len {
            return Err(corrupt(format!(
                "group directory holds {} bytes but {column_count} columns need {expected_len}",
                bytes.len()
            )));
        }
        let mut columns = Vec::with_capacity(column_count as usize);
        let mut previous_property: Option<u32> = None;
        for _ in 0..column_count {
            let property_id = cursor.read_u32("column property id")?;
            if previous_property.is_some_and(|previous| previous >= property_id) {
                return Err(corrupt(
                    "group directory columns are not sorted by property id".to_string(),
                ));
            }
            previous_property = Some(property_id);
            let encoding = ChunkEncoding::from_id(cursor.read_u8("column encoding id")?)?;
            let flags = cursor.read_u8("column flags")?;
            if flags > 1 {
                return Err(corrupt(format!("column flags {flags} are invalid")));
            }
            cursor.read_bytes(2, "column reserved bytes")?;
            let offset = cursor.read_u64("column chunk offset")?;
            let length = cursor.read_u64("column chunk length")?;
            let checksum = cursor.read_u32("column chunk checksum")?;
            cursor.read_bytes(4, "column reserved bytes")?;
            validate_extent(offset, length, data_end, "column chunk")?;
            let zone_map = ChunkZoneMap::decode(&mut cursor)?;
            if zone_map.row_count() != u64::from(row_count) {
                return Err(corrupt(format!(
                    "column zone map covers {} rows in a {row_count} row group",
                    zone_map.row_count()
                )));
            }
            columns.push(ColumnChunkDescriptor {
                property_id: PropertyId(property_id),
                encoding,
                compressed: flags == 1,
                offset,
                length,
                crc32c: checksum,
                zone_map,
            });
        }
        cursor.expect_exhausted("group directory")?;
        Ok(Self {
            group_id,
            generation,
            row_capacity,
            row_count,
            min_id,
            max_id,
            id_chunk,
            columns,
        })
    }
}

fn validate_extent(
    offset: u64,
    length: u64,
    data_end: u64,
    what: &str,
) -> Result<(), ColumnGroupError> {
    let end = offset
        .checked_add(length)
        .ok_or_else(|| corrupt(format!("{what} extent overflows")))?;
    if offset < HEADER_BYTES || end > data_end {
        return Err(corrupt(format!(
            "{what} extent [{offset}, {end}) is outside the data region \
             [{HEADER_BYTES}, {data_end})"
        )));
    }
    Ok(())
}

// --- id column codec --------------------------------------------------------

fn encode_ids(ids: &[u64]) -> Vec<u8> {
    let mut bytes = Vec::new();
    bytes.extend((ids.len() as u32).to_le_bytes());
    let Some(first) = ids.first() else {
        return bytes;
    };
    let deltas = ids
        .windows(2)
        .map(|window| window[1] - window[0])
        .collect::<Vec<_>>();
    let width = bits_for(deltas.iter().copied().max().unwrap_or(0));
    bytes.extend(first.to_le_bytes());
    bytes.push(width);
    bytes.extend(pack_values(&deltas, width));
    bytes
}

fn decode_ids(bytes: &[u8], expected_rows: u32) -> Result<Vec<u64>, ColumnGroupError> {
    let mut cursor = Cursor::new(bytes);
    let count = cursor.read_u32("id chunk row count")?;
    if count != expected_rows {
        return Err(corrupt(format!(
            "id chunk holds {count} rows but the directory declares {expected_rows}"
        )));
    }
    if count == 0 {
        cursor.expect_exhausted("id chunk")?;
        return Ok(Vec::new());
    }
    let first = cursor.read_u64("first record id")?;
    let width = cursor.read_u8("id delta width")?;
    let deltas = unpack_values(&mut cursor, width, count as usize - 1, "id deltas")?;
    let mut ids = Vec::with_capacity(count as usize);
    ids.push(first);
    let mut current = first;
    for delta in deltas {
        if delta == 0 {
            return Err(corrupt(
                "record ids are not strictly increasing".to_string(),
            ));
        }
        current = current
            .checked_add(delta)
            .ok_or_else(|| corrupt("record id delta overflows the u64 id space".to_string()))?;
        ids.push(current);
    }
    cursor.expect_exhausted("id chunk")?;
    Ok(ids)
}

// --- writer -----------------------------------------------------------------

/// Writes node groups with the temp-file, fsync, rename publish protocol.
#[derive(Debug, Clone, Copy, Default)]
pub struct ColumnGroupWriter {
    config: ColumnGroupConfig,
}

impl ColumnGroupWriter {
    pub fn new(config: ColumnGroupConfig) -> Self {
        Self { config }
    }

    /// Writes one group: `ids` are the strictly increasing record ids and
    /// each column supplies one `Value` per row (`Value::Null` = absent).
    pub fn write(
        &self,
        path: &Path,
        group_id: u64,
        generation: ManifestGeneration,
        ids: &[u64],
        columns: &[(PropertyId, Vec<Value>)],
    ) -> Result<ColumnGroupDirectory, ColumnGroupError> {
        self.write_with_byte_columns(path, group_id, generation, ids, columns, &[])
    }

    /// Writes one group carrying both `Value` columns and byte-table blob
    /// columns (`None` = absent). Blob columns share the directory, footer,
    /// and validity machinery; their zone maps record only presence counts
    /// and the nested-content marker, so no value predicate ever opens them.
    pub fn write_with_byte_columns(
        &self,
        path: &Path,
        group_id: u64,
        generation: ManifestGeneration,
        ids: &[u64],
        columns: &[(PropertyId, Vec<Value>)],
        byte_columns: &[(PropertyId, Vec<Option<Vec<u8>>>)],
    ) -> Result<ColumnGroupDirectory, ColumnGroupError> {
        let value_slices: Vec<(PropertyId, &[Value])> = columns
            .iter()
            .map(|(property_id, values)| (*property_id, values.as_slice()))
            .collect();
        let byte_slices: Vec<(PropertyId, &[Option<Vec<u8>>])> = byte_columns
            .iter()
            .map(|(property_id, rows)| (*property_id, rows.as_slice()))
            .collect();
        self.write_slices(path, group_id, generation, ids, &value_slices, &byte_slices)
    }

    fn write_slices(
        &self,
        path: &Path,
        group_id: u64,
        generation: ManifestGeneration,
        ids: &[u64],
        columns: &[(PropertyId, &[Value])],
        byte_columns: &[(PropertyId, &[Option<Vec<u8>>])],
    ) -> Result<ColumnGroupDirectory, ColumnGroupError> {
        self.validate(ids, columns, byte_columns)?;
        let tmp_path = path.with_extension("hawdb.tmp");
        let result = self.write_inner(&tmp_path, group_id, generation, ids, columns, byte_columns);
        let directory = match result {
            Ok(directory) => directory,
            Err(error) => {
                let _ = fs::remove_file(&tmp_path);
                return Err(error);
            }
        };
        durable_replace_file(&tmp_path, path)?;
        Ok(directory)
    }

    /// Partitions `0..row_count` into contiguous row ranges such that every
    /// group stays within both `self.config.row_capacity` and
    /// [`MAX_CHUNK_DECODED_BYTES`] per value column.
    pub fn split_row_ranges(
        &self,
        row_count: usize,
        columns: &[(PropertyId, Vec<Value>)],
    ) -> Result<Vec<Range<usize>>, ColumnGroupError> {
        let max_rows = self.config.row_capacity as usize;
        if max_rows == 0 {
            return Err(unsupported(
                "column group row_capacity must be greater than zero".to_string(),
            ));
        }
        for (property_id, values) in columns {
            if values.len() != row_count {
                return Err(unsupported(format!(
                    "column {} holds {} values for {} rows",
                    property_id.0,
                    values.len(),
                    row_count
                )));
            }
        }
        let mut ranges = Vec::new();
        let mut start = 0usize;
        let mut col_bytes = vec![0u64; columns.len()];
        for row in 0..row_count {
            let mut single_row_overflow = false;
            let mut would_exceed = row - start >= max_rows;
            for (idx, (_, values)) in columns.iter().enumerate() {
                let cell_bytes = value_decoded_footprint_bytes(&values[row]);
                if cell_bytes > MAX_CHUNK_DECODED_BYTES {
                    single_row_overflow = true;
                    break;
                }
                if col_bytes[idx].saturating_add(cell_bytes) > MAX_CHUNK_DECODED_BYTES {
                    would_exceed = true;
                }
            }
            if single_row_overflow {
                return Err(unsupported(format!(
                    "single row {row} exceeds the {MAX_CHUNK_DECODED_BYTES} byte decoded chunk limit"
                )));
            }
            if would_exceed && row > start {
                ranges.push(start..row);
                start = row;
                col_bytes.fill(0);
            }
            for (idx, (_, values)) in columns.iter().enumerate() {
                col_bytes[idx] =
                    col_bytes[idx].saturating_add(value_decoded_footprint_bytes(&values[row]));
            }
        }
        ranges.push(start..row_count);
        Ok(ranges)
    }

    /// Writes one or more column-group files, splitting `ids` and `columns`
    /// whenever `self.config.row_capacity` or per-column
    /// [`MAX_CHUNK_DECODED_BYTES`] would otherwise be exceeded.
    pub fn write_split<F>(
        &self,
        mut next_group: F,
        generation: ManifestGeneration,
        ids: &[u64],
        columns: &[(PropertyId, Vec<Value>)],
    ) -> Result<Vec<ColumnGroupDirectory>, ColumnGroupError>
    where
        F: FnMut(usize) -> (u64, PathBuf),
    {
        if ids.windows(2).any(|window| window[0] >= window[1]) {
            return Err(unsupported(
                "group record ids must be strictly increasing".to_string(),
            ));
        }
        let ranges = self.split_row_ranges(ids.len(), columns)?;
        let mut directories = Vec::with_capacity(ranges.len());
        for (part_index, range) in ranges.into_iter().enumerate() {
            let (group_id, path) = next_group(part_index);
            let value_slices: Vec<(PropertyId, &[Value])> = columns
                .iter()
                .map(|(property_id, values)| (*property_id, &values[range.clone()]))
                .collect();
            let directory =
                self.write_slices(&path, group_id, generation, &ids[range], &value_slices, &[])?;
            directories.push(directory);
        }
        Ok(directories)
    }

    fn validate(
        &self,
        ids: &[u64],
        columns: &[(PropertyId, &[Value])],
        byte_columns: &[(PropertyId, &[Option<Vec<u8>>])],
    ) -> Result<(), ColumnGroupError> {
        if self.config.compress {
            validate_compression_level(self.config.compression_level)?;
        }
        if ids.len() > self.config.row_capacity as usize {
            return Err(unsupported(format!(
                "group holds {} rows, exceeding its {} row capacity",
                ids.len(),
                self.config.row_capacity
            )));
        }
        if ids.windows(2).any(|window| window[0] >= window[1]) {
            return Err(unsupported(
                "group record ids must be strictly increasing".to_string(),
            ));
        }
        let mut seen = std::collections::BTreeSet::new();
        let lengths = columns
            .iter()
            .map(|(property_id, values)| (*property_id, values.len()))
            .chain(
                byte_columns
                    .iter()
                    .map(|(property_id, rows)| (*property_id, rows.len())),
            );
        for (property_id, length) in lengths {
            if !seen.insert(property_id.0) {
                return Err(unsupported(format!(
                    "group declares property {} twice",
                    property_id.0
                )));
            }
            if length != ids.len() {
                return Err(unsupported(format!(
                    "column {} holds {} values for {} rows",
                    property_id.0,
                    length,
                    ids.len()
                )));
            }
        }
        Ok(())
    }

    fn write_inner(
        &self,
        path: &Path,
        group_id: u64,
        generation: ManifestGeneration,
        ids: &[u64],
        columns: &[(PropertyId, &[Value])],
        byte_columns: &[(PropertyId, &[Option<Vec<u8>>])],
    ) -> Result<ColumnGroupDirectory, ColumnGroupError> {
        enum ColumnPayload<'a> {
            Values(&'a [Value]),
            Bytes(&'a [Option<Vec<u8>>]),
        }

        let mut file = File::create(path)?;
        let mut offset = 0u64;
        file.write_all(COLUMN_GROUP_MAGIC)?;
        offset += HEADER_BYTES;

        let id_bytes = encode_ids(ids);
        let id_chunk = IdChunkDescriptor {
            offset,
            length: id_bytes.len() as u64,
            crc32c: crc32c(&id_bytes).get(),
        };
        file.write_all(&id_bytes)?;
        offset += id_bytes.len() as u64;

        let mut sorted = columns
            .iter()
            .map(|(property_id, values)| (*property_id, ColumnPayload::Values(values)))
            .chain(
                byte_columns
                    .iter()
                    .map(|(property_id, rows)| (*property_id, ColumnPayload::Bytes(rows))),
            )
            .collect::<Vec<_>>();
        sorted.sort_by_key(|(property_id, _)| property_id.0);
        let mut descriptors = Vec::with_capacity(sorted.len());
        let mut frame_encoder = None;
        for (property_id, payload) in sorted {
            let (chunk, zone_map) = match payload {
                ColumnPayload::Values(values) => (
                    encode_chunk_auto_with_encoder(
                        values,
                        self.config.compress,
                        self.config.compression_level,
                        Some(&mut frame_encoder),
                    )?,
                    ChunkZoneMap::build(values),
                ),
                ColumnPayload::Bytes(rows) => {
                    // Presence-only zone map: blobs are opaque, so their
                    // statistics carry the nested-content marker and no
                    // scalar bounds, keeping pruning trivially sound.
                    let presence = rows
                        .iter()
                        .map(|row| match row {
                            Some(_) => Value::List(Vec::new()),
                            None => Value::Null,
                        })
                        .collect::<Vec<_>>();
                    (
                        encode_byte_chunk_auto_with_encoder(
                            rows,
                            self.config.compress,
                            self.config.compression_level,
                            Some(&mut frame_encoder),
                        )?,
                        ChunkZoneMap::build(&presence),
                    )
                }
            };
            let descriptor = ColumnChunkDescriptor {
                property_id,
                encoding: chunk.encoding,
                compressed: chunk.compressed,
                offset,
                length: chunk.bytes.len() as u64,
                crc32c: crc32c(&chunk.bytes).get(),
                zone_map,
            };
            file.write_all(&chunk.bytes)?;
            offset += chunk.bytes.len() as u64;
            descriptors.push(descriptor);
        }

        let directory = ColumnGroupDirectory {
            group_id,
            generation,
            row_capacity: self.config.row_capacity,
            row_count: ids.len() as u32,
            min_id: ids.first().copied().unwrap_or(0),
            max_id: ids.last().copied().unwrap_or(0),
            id_chunk,
            columns: descriptors,
        };
        let directory_bytes = directory.encode()?;
        if directory_bytes.len() as u64 > MAX_GROUP_DIRECTORY_BYTES {
            return Err(unsupported(format!(
                "group directory holds {} bytes, exceeding {MAX_GROUP_DIRECTORY_BYTES}",
                directory_bytes.len()
            )));
        }
        file.write_all(&directory_bytes)?;
        file.write_all(&(directory_bytes.len() as u64).to_le_bytes())?;
        file.write_all(&crc32c(&directory_bytes).get().to_le_bytes())?;
        file.write_all(COLUMN_GROUP_MAGIC)?;
        file.sync_all()?;
        Ok(directory)
    }
}

// --- streaming single-row writer --------------------------------------------

/// A blob streamed into a byte-table chunk without materializing its bytes
/// in memory: the source declares its exact encoded length, then writes
/// itself through an incremental-CRC sink.
pub trait StreamedBlob {
    /// Exact byte length `write_blob` will produce.
    fn blob_len(&self) -> u64;
    fn write_blob(&self, out: &mut dyn Write) -> std::io::Result<()>;
}

impl StreamedBlob for &[u8] {
    fn blob_len(&self) -> u64 {
        self.len() as u64
    }

    fn write_blob(&self, out: &mut dyn Write) -> std::io::Result<()> {
        out.write_all(self)
    }
}

/// File sink that tracks the running offset and a per-chunk incremental
/// CRC32C, so streamed chunk bodies never coexist with a buffered copy.
struct StreamingChunkSink<'a> {
    file: &'a mut File,
    offset: u64,
    hasher: hawdb_integrity::Crc32cHasher,
}

impl<'a> StreamingChunkSink<'a> {
    fn new(file: &'a mut File, offset: u64) -> Self {
        Self {
            file,
            offset,
            hasher: hawdb_integrity::Crc32cHasher::new(),
        }
    }

    fn begin_chunk(&mut self) {
        self.hasher = hawdb_integrity::Crc32cHasher::new();
    }

    fn chunk_crc32c(&self) -> u32 {
        // `Crc32cHasher` accumulates with crc32c_append from zero, which is
        // exactly what the whole-buffer `crc32c` the readers verify against
        // computes.
        self.hasher.finish_u32()
    }
}

impl Write for StreamingChunkSink<'_> {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        self.file.write_all(bytes)?;
        self.hasher.update(bytes);
        self.offset += bytes.len() as u64;
        Ok(bytes.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        self.file.flush()
    }
}

/// Shared chunk-body prelude for one present row: `row_count = 1`,
/// `value_count = 1`, validity bit set.
const SINGLE_ROW_PRELUDE: [u8; 9] = [1, 0, 0, 0, 1, 0, 0, 0, 0x01];

impl ColumnGroupWriter {
    /// Streams one single-row group to disk. Value columns hold the row's
    /// non-null scalar cells (strings stream their borrowed bytes; nested
    /// values belong in blob columns); blob columns stream through
    /// [`StreamedBlob`]. Every chunk body flows through an incremental-CRC
    /// sink, so the transient memory is O(io block), never O(value) — the
    /// convergence path for rows larger than any buffering budget.
    pub fn write_single_row_streaming(
        &self,
        path: &Path,
        group_id: u64,
        generation: ManifestGeneration,
        id: u64,
        value_columns: &[(PropertyId, &Value)],
        byte_columns: &[(PropertyId, &dyn StreamedBlob)],
    ) -> Result<ColumnGroupDirectory, ColumnGroupError> {
        let mut seen = std::collections::BTreeSet::new();
        for property_id in value_columns
            .iter()
            .map(|(property_id, _)| *property_id)
            .chain(byte_columns.iter().map(|(property_id, _)| *property_id))
        {
            if !seen.insert(property_id.0) {
                return Err(unsupported(format!(
                    "group declares property {} twice",
                    property_id.0
                )));
            }
        }
        for (property_id, value) in value_columns {
            if matches!(value, Value::Null | Value::List(_) | Value::Map(_)) {
                return Err(unsupported(format!(
                    "streamed single-row value column {} must hold a scalar",
                    property_id.0
                )));
            }
        }
        let tmp_path = path.with_extension("hawdb.tmp");
        let result = self.write_single_row_inner(
            &tmp_path,
            group_id,
            generation,
            id,
            value_columns,
            byte_columns,
        );
        let directory = match result {
            Ok(directory) => directory,
            Err(error) => {
                let _ = fs::remove_file(&tmp_path);
                return Err(error);
            }
        };
        durable_replace_file(&tmp_path, path)?;
        Ok(directory)
    }

    fn write_single_row_inner(
        &self,
        path: &Path,
        group_id: u64,
        generation: ManifestGeneration,
        id: u64,
        value_columns: &[(PropertyId, &Value)],
        byte_columns: &[(PropertyId, &dyn StreamedBlob)],
    ) -> Result<ColumnGroupDirectory, ColumnGroupError> {
        enum StreamedColumn<'a> {
            Value(&'a Value),
            Blob(&'a dyn StreamedBlob),
        }

        let mut file = File::create(path)?;
        file.write_all(COLUMN_GROUP_MAGIC)?;
        let mut offset = HEADER_BYTES;

        let id_bytes = encode_ids(&[id]);
        let id_chunk = IdChunkDescriptor {
            offset,
            length: id_bytes.len() as u64,
            crc32c: crc32c(&id_bytes).get(),
        };
        file.write_all(&id_bytes)?;
        offset += id_bytes.len() as u64;

        let mut sorted = value_columns
            .iter()
            .map(|(property_id, value)| (*property_id, StreamedColumn::Value(value)))
            .chain(
                byte_columns
                    .iter()
                    .map(|(property_id, blob)| (*property_id, StreamedColumn::Blob(*blob))),
            )
            .collect::<Vec<_>>();
        sorted.sort_by_key(|(property_id, _)| property_id.0);

        let mut descriptors = Vec::with_capacity(sorted.len());
        let mut sink = StreamingChunkSink::new(&mut file, offset);
        for (property_id, column) in sorted {
            let chunk_offset = sink.offset;
            sink.begin_chunk();
            let (encoding, zone_map) = match column {
                StreamedColumn::Value(value) => {
                    let encoding = match value {
                        Value::Int(_) => ChunkEncoding::PlainInt,
                        Value::Float(_) => ChunkEncoding::PlainFloat,
                        Value::Bool(_) => ChunkEncoding::BoolBitmap,
                        Value::String(_) => ChunkEncoding::StringTable,
                        Value::Binary(_) => ChunkEncoding::ByteTable,
                        Value::Decimal(_)
                        | Value::Uuid(_)
                        | Value::Vector(_)
                        | Value::Date(_)
                        | Value::LocalTime(_)
                        | Value::LocalDateTime(_)
                        | Value::DateTime(_)
                        | Value::Duration(_) => {
                            return Err(unsupported(
                                "streaming single-row column groups do not support Decimal, UUID, vector or temporal values"
                                    .to_string(),
                            ));
                        }
                        Value::Null | Value::List(_) | Value::Map(_) => {
                            unreachable!("validated scalar cells")
                        }
                    };
                    sink.write_all(&SINGLE_ROW_PRELUDE)?;
                    match value {
                        Value::Int(value) => sink.write_all(&value.to_le_bytes())?,
                        Value::Float(value) => sink.write_all(&value.to_bits().to_le_bytes())?,
                        Value::Bool(value) => sink.write_all(&[u8::from(*value)])?,
                        Value::String(value) => {
                            validate_writable_decoded_bytes(1, value.len() as u64, "string table")?;
                            let length = u32::try_from(value.len()).map_err(|_| {
                                unsupported("string table chunk exceeds u32 bytes".to_string())
                            })?;
                            sink.write_all(&0u32.to_le_bytes())?;
                            sink.write_all(&length.to_le_bytes())?;
                            // The borrowed string bytes stream straight to
                            // the file: no value-sized buffer exists.
                            sink.write_all(value.as_bytes())?;
                        }
                        Value::Binary(value) => {
                            validate_writable_decoded_bytes(1, value.len() as u64, "byte table")?;
                            let length = u32::try_from(value.len()).map_err(|_| {
                                unsupported("byte table chunk exceeds u32 bytes".to_string())
                            })?;
                            sink.write_all(&0u32.to_le_bytes())?;
                            sink.write_all(&length.to_le_bytes())?;
                            sink.write_all(value)?;
                        }
                        Value::Decimal(_)
                        | Value::Uuid(_)
                        | Value::Vector(_)
                        | Value::Date(_)
                        | Value::LocalTime(_)
                        | Value::LocalDateTime(_)
                        | Value::DateTime(_)
                        | Value::Duration(_) => {
                            unreachable!("unsupported values were rejected above")
                        }
                        Value::Null | Value::List(_) | Value::Map(_) => {
                            unreachable!("validated scalar cells")
                        }
                    }
                    (encoding, ChunkZoneMap::build(std::slice::from_ref(value)))
                }
                StreamedColumn::Blob(blob) => {
                    let length = u32::try_from(blob.blob_len()).map_err(|_| {
                        unsupported("byte table chunk exceeds u32 bytes".to_string())
                    })?;
                    sink.write_all(&SINGLE_ROW_PRELUDE)?;
                    sink.write_all(&0u32.to_le_bytes())?;
                    sink.write_all(&length.to_le_bytes())?;
                    let before = sink.offset;
                    blob.write_blob(&mut sink)?;
                    if sink.offset - before != u64::from(length) {
                        return Err(unsupported(format!(
                            "streamed blob for column {} wrote {} bytes but declared {length}",
                            property_id.0,
                            sink.offset - before
                        )));
                    }
                    // Presence-only zone map, exactly like buffered byte
                    // columns: opaque content, no scalar bounds.
                    (
                        ChunkEncoding::ByteTable,
                        ChunkZoneMap::build(&[Value::List(Vec::new())]),
                    )
                }
            };
            descriptors.push(ColumnChunkDescriptor {
                property_id,
                encoding,
                compressed: false,
                offset: chunk_offset,
                length: sink.offset - chunk_offset,
                crc32c: sink.chunk_crc32c(),
                zone_map,
            });
        }
        let data_end = sink.offset;

        let directory = ColumnGroupDirectory {
            group_id,
            generation,
            row_capacity: self.config.row_capacity,
            row_count: 1,
            min_id: id,
            max_id: id,
            id_chunk,
            columns: descriptors,
        };
        let directory_bytes = directory.encode()?;
        if directory_bytes.len() as u64 > MAX_GROUP_DIRECTORY_BYTES {
            return Err(unsupported(format!(
                "group directory holds {} bytes, exceeding {MAX_GROUP_DIRECTORY_BYTES}",
                directory_bytes.len()
            )));
        }
        let _ = data_end;
        file.write_all(&directory_bytes)?;
        file.write_all(&(directory_bytes.len() as u64).to_le_bytes())?;
        file.write_all(&crc32c(&directory_bytes).get().to_le_bytes())?;
        file.write_all(COLUMN_GROUP_MAGIC)?;
        file.sync_all()?;
        Ok(directory)
    }
}

// --- scan surface -----------------------------------------------------------

/// A single-column predicate over a node group, keyed by `PropertyId`.
///
/// Value-match semantics (the contract the pruning soundness obligation is
/// stated against; null values never match any predicate):
///
/// - `Equals`: the stored value equals the predicate value under the
///   `Value` total order (so types must match; float comparison is
///   `total_cmp`, hence `NaN == NaN` and `-0.0 != 0.0`).
/// - `Range` with an `Int` or finite `Float` bound: matches `Int`/`Float`
///   values by numeric comparison.
/// - `Range` with a `String` bound that parses as RFC 3339: matches only
///   string values that also parse, compared as epoch milliseconds
///   (mirrors `SegmentPruner::range_disjoint_datetime`).
/// - `Range` with any other `String` bound: matches string values by byte
///   order.
/// - `Range` with a `Bool` bound: matches bool values (`false < true`).
/// - `Range` with a null, non-finite, or nested bound never prunes.
#[derive(Debug, Clone, PartialEq)]
pub enum ColumnPredicate {
    Equals {
        property_id: PropertyId,
        value: Value,
    },
    Range {
        property_id: PropertyId,
        lower: Option<RangeBound>,
        upper: Option<RangeBound>,
    },
}

impl ColumnPredicate {
    pub fn property_id(&self) -> PropertyId {
        match self {
            Self::Equals { property_id, .. } | Self::Range { property_id, .. } => *property_id,
        }
    }
}

/// Why a group or chunk was skipped without reading chunk bytes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ColumnGroupPruneReason {
    /// The group holds no rows.
    EmptyGroup,
    /// The group stores no chunk for the predicate's property.
    PropertyAbsent,
    /// The chunk stores only nulls, which no predicate matches.
    AllNull,
    /// The chunk's zone map proves no stored value can qualify.
    ZoneMapExcluded,
}

/// Directory-only pruning verdict for one predicate (§3.2.2).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ColumnGroupPruneDecision {
    /// No row of the whole group can match.
    SkipGroup(ColumnGroupPruneReason),
    /// The predicate's chunk cannot contain a qualifying row; the scan may
    /// skip decoding it while still opening sibling chunks.
    SkipChunk(ColumnGroupPruneReason),
    /// The chunk may contain qualifying rows and must be read.
    Open,
}

impl ColumnGroupPruneDecision {
    pub fn should_open(&self) -> bool {
        matches!(self, Self::Open)
    }
}

// --- byte source ------------------------------------------------------------

/// Byte-range access to a group artifact. The indirection exists so tests
/// can observe exactly which extents a read touches (§3.2.3).
pub trait ColumnGroupByteSource {
    fn byte_len(&self) -> Result<u64, ColumnGroupError>;
    fn read_at(&self, offset: u64, length: u64) -> Result<Vec<u8>, ColumnGroupError>;
}

/// File-backed byte source using positioned reads.
#[derive(Debug)]
pub struct FileByteSource {
    file: File,
}

impl FileByteSource {
    pub fn open(path: &Path) -> Result<Self, ColumnGroupError> {
        Ok(Self {
            file: File::open(path)?,
        })
    }
}

impl ColumnGroupByteSource for FileByteSource {
    fn byte_len(&self) -> Result<u64, ColumnGroupError> {
        Ok(self.file.metadata()?.len())
    }

    fn read_at(&self, offset: u64, length: u64) -> Result<Vec<u8>, ColumnGroupError> {
        let length = usize::try_from(length)
            .map_err(|_| corrupt(format!("read of {length} bytes is not addressable")))?;
        let mut buffer = vec![0u8; length];
        read_exact_at(&self.file, &mut buffer, offset)?;
        Ok(buffer)
    }
}

// --- reader -----------------------------------------------------------------

/// Opens a group by validating the checksummed footer, then serves chunk
/// reads that touch only the requested extents.
#[derive(Debug)]
pub struct ColumnGroupReader<S: ColumnGroupByteSource> {
    source: S,
    directory: ColumnGroupDirectory,
}

impl ColumnGroupReader<FileByteSource> {
    pub fn open_path(path: &Path) -> Result<Self, ColumnGroupError> {
        Self::open(FileByteSource::open(path)?)
    }
}

impl<S: ColumnGroupByteSource> ColumnGroupReader<S> {
    pub fn open(source: S) -> Result<Self, ColumnGroupError> {
        let len = source.byte_len()?;
        let minimum = HEADER_BYTES + FOOTER_BYTES as u64;
        if len < minimum {
            return Err(corrupt(format!(
                "group artifact holds {len} bytes, below the {minimum} byte minimum"
            )));
        }
        let header = source.read_at(0, HEADER_BYTES)?;
        if header != COLUMN_GROUP_MAGIC {
            return Err(corrupt(
                "group artifact header magic is invalid".to_string(),
            ));
        }
        let footer = source.read_at(len - FOOTER_BYTES as u64, FOOTER_BYTES as u64)?;
        if &footer[12..] != COLUMN_GROUP_MAGIC {
            return Err(corrupt(
                "group artifact footer magic is invalid".to_string(),
            ));
        }
        let directory_len = u64::from_le_bytes(footer[..8].try_into().expect("8B"));
        if directory_len > MAX_GROUP_DIRECTORY_BYTES {
            return Err(corrupt(format!(
                "group directory length {directory_len} exceeds {MAX_GROUP_DIRECTORY_BYTES}"
            )));
        }
        let stored_crc = u32::from_le_bytes(footer[8..12].try_into().expect("4B"));
        let directory_end = len - FOOTER_BYTES as u64;
        let directory_start = directory_end
            .checked_sub(directory_len)
            .filter(|start| *start >= HEADER_BYTES)
            .ok_or_else(|| {
                corrupt(format!(
                    "group directory length {directory_len} exceeds the artifact"
                ))
            })?;
        let directory_bytes = source.read_at(directory_start, directory_len)?;
        if crc32c(&directory_bytes).get() != stored_crc {
            return Err(corrupt(
                "group directory checksum does not match its contents".to_string(),
            ));
        }
        let directory = ColumnGroupDirectory::decode(&directory_bytes, directory_start)?;
        Ok(Self { source, directory })
    }

    pub fn directory(&self) -> &ColumnGroupDirectory {
        &self.directory
    }

    pub fn row_count(&self) -> u32 {
        self.directory.row_count
    }

    /// Decodes the id column.
    pub fn read_ids(&self) -> Result<Vec<u64>, ColumnGroupError> {
        let chunk = self.directory.id_chunk;
        let bytes = self.source.read_at(chunk.offset, chunk.length)?;
        if crc32c(&bytes).get() != chunk.crc32c {
            return Err(corrupt(
                "id chunk checksum does not match its contents".to_string(),
            ));
        }
        decode_ids(&bytes, self.directory.row_count)
    }

    fn read_column_chunk(
        &self,
        column: &ColumnChunkDescriptor,
    ) -> Result<Vec<Value>, ColumnGroupError> {
        let bytes = self.source.read_at(column.offset, column.length)?;
        if crc32c(&bytes).get() != column.crc32c {
            return Err(corrupt(format!(
                "column chunk {} checksum does not match its contents",
                column.property_id.0
            )));
        }
        let values = decode_chunk(&bytes, column.encoding, column.compressed)?;
        if values.len() != self.directory.row_count as usize {
            return Err(corrupt(format!(
                "column chunk {} decodes {} rows in a {} row group",
                column.property_id.0,
                values.len(),
                self.directory.row_count
            )));
        }
        Ok(values)
    }

    /// Decodes one column, honoring the validity bitmap: the result holds
    /// one `Value` per selected row, `Value::Null` at null positions. With
    /// `selection`, only those row indices are returned, in order.
    pub fn read_column(
        &self,
        property_id: PropertyId,
        selection: Option<&[u32]>,
    ) -> Result<Vec<Value>, ColumnGroupError> {
        let column = self
            .directory
            .column(property_id)
            .ok_or(ColumnGroupError::PropertyMissing(property_id))?;
        let values = self.read_column_chunk(column)?;
        let Some(selection) = selection else {
            return Ok(values);
        };
        selection
            .iter()
            .map(|row| {
                usize::try_from(*row)
                    .ok()
                    .filter(|row| *row < values.len())
                    .map(|row| values[row].clone())
                    .ok_or(ColumnGroupError::RowOutOfRange {
                        row_index: *row,
                        row_count: self.directory.row_count,
                    })
            })
            .collect()
    }

    /// Decodes one byte-table blob column: one optional blob per row,
    /// `None` at null positions. Only columns written as byte columns
    /// decode this way; a `Value` column is rejected rather than
    /// reinterpreted.
    pub fn read_byte_column(
        &self,
        property_id: PropertyId,
    ) -> Result<Vec<Option<Vec<u8>>>, ColumnGroupError> {
        let column = self
            .directory
            .column(property_id)
            .ok_or(ColumnGroupError::PropertyMissing(property_id))?;
        if !matches!(
            column.encoding,
            ChunkEncoding::ByteTable | ChunkEncoding::ByteTableSplit
        ) {
            return Err(unsupported(format!(
                "column {} is not a byte-table column",
                property_id.0
            )));
        }
        let bytes = self.source.read_at(column.offset, column.length)?;
        if crc32c(&bytes).get() != column.crc32c {
            return Err(corrupt(format!(
                "column chunk {} checksum does not match its contents",
                column.property_id.0
            )));
        }
        let rows = decode_byte_chunk_with(&bytes, column.encoding, column.compressed)?;
        if rows.len() != self.directory.row_count as usize {
            return Err(corrupt(format!(
                "column chunk {} decodes {} rows in a {} row group",
                column.property_id.0,
                rows.len(),
                self.directory.row_count
            )));
        }
        Ok(rows)
    }

    /// Directory-only pruning: decides from zone maps and null counts
    /// whether the predicate's chunk (or the whole group) can be skipped,
    /// without reading any chunk bytes. Sound by the mirror of the
    /// `HawDBPropertyIndexPruning` obligation: a skipped chunk never
    /// contains a qualifying row.
    pub fn prune(&self, predicate: &ColumnPredicate) -> ColumnGroupPruneDecision {
        if self.directory.row_count == 0 {
            return ColumnGroupPruneDecision::SkipGroup(ColumnGroupPruneReason::EmptyGroup);
        }
        let Some(column) = self.directory.column(predicate.property_id()) else {
            // No chunk for the property means no row of the group stores
            // it, so a match-requiring predicate rules out the group.
            return ColumnGroupPruneDecision::SkipGroup(ColumnGroupPruneReason::PropertyAbsent);
        };
        if column.zone_map.value_count() == 0 {
            return ColumnGroupPruneDecision::SkipChunk(ColumnGroupPruneReason::AllNull);
        }
        let may_match = match predicate {
            ColumnPredicate::Equals { value, .. } => column.zone_map.may_match_equals(value),
            ColumnPredicate::Range { lower, upper, .. } => column
                .zone_map
                .may_match_range(lower.as_ref(), upper.as_ref()),
        };
        if may_match {
            ColumnGroupPruneDecision::Open
        } else {
            ColumnGroupPruneDecision::SkipChunk(ColumnGroupPruneReason::ZoneMapExcluded)
        }
    }

    /// The rows of this group still visible under a deletion vector,
    /// ascending. The vector must be bound to this group's physical
    /// generation (§3.5.3(d)); a vector published after the pinned
    /// snapshot is also rejected. Older cumulative vectors may be reused by
    /// newer manifests when no additional deletes were published.
    pub fn visible_rows<'a>(
        &self,
        deletion_vector: &'a DeletionVector,
        snapshot_generation: ManifestGeneration,
    ) -> Result<impl Iterator<Item = u32> + 'a, ColumnGroupError> {
        if deletion_vector.group_id() != self.directory.group_id
            || deletion_vector.group_generation() != self.directory.generation
        {
            return Err(ColumnGroupError::DeletionVectorGroupMismatch {
                expected_group: self.directory.group_id,
                actual_group: deletion_vector.group_id(),
                expected_group_generation: self.directory.generation.0,
                actual_group_generation: deletion_vector.group_generation().0,
            });
        }
        if deletion_vector.publication_generation().0 > snapshot_generation.0 {
            return Err(ColumnGroupError::DeletionVectorFromFuture {
                snapshot_generation: snapshot_generation.0,
                publication_generation: deletion_vector.publication_generation().0,
            });
        }
        if deletion_vector.row_count() != self.directory.row_count {
            return Err(corrupt(format!(
                "deletion vector covers {} rows of a {} row group",
                deletion_vector.row_count(),
                self.directory.row_count
            )));
        }
        Ok(deletion_vector.visible_rows())
    }

    /// Point read: reconstructs the requested properties of one row,
    /// touching only the chunks of requested columns (§3.2.3). A property
    /// the group does not store reads as `Value::Null`.
    pub fn read_row(
        &self,
        row_index: u32,
        properties: &[PropertyId],
    ) -> Result<Vec<Value>, ColumnGroupError> {
        if row_index >= self.directory.row_count {
            return Err(ColumnGroupError::RowOutOfRange {
                row_index,
                row_count: self.directory.row_count,
            });
        }
        properties
            .iter()
            .map(|property_id| match self.directory.column(*property_id) {
                Some(column) => {
                    let mut values = self.read_column_chunk(column)?;
                    Ok(std::mem::replace(
                        &mut values[row_index as usize],
                        Value::Null,
                    ))
                }
                None => Ok(Value::Null),
            })
            .collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::scan::DateTimeMinMax;
    use std::path::PathBuf;

    fn unique_path(name: &str) -> PathBuf {
        let nonce = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        std::env::temp_dir().join(format!("hawdb-column-group-{name}-{nonce}.hawdb"))
    }

    fn sample_columns(rows: usize) -> Vec<(PropertyId, Vec<Value>)> {
        vec![
            (
                PropertyId(3),
                (0..rows)
                    .map(|row| {
                        if row % 5 == 0 {
                            Value::Null
                        } else {
                            Value::Int(row as i64 * 7 - 100)
                        }
                    })
                    .collect(),
            ),
            (
                PropertyId(1),
                (0..rows)
                    .map(|row| Value::String(format!("name-{}", row % 17)))
                    .collect(),
            ),
            (
                PropertyId(9),
                (0..rows).map(|row| Value::Bool(row % 3 == 0)).collect(),
            ),
        ]
    }

    #[test]
    fn group_round_trips_ids_and_columns() {
        let path = unique_path("round_trip");
        let ids = (0..500u64).map(|index| index * 3 + 11).collect::<Vec<_>>();
        let columns = sample_columns(ids.len());
        let written = ColumnGroupWriter::default()
            .write(&path, 42, ManifestGeneration(7), &ids, &columns)
            .unwrap();
        assert_eq!(written.min_id, 11);
        assert_eq!(written.max_id, 11 + 499 * 3);
        let reader = ColumnGroupReader::open_path(&path).unwrap();
        assert_eq!(reader.directory(), &written);
        assert_eq!(reader.read_ids().unwrap(), ids);
        // The directory lists columns sorted by property id.
        assert_eq!(
            reader
                .directory()
                .columns
                .iter()
                .map(|column| column.property_id.0)
                .collect::<Vec<_>>(),
            vec![1, 3, 9]
        );
        for (property_id, values) in &columns {
            assert_eq!(
                reader.read_column(*property_id, None).unwrap(),
                *values,
                "property {}",
                property_id.0
            );
        }
        assert!(matches!(
            reader.read_column(PropertyId(999), None),
            Err(ColumnGroupError::PropertyMissing(PropertyId(999)))
        ));
        // No temp file remains after publish.
        assert!(!path.with_extension("hawdb.tmp").exists());
        fs::remove_file(path).unwrap();
    }

    #[test]
    fn empty_group_round_trips() {
        let path = unique_path("empty");
        let written = ColumnGroupWriter::default()
            .write(&path, 1, ManifestGeneration(1), &[], &[])
            .unwrap();
        assert_eq!(written.row_count, 0);
        let reader = ColumnGroupReader::open_path(&path).unwrap();
        assert_eq!(reader.read_ids().unwrap(), Vec::<u64>::new());
        fs::remove_file(path).unwrap();
    }

    #[test]
    fn byte_columns_ride_the_group_beside_value_columns() {
        let path = unique_path("byte_columns");
        let ids = (0..300u64).map(|index| index * 2 + 1).collect::<Vec<_>>();
        let columns = sample_columns(ids.len());
        let blobs = (0..ids.len())
            .map(|row| match row % 3 {
                0 => None,
                1 => Some(vec![row as u8, 0, 255, 7]),
                _ => Some(Vec::new()),
            })
            .collect::<Vec<_>>();
        let written = ColumnGroupWriter::default()
            .write_with_byte_columns(
                &path,
                11,
                ManifestGeneration(2),
                &ids,
                &columns,
                &[(PropertyId(0), blobs.clone())],
            )
            .unwrap();
        // Byte columns sort into the shared directory by property id.
        assert_eq!(
            written
                .columns
                .iter()
                .map(|column| column.property_id.0)
                .collect::<Vec<_>>(),
            vec![0, 1, 3, 9]
        );
        let reader = ColumnGroupReader::open_path(&path).unwrap();
        assert_eq!(reader.read_byte_column(PropertyId(0)).unwrap(), blobs);
        for (property_id, values) in &columns {
            assert_eq!(reader.read_column(*property_id, None).unwrap(), *values);
        }
        // Binary values use the shared Value read path, while typed byte reads
        // remain unavailable for non-binary columns.
        assert_eq!(
            reader.read_column(PropertyId(0), None).unwrap(),
            blobs
                .iter()
                .map(|value| value
                    .as_ref()
                    .map_or(Value::Null, |bytes| Value::Binary(bytes.clone())))
                .collect::<Vec<_>>()
        );
        assert!(matches!(
            reader.read_byte_column(PropertyId(1)),
            Err(ColumnGroupError::Unsupported(_))
        ));
        assert!(matches!(
            reader.read_byte_column(PropertyId(404)),
            Err(ColumnGroupError::PropertyMissing(PropertyId(404)))
        ));
        // A duplicate property across the two column sets is rejected.
        assert!(matches!(
            ColumnGroupWriter::default().write_with_byte_columns(
                &path,
                12,
                ManifestGeneration(2),
                &[1],
                &[(PropertyId(0), vec![Value::Int(1)])],
                &[(PropertyId(0), vec![None])],
            ),
            Err(ColumnGroupError::Unsupported(_))
        ));
        fs::remove_file(path).unwrap();
    }

    #[test]
    fn id_column_survives_sparse_ids_at_the_u64_boundary() {
        let path = unique_path("id_boundary");
        let ids = vec![
            3,
            u64::MAX / 2,
            u64::MAX - 65_536,
            u64::MAX - 2,
            u64::MAX - 1,
            u64::MAX,
        ];
        let columns = vec![(
            PropertyId(0),
            ids.iter().map(|id| Value::Int(*id as i64)).collect(),
        )];
        ColumnGroupWriter::default()
            .write(&path, 2, ManifestGeneration(1), &ids, &columns)
            .unwrap();
        let reader = ColumnGroupReader::open_path(&path).unwrap();
        assert_eq!(reader.read_ids().unwrap(), ids);
        fs::remove_file(path).unwrap();
    }

    #[test]
    fn writer_rejects_invalid_input() {
        let path = unique_path("invalid_input");
        let writer = ColumnGroupWriter::default();
        // Unsorted ids.
        assert!(matches!(
            writer.write(&path, 1, ManifestGeneration(1), &[5, 5], &[]),
            Err(ColumnGroupError::Unsupported(_))
        ));
        // Column length mismatch.
        assert!(matches!(
            writer.write(
                &path,
                1,
                ManifestGeneration(1),
                &[1, 2],
                &[(PropertyId(0), vec![Value::Int(1)])]
            ),
            Err(ColumnGroupError::Unsupported(_))
        ));
        // Duplicate property.
        assert!(matches!(
            writer.write(
                &path,
                1,
                ManifestGeneration(1),
                &[1],
                &[
                    (PropertyId(0), vec![Value::Int(1)]),
                    (PropertyId(0), vec![Value::Int(2)])
                ]
            ),
            Err(ColumnGroupError::Unsupported(_))
        ));
        // Capacity overflow.
        let small = ColumnGroupWriter::new(ColumnGroupConfig {
            row_capacity: 2,
            compress: false,
            ..ColumnGroupConfig::default()
        });
        assert!(matches!(
            small.write(&path, 1, ManifestGeneration(1), &[1, 2, 3], &[]),
            Err(ColumnGroupError::Unsupported(_))
        ));
        assert!(!path.exists());
    }

    #[test]
    fn truncated_artifacts_are_corrupt() {
        let path = unique_path("truncated");
        let ids = (0..64u64).collect::<Vec<_>>();
        let columns = sample_columns(ids.len());
        ColumnGroupWriter::default()
            .write(&path, 3, ManifestGeneration(2), &ids, &columns)
            .unwrap();
        let bytes = fs::read(&path).unwrap();
        for cut in [0, 5, 12, bytes.len() / 2, bytes.len() - 1] {
            fs::write(&path, &bytes[..cut]).unwrap();
            assert!(
                matches!(
                    ColumnGroupReader::open_path(&path),
                    Err(ColumnGroupError::Corrupt(_))
                ),
                "cut at {cut}"
            );
        }
        fs::remove_file(path).unwrap();
    }

    #[test]
    fn directory_and_chunk_corruption_is_detected() {
        let path = unique_path("bitflip");
        let ids = (0..128u64).collect::<Vec<_>>();
        let columns = sample_columns(ids.len());
        ColumnGroupWriter::default()
            .write(&path, 4, ManifestGeneration(3), &ids, &columns)
            .unwrap();
        let bytes = fs::read(&path).unwrap();
        let footer_start = bytes.len() - FOOTER_BYTES;
        let directory_len =
            u64::from_le_bytes(bytes[footer_start..footer_start + 8].try_into().unwrap()) as usize;
        let directory_start = footer_start - directory_len;
        // Flip one byte inside the directory: the footer CRC catches it.
        let mut tampered = bytes.clone();
        tampered[directory_start + 20] ^= 0x01;
        fs::write(&path, &tampered).unwrap();
        assert!(matches!(
            ColumnGroupReader::open_path(&path),
            Err(ColumnGroupError::Corrupt(_))
        ));
        // Flip one byte inside a chunk body: the open path succeeds (chunks
        // are not read) and the per-chunk CRC catches it on first read.
        let mut tampered = bytes.clone();
        tampered[HEADER_BYTES as usize + 2] ^= 0x40;
        fs::write(&path, &tampered).unwrap();
        let reader = ColumnGroupReader::open_path(&path).unwrap();
        assert!(matches!(
            reader.read_ids(),
            Err(ColumnGroupError::Corrupt(_))
        ));
        let first_column = reader.directory().columns[0].clone();
        let mut tampered = bytes.clone();
        tampered[first_column.offset as usize] ^= 0x80;
        fs::write(&path, &tampered).unwrap();
        let reader = ColumnGroupReader::open_path(&path).unwrap();
        assert!(matches!(
            reader.read_column(first_column.property_id, None),
            Err(ColumnGroupError::Corrupt(_))
        ));
        fs::remove_file(path).unwrap();
    }

    #[test]
    fn out_of_range_chunk_extents_are_corrupt() {
        let path = unique_path("extent");
        let ids = (0..32u64).collect::<Vec<_>>();
        let columns = sample_columns(ids.len());
        ColumnGroupWriter::default()
            .write(&path, 5, ManifestGeneration(4), &ids, &columns)
            .unwrap();
        let bytes = fs::read(&path).unwrap();
        let footer_start = bytes.len() - FOOTER_BYTES;
        let directory_len =
            u64::from_le_bytes(bytes[footer_start..footer_start + 8].try_into().unwrap()) as usize;
        let directory_start = footer_start - directory_len;
        // Point the first column entry's offset past the data region and
        // recompute the directory CRC so only the extent check can object.
        let mut tampered = bytes.clone();
        let entry_offset = directory_start + DIRECTORY_HEADER_BYTES + 8;
        tampered[entry_offset..entry_offset + 8]
            .copy_from_slice(&(bytes.len() as u64).to_le_bytes());
        let new_crc = crc32c(&tampered[directory_start..footer_start]).get();
        tampered[footer_start + 8..footer_start + 12].copy_from_slice(&new_crc.to_le_bytes());
        fs::write(&path, &tampered).unwrap();
        let error = ColumnGroupReader::open_path(&path).unwrap_err();
        assert!(matches!(error, ColumnGroupError::Corrupt(_)));
        assert!(error.to_string().contains("extent"));
        fs::remove_file(path).unwrap();
    }

    #[test]
    fn pruning_distinguishes_group_and_chunk_skips() {
        let path = unique_path("prune");
        let ids = (0..50u64).collect::<Vec<_>>();
        let columns = vec![
            (
                PropertyId(1),
                (0..50).map(|row| Value::Int(row * 10)).collect::<Vec<_>>(),
            ),
            (PropertyId(2), vec![Value::Null; 50]),
        ];
        ColumnGroupWriter::default()
            .write(&path, 8, ManifestGeneration(1), &ids, &columns)
            .unwrap();
        let reader = ColumnGroupReader::open_path(&path).unwrap();
        assert_eq!(
            reader.prune(&ColumnPredicate::Equals {
                property_id: PropertyId(99),
                value: Value::Int(1),
            }),
            ColumnGroupPruneDecision::SkipGroup(ColumnGroupPruneReason::PropertyAbsent)
        );
        assert_eq!(
            reader.prune(&ColumnPredicate::Equals {
                property_id: PropertyId(2),
                value: Value::Int(1),
            }),
            ColumnGroupPruneDecision::SkipChunk(ColumnGroupPruneReason::AllNull)
        );
        assert_eq!(
            reader.prune(&ColumnPredicate::Equals {
                property_id: PropertyId(1),
                value: Value::Int(-5),
            }),
            ColumnGroupPruneDecision::SkipChunk(ColumnGroupPruneReason::ZoneMapExcluded)
        );
        assert_eq!(
            reader.prune(&ColumnPredicate::Equals {
                property_id: PropertyId(1),
                value: Value::Int(90),
            }),
            ColumnGroupPruneDecision::Open
        );
        assert_eq!(
            reader.prune(&ColumnPredicate::Range {
                property_id: PropertyId(1),
                lower: Some(RangeBound::exclusive(Value::Int(490))),
                upper: None,
            }),
            ColumnGroupPruneDecision::SkipChunk(ColumnGroupPruneReason::ZoneMapExcluded)
        );
        assert!(reader
            .prune(&ColumnPredicate::Range {
                property_id: PropertyId(1),
                lower: Some(RangeBound::inclusive(Value::Int(490))),
                upper: None,
            })
            .should_open());
        fs::remove_file(&path).unwrap();
        // An empty group is skipped outright.
        let empty = unique_path("prune_empty");
        ColumnGroupWriter::default()
            .write(&empty, 9, ManifestGeneration(1), &[], &[])
            .unwrap();
        let reader = ColumnGroupReader::open_path(&empty).unwrap();
        assert_eq!(
            reader.prune(&ColumnPredicate::Equals {
                property_id: PropertyId(1),
                value: Value::Int(1),
            }),
            ColumnGroupPruneDecision::SkipGroup(ColumnGroupPruneReason::EmptyGroup)
        );
        fs::remove_file(empty).unwrap();
    }

    // Deterministic xorshift64* generator: no external rand dependency.
    struct XorShift(u64);

    impl XorShift {
        fn next(&mut self) -> u64 {
            let mut state = self.0;
            state ^= state >> 12;
            state ^= state << 25;
            state ^= state >> 27;
            self.0 = state;
            state.wrapping_mul(0x2545_f491_4f6c_dd1d)
        }

        fn below(&mut self, bound: u64) -> u64 {
            self.next() % bound
        }
    }

    fn random_value(rng: &mut XorShift, style: u64) -> Value {
        if rng.below(5) == 0 {
            return Value::Null;
        }
        match style {
            0 => Value::Int(rng.below(200) as i64 - 100),
            1 => Value::Int(i64::MAX - rng.below(64) as i64),
            2 => Value::Float(rng.below(400) as f64 / 4.0 - 50.0),
            3 => match rng.below(12) {
                0 => Value::Float(f64::INFINITY),
                1 => Value::Float(f64::NAN),
                _ => Value::Float(rng.below(100) as f64),
            },
            4 => {
                let length = rng.below(30) as usize;
                let letter = b'a' + rng.below(6) as u8;
                Value::String(String::from_utf8(vec![letter; length.max(1)]).unwrap())
            }
            5 => Value::String(format!(
                "2024-{:02}-{:02}T{:02}:00:00Z",
                rng.below(12) + 1,
                rng.below(28) + 1,
                rng.below(24)
            )),
            6 => Value::Bool(rng.below(2) == 1),
            _ => {
                let style = rng.below(7);
                random_value(rng, style)
            }
        }
    }

    /// Reference row matcher for the semantics documented on
    /// `ColumnPredicate`. Null values match nothing.
    fn value_matches(value: &Value, predicate: &ColumnPredicate) -> bool {
        if matches!(value, Value::Null) {
            return false;
        }
        match predicate {
            ColumnPredicate::Equals {
                value: expected, ..
            } => value == expected,
            ColumnPredicate::Range { lower, upper, .. } => {
                lower
                    .as_ref()
                    .is_none_or(|bound| bound_matches(value, bound, true))
                    && upper
                        .as_ref()
                        .is_none_or(|bound| bound_matches(value, bound, false))
            }
        }
    }

    fn bound_matches(value: &Value, bound: &RangeBound, is_lower: bool) -> bool {
        use std::cmp::Ordering;
        let ordering = match (&bound.value, value) {
            (Value::Int(bound), Value::Int(value)) => Some(value.cmp(bound)),
            (Value::Int(bound), Value::Float(value)) => {
                cmp_i64_f64(*bound, *value).map(Ordering::reverse)
            }
            (Value::Float(bound), Value::Int(value)) if bound.is_finite() => {
                cmp_i64_f64(*value, *bound)
            }
            (Value::Float(bound), Value::Float(value)) if bound.is_finite() => {
                value.partial_cmp(bound)
            }
            (Value::String(bound), Value::String(value)) => {
                match DateTimeMinMax::parse_rfc3339(bound) {
                    Some(bound_millis) => DateTimeMinMax::parse_rfc3339(value)
                        .map(|value_millis| value_millis.cmp(&bound_millis)),
                    None => Some(value.as_str().cmp(bound.as_str())),
                }
            }
            (Value::Bool(bound), Value::Bool(value)) => Some(value.cmp(bound)),
            _ => None,
        };
        let Some(ordering) = ordering else {
            return false;
        };
        match (is_lower, bound.inclusive) {
            (true, true) => ordering.is_ge(),
            (true, false) => ordering.is_gt(),
            (false, true) => ordering.is_le(),
            (false, false) => ordering.is_lt(),
        }
    }

    /// Exact comparison of an i64 against a finite f64.
    fn cmp_i64_f64(int: i64, float: f64) -> Option<std::cmp::Ordering> {
        use std::cmp::Ordering;
        if float.is_nan() {
            return None;
        }
        if float >= 9_223_372_036_854_775_808.0 {
            return Some(Ordering::Less);
        }
        if float < -9_223_372_036_854_775_808.0 {
            return Some(Ordering::Greater);
        }
        let floor = float.floor();
        let floor_int = floor as i128;
        Some(match i128::from(int).cmp(&floor_int) {
            Ordering::Less => Ordering::Less,
            Ordering::Greater => Ordering::Greater,
            Ordering::Equal if float == floor => Ordering::Equal,
            Ordering::Equal => Ordering::Less,
        })
    }

    fn random_predicate(rng: &mut XorShift, property_ids: &[PropertyId]) -> ColumnPredicate {
        let property_id = if rng.below(10) == 0 {
            PropertyId(4096)
        } else {
            property_ids[rng.below(property_ids.len() as u64) as usize]
        };
        let style = rng.below(8);
        if rng.below(2) == 0 {
            ColumnPredicate::Equals {
                property_id,
                value: random_value(rng, style),
            }
        } else {
            let bound = |rng: &mut XorShift, style| {
                let value = random_value(rng, style);
                if rng.below(2) == 0 {
                    RangeBound::inclusive(value)
                } else {
                    RangeBound::exclusive(value)
                }
            };
            let lower = (rng.below(4) != 0).then(|| bound(rng, style));
            let upper = (rng.below(4) != 0).then(|| bound(rng, style));
            ColumnPredicate::Range {
                property_id,
                lower,
                upper,
            }
        }
    }

    #[test]
    fn zone_map_pruning_never_skips_a_qualifying_row() {
        let mut rng = XorShift(0x5ee5_c01d_beef_cafe);
        let path = unique_path("prune_soundness");
        let property_ids = [PropertyId(0), PropertyId(1), PropertyId(2)];
        for round in 0..80 {
            let row_count = rng.below(100) as usize + 1;
            let ids = {
                let mut current = rng.below(1000);
                (0..row_count)
                    .map(|_| {
                        current += rng.below(9) + 1;
                        current
                    })
                    .collect::<Vec<_>>()
            };
            let columns = property_ids
                .iter()
                .map(|property_id| {
                    let style = rng.below(8);
                    (
                        *property_id,
                        (0..row_count)
                            .map(|_| random_value(&mut rng, style))
                            .collect::<Vec<_>>(),
                    )
                })
                .collect::<Vec<_>>();
            ColumnGroupWriter::default()
                .write(&path, round, ManifestGeneration(round), &ids, &columns)
                .unwrap();
            let reader = ColumnGroupReader::open_path(&path).unwrap();
            for _ in 0..6 {
                let predicate = random_predicate(&mut rng, &property_ids);
                if reader.prune(&predicate).should_open() {
                    continue;
                }
                // A pruned chunk must not contain a qualifying row.
                let column = columns
                    .iter()
                    .find(|(property_id, _)| *property_id == predicate.property_id());
                if let Some((property_id, values)) = column {
                    for (row, value) in values.iter().enumerate() {
                        assert!(
                            !value_matches(value, &predicate),
                            "round {round}: pruned chunk of property {} hides matching \
                             row {row} ({value:?}) from {predicate:?}",
                            property_id.0
                        );
                    }
                }
            }
        }
        fs::remove_file(path).unwrap();
    }

    #[test]
    fn deletion_vectors_bind_to_group_and_generation() {
        let path = unique_path("dv_binding");
        let ids = (0..40u64).collect::<Vec<_>>();
        let columns = sample_columns(ids.len());
        ColumnGroupWriter::default()
            .write(&path, 7, ManifestGeneration(9), &ids, &columns)
            .unwrap();
        let reader = ColumnGroupReader::open_path(&path).unwrap();
        let mut vector = DeletionVector::new(
            DeletionVectorBinding::new(7, ManifestGeneration(9), ManifestGeneration(10), 40)
                .unwrap(),
        );
        vector.mark_deleted(0).unwrap();
        vector.mark_deleted(39).unwrap();
        let visible = reader
            .visible_rows(&vector, ManifestGeneration(10))
            .unwrap()
            .collect::<Vec<_>>();
        assert_eq!(visible.len(), 38);
        assert_eq!(visible.first(), Some(&1));
        assert_eq!(visible.last(), Some(&38));
        // Wrong physical group generation.
        let stale = DeletionVector::new(
            DeletionVectorBinding::new(7, ManifestGeneration(8), ManifestGeneration(10), 40)
                .unwrap(),
        );
        assert!(matches!(
            reader
                .visible_rows(&stale, ManifestGeneration(10))
                .map(|_| ()),
            Err(ColumnGroupError::DeletionVectorGroupMismatch { .. })
        ));
        // Wrong group.
        let foreign = DeletionVector::new(
            DeletionVectorBinding::new(6, ManifestGeneration(9), ManifestGeneration(10), 40)
                .unwrap(),
        );
        assert!(matches!(
            reader
                .visible_rows(&foreign, ManifestGeneration(10))
                .map(|_| ()),
            Err(ColumnGroupError::DeletionVectorGroupMismatch { .. })
        ));
        // A reader pinned before the vector's publication cannot see future
        // deletes, even though it addresses the same immutable group.
        assert!(matches!(
            reader
                .visible_rows(&vector, ManifestGeneration(9))
                .map(|_| ()),
            Err(ColumnGroupError::DeletionVectorFromFuture { .. })
        ));
        // Wrong row count.
        let short = DeletionVector::new(
            DeletionVectorBinding::new(7, ManifestGeneration(9), ManifestGeneration(10), 39)
                .unwrap(),
        );
        assert!(matches!(
            reader
                .visible_rows(&short, ManifestGeneration(10))
                .map(|_| ()),
            Err(ColumnGroupError::Corrupt(_))
        ));
        fs::remove_file(path).unwrap();
    }

    #[test]
    fn point_reads_reconstruct_rows_and_selections_project() {
        let path = unique_path("point_read");
        let ids = (0..200u64).map(|index| index * 2).collect::<Vec<_>>();
        let columns = sample_columns(ids.len());
        ColumnGroupWriter::default()
            .write(&path, 6, ManifestGeneration(5), &ids, &columns)
            .unwrap();
        let reader = ColumnGroupReader::open_path(&path).unwrap();
        let row = reader
            .read_row(10, &[PropertyId(3), PropertyId(1), PropertyId(777)])
            .unwrap();
        assert_eq!(row[0], Value::Null); // row 10 % 5 == 0 -> null
        assert_eq!(row[1], Value::String("name-10".to_string()));
        assert_eq!(row[2], Value::Null); // property absent from the group
        let row = reader.read_row(11, &[PropertyId(3)]).unwrap();
        assert_eq!(row[0], Value::Int(11 * 7 - 100));
        assert!(matches!(
            reader.read_row(200, &[PropertyId(3)]),
            Err(ColumnGroupError::RowOutOfRange { .. })
        ));
        let selected = reader
            .read_column(PropertyId(1), Some(&[199, 0, 17]))
            .unwrap();
        assert_eq!(
            selected,
            vec![
                Value::String(format!("name-{}", 199 % 17)),
                Value::String("name-0".to_string()),
                Value::String("name-0".to_string()),
            ]
        );
        assert!(matches!(
            reader.read_column(PropertyId(1), Some(&[200])),
            Err(ColumnGroupError::RowOutOfRange { .. })
        ));
        fs::remove_file(path).unwrap();
    }

    /// Byte source that records every range it serves.
    struct CountingSource {
        inner: FileByteSource,
        reads: std::rc::Rc<std::cell::RefCell<Vec<(u64, u64)>>>,
    }

    impl ColumnGroupByteSource for CountingSource {
        fn byte_len(&self) -> Result<u64, ColumnGroupError> {
            self.inner.byte_len()
        }

        fn read_at(&self, offset: u64, length: u64) -> Result<Vec<u8>, ColumnGroupError> {
            self.reads.borrow_mut().push((offset, length));
            self.inner.read_at(offset, length)
        }
    }

    #[test]
    fn point_reads_touch_only_requested_chunk_extents() {
        let path = unique_path("counting");
        let ids = (0..300u64).collect::<Vec<_>>();
        let columns = sample_columns(ids.len());
        ColumnGroupWriter::default()
            .write(&path, 10, ManifestGeneration(6), &ids, &columns)
            .unwrap();
        let reads = std::rc::Rc::new(std::cell::RefCell::new(Vec::new()));
        let source = CountingSource {
            inner: FileByteSource::open(&path).unwrap(),
            reads: std::rc::Rc::clone(&reads),
        };
        let reader = ColumnGroupReader::open(source).unwrap();
        let requested_extent = {
            let column = reader.directory().column(PropertyId(3)).unwrap();
            (column.offset, column.length)
        };
        let sibling_extents = reader
            .directory()
            .columns
            .iter()
            .filter(|column| column.property_id != PropertyId(3))
            .map(|column| (column.offset, column.length))
            .chain(std::iter::once((
                reader.directory().id_chunk.offset,
                reader.directory().id_chunk.length,
            )))
            .collect::<Vec<_>>();
        reads.borrow_mut().clear();
        let row = reader.read_row(7, &[PropertyId(3)]).unwrap();
        assert_eq!(row, vec![Value::Int(7 * 7 - 100)]);
        let logged = reads.borrow().clone();
        assert!(!logged.is_empty());
        for (offset, length) in &logged {
            assert_eq!(
                (*offset, *length),
                requested_extent,
                "point read touched bytes outside the requested chunk"
            );
            for (sibling_offset, sibling_length) in &sibling_extents {
                let disjoint = offset + length <= *sibling_offset
                    || sibling_offset + sibling_length <= *offset;
                assert!(disjoint, "point read overlapped an unrequested chunk");
            }
        }
        // A selective column read is equally surgical.
        reads.borrow_mut().clear();
        reader.read_column(PropertyId(3), Some(&[1, 2])).unwrap();
        assert!(reads
            .borrow()
            .iter()
            .all(|extent| *extent == requested_extent));
        fs::remove_file(path).unwrap();
    }

    #[test]
    fn new_codecs_persist_reopen_with_nulls_compression_and_fail_closed_corruption() {
        let rows = 256usize;
        let ids: Vec<u64> = (1..=rows as u64).collect();
        let const_str: Vec<Value> = (0..rows)
            .map(|i| {
                if i % 7 == 0 {
                    Value::Null
                } else {
                    // Long enough (>= 64 B) and repetitive so zstd compresses the Const body.
                    Value::String("tenant-prod-".repeat(12))
                }
            })
            .collect();
        let const_neg_zero: Vec<Value> = (0..rows)
            .map(|i| {
                if i % 5 == 0 {
                    Value::Null
                } else {
                    Value::Float(-0.0)
                }
            })
            .collect();
        let hex_strings: Vec<Value> = (0..rows)
            .map(|i| {
                if i % 9 == 0 {
                    Value::Null
                } else {
                    // Variable-length <= 16-byte hex alphabet with distinct prefixes and repetitive suffix so HexString wins and zstd shrinks it.
                    let pad = "0000aaaa".repeat(2 + (i % 3));
                    Value::String(format!(
                        "{:02x}{:02x}{pad}{:04x}",
                        (i * 19 + 3) & 0xff,
                        (i * 7 + 1) & 0xff,
                        i & 0x0fff
                    ))
                }
            })
            .collect();
        let diff_timestamps: Vec<Value> = (0..rows)
            .map(|i| {
                if i % 11 == 0 {
                    Value::Null
                } else {
                    // Fixed-length ISO-8601 timestamps: StringDiff + compressible sequential digits.
                    Value::String(format!(
                        "2026-12-{:02}T{:02}:{:02}:{:02}.000Z",
                        1 + (i % 28),
                        (i / 60) % 24,
                        i % 60,
                        (i * 3) % 60
                    ))
                }
            })
            .collect();
        let prefix_paths: Vec<Value> = (0..rows)
            .map(|i| {
                if i % 13 == 0 {
                    Value::Null
                } else {
                    Value::String(format!(
                        "/nowledge/workspaces/default/memories/item_{i:06}{}.md",
                        if i % 2 == 0 { "_v2" } else { "" }
                    ))
                }
            })
            .collect();

        let columns = vec![
            (PropertyId(1), const_str.clone()),
            (PropertyId(2), const_neg_zero.clone()),
            (PropertyId(3), hex_strings.clone()),
            (PropertyId(4), diff_timestamps.clone()),
            (PropertyId(5), prefix_paths.clone()),
        ];
        let expected_encodings = [
            (PropertyId(1), ChunkEncoding::Const, true),
            (PropertyId(2), ChunkEncoding::Const, false),
            (PropertyId(3), ChunkEncoding::HexString, true),
            (PropertyId(4), ChunkEncoding::StringDiff, true),
            (PropertyId(5), ChunkEncoding::StringPrefix, true),
        ];

        for compress in [false, true] {
            let path = unique_path(if compress {
                "new_codecs_compressed"
            } else {
                "new_codecs_uncompressed"
            });
            let writer = ColumnGroupWriter::new(ColumnGroupConfig {
                row_capacity: 512,
                compress,
                ..ColumnGroupConfig::default()
            });
            writer
                .write(&path, 1, ManifestGeneration(3), &ids, &columns)
                .unwrap();

            let reader = ColumnGroupReader::open_path(&path).unwrap();
            assert_eq!(reader.read_ids().unwrap(), ids);

            for (prop, expected_encoding, expect_zstd_when_enabled) in expected_encodings {
                let desc = reader.directory().column(prop).unwrap();
                assert_eq!(
                    desc.encoding, expected_encoding,
                    "property {prop:?} (compress={compress}) selected {:?}",
                    desc.encoding
                );
                if !compress {
                    assert!(!desc.compressed);
                } else if expect_zstd_when_enabled {
                    assert!(
                        desc.compressed,
                        "expected property {prop:?} ({expected_encoding:?}) to persist compressed when compress=true"
                    );
                }
            }

            // Full column reads match bit-for-bit, including NULLs and -0.0 sign bit.
            for (prop, expected) in &columns {
                let actual = reader.read_column(*prop, None).unwrap();
                assert_eq!(actual.len(), expected.len());
                for (a, e) in actual.iter().zip(expected.iter()) {
                    match (a, e) {
                        (Value::Float(af), Value::Float(ef)) => {
                            assert_eq!(af.to_bits(), ef.to_bits());
                        }
                        _ => assert_eq!(a, e),
                    }
                }
            }

            // Spot-check point reads across NULL and non-NULL rows.
            let all_props = [
                PropertyId(1),
                PropertyId(2),
                PropertyId(3),
                PropertyId(4),
                PropertyId(5),
            ];
            for row_idx in [0usize, 1, 7, 13, rows - 1] {
                let row = reader.read_row(row_idx as u32, &all_props).unwrap();
                for (col_idx, (_, expected)) in columns.iter().enumerate() {
                    match (&row[col_idx], &expected[row_idx]) {
                        (Value::Float(af), Value::Float(ef)) => {
                            assert_eq!(af.to_bits(), ef.to_bits());
                        }
                        (a, e) => assert_eq!(a, e),
                    }
                }
            }

            // Corrupting a byte inside each persisted new-codec chunk must fail closed.
            let original_bytes = fs::read(&path).unwrap();
            for (prop, _, _) in expected_encodings {
                let desc = reader.directory().column(prop).unwrap();
                let mut corrupted = original_bytes.clone();
                let flip_at = (desc.offset + desc.length / 2) as usize;
                corrupted[flip_at] ^= 0x5a;
                let corrupt_path = unique_path(&format!("corrupt_{compress}_{}", prop.0));
                fs::write(&corrupt_path, &corrupted).unwrap();
                let reopen = ColumnGroupReader::open_path(&corrupt_path).unwrap();
                let err = reopen.read_column(prop, None).unwrap_err();
                assert!(matches!(err, ColumnGroupError::Corrupt(_)), "{err:?}");
                fs::remove_file(&corrupt_path).unwrap();
            }

            // Truncating at header, mid-chunk, and footer boundaries must fail closed.
            for cut in [4usize, original_bytes.len() / 2, original_bytes.len() - 4] {
                let trunc_path = unique_path(&format!("trunc_{compress}_{cut}"));
                fs::write(&trunc_path, &original_bytes[..cut]).unwrap();
                let err = ColumnGroupReader::open_path(&trunc_path).unwrap_err();
                assert!(matches!(err, ColumnGroupError::Corrupt(_)), "{err:?}");
                fs::remove_file(&trunc_path).unwrap();
            }

            fs::remove_file(&path).unwrap();
        }
    }

    #[test]
    fn large_repeated_value_dataset_splits_by_decoded_budget_and_round_trips() {
        let _guard = crate::column_group::encoding::tests::lock_large_decoded_budget_test();
        // Formerly valid single-group RLE/Dictionary scenario: 260 rows of
        // repeated 1 MiB strings (~260 MiB materialized > 256 MiB ceiling).
        // Each dataset is constructed, written without cloning, and dropped
        // before decoding each split part one at a time, keeping peak heap
        // bounded near ~260 MiB.
        let rows = 260usize;
        let ids: Vec<u64> = (1..=rows as u64).collect();
        let big_a = "a".repeat(1024 * 1024);
        let big_b = "b".repeat(1024 * 1024);
        let writer = ColumnGroupWriter::default();

        for (label, alternating_values, expected_encoding) in [
            ("identical_1m", false, ChunkEncoding::Const),
            ("alternating_1m", true, ChunkEncoding::Dictionary),
        ] {
            let mut paths = Vec::new();
            let dirs = {
                let values: Vec<Value> = if alternating_values {
                    (0..rows)
                        .map(|i| {
                            if i % 2 == 0 {
                                Value::String(big_a.clone())
                            } else {
                                Value::String(big_b.clone())
                            }
                        })
                        .collect()
                } else {
                    vec![Value::String(big_a.clone()); rows]
                };
                writer
                    .write_split(
                        |part| {
                            let path = unique_path(&format!("split_{label}_{part}"));
                            paths.push(path.clone());
                            (part as u64 + 1, path)
                        },
                        ManifestGeneration(1),
                        &ids,
                        &[(PropertyId(1), values)],
                    )
                    .unwrap()
            };

            assert_eq!(dirs.len(), 2, "{label} should split into 2 bounded groups");
            let mut recovered_ids = Vec::with_capacity(rows);
            let mut row_offset = 0usize;
            for (dir, path) in dirs.iter().zip(&paths) {
                let reader = ColumnGroupReader::open_path(path).unwrap();
                let desc = reader.directory().column(PropertyId(1)).unwrap();
                assert_eq!(desc.encoding, expected_encoding);
                assert_eq!(reader.directory().row_count, dir.row_count);
                recovered_ids.extend(reader.read_ids().unwrap());
                let part_values = reader.read_column(PropertyId(1), None).unwrap();
                assert_eq!(part_values.len(), dir.row_count as usize);
                for (offset_in_part, value) in part_values.iter().enumerate() {
                    let global_row = row_offset + offset_in_part;
                    let expected = if alternating_values && global_row % 2 == 1 {
                        big_b.as_str()
                    } else {
                        big_a.as_str()
                    };
                    assert!(
                        matches!(value, Value::String(actual) if actual == expected),
                        "{label} row {global_row} mismatch"
                    );
                }
                row_offset += part_values.len();
                drop(part_values);
                fs::remove_file(path).unwrap();
            }
            assert_eq!(row_offset, rows);
            assert_eq!(recovered_ids, ids);
        }
    }

    #[test]
    fn split_stream_codecs_persist_reopen_and_reject_corruption() {
        let rows = 512usize;
        let ids: Vec<u64> = (1..=rows as u64).collect();
        let floats: Vec<Value> = (0..rows)
            .map(|i| {
                if i == 0 {
                    Value::Float(-0.0)
                } else if i % 17 == 0 {
                    Value::Null
                } else {
                    let x = i as f64 * 0.02;
                    Value::Float(x.sin() * 0.5 + 1.0)
                }
            })
            .collect();
        let mut ts = 1_700_000_000_000i64;
        let timestamps: Vec<Value> = (0..rows)
            .map(|i| {
                if i % 19 == 0 {
                    Value::Null
                } else {
                    ts += 1_000 + ((i * 7) % 11) as i64;
                    Value::Int(ts)
                }
            })
            .collect();
        let topics = ["alpha", "beta", "gamma", "delta", "epsilon"];
        let strings: Vec<Value> = (0..rows)
            .map(|i| {
                if i % 23 == 0 {
                    Value::Null
                } else {
                    Value::String(format!(
                        "{}://{}/entry-{i:04}-payload",
                        topics[i % topics.len()],
                        i % 13
                    ))
                }
            })
            .collect();
        let binaries: Vec<Value> = (0..rows)
            .map(|i| {
                if i % 29 == 0 {
                    Value::Null
                } else {
                    Value::Binary(
                        format!("{{\"seq\":{i},\"tag\":\"{}\"}}", topics[i % topics.len()])
                            .into_bytes(),
                    )
                }
            })
            .collect();
        let residual_blobs: Vec<Option<Vec<u8>>> = (0..rows)
            .map(|i| {
                if i % 31 == 0 {
                    None
                } else {
                    Some(
                        format!("residual-row-{i:04}-kind-{}", topics[i % topics.len()])
                            .into_bytes(),
                    )
                }
            })
            .collect();

        let value_columns = vec![
            (PropertyId(10), floats.clone()),
            (PropertyId(11), timestamps.clone()),
            (PropertyId(12), strings.clone()),
            (PropertyId(13), binaries.clone()),
        ];
        let byte_columns = vec![(PropertyId(14), residual_blobs.clone())];

        for compress in [false, true] {
            let path = unique_path(if compress {
                "split_stream_compressed"
            } else {
                "split_stream_uncompressed"
            });
            let writer = ColumnGroupWriter::new(ColumnGroupConfig {
                row_capacity: 512,
                compress,
                ..ColumnGroupConfig::default()
            });
            writer
                .write_with_byte_columns(
                    &path,
                    7,
                    ManifestGeneration(4),
                    &ids,
                    &value_columns,
                    &byte_columns,
                )
                .unwrap();

            let reader = ColumnGroupReader::open_path(&path).unwrap();
            assert_eq!(reader.read_ids().unwrap(), ids);

            let expected_encodings = if compress {
                [
                    (PropertyId(10), ChunkEncoding::FloatByteSplit, true),
                    (PropertyId(11), ChunkEncoding::DeltaIntByteSplit, true),
                    (PropertyId(12), ChunkEncoding::StringTableSplit, true),
                    (PropertyId(13), ChunkEncoding::ByteTableSplit, true),
                    (PropertyId(14), ChunkEncoding::ByteTableSplit, true),
                ]
            } else {
                [
                    (PropertyId(10), ChunkEncoding::PlainFloat, false),
                    (PropertyId(11), ChunkEncoding::BitPackedInt, false),
                    (PropertyId(12), ChunkEncoding::StringTable, false),
                    (PropertyId(13), ChunkEncoding::ByteTable, false),
                    (PropertyId(14), ChunkEncoding::ByteTable, false),
                ]
            };
            for (prop, expected_enc, expected_compressed) in expected_encodings {
                let desc = reader.directory().column(prop).unwrap();
                assert_eq!(
                    desc.encoding, expected_enc,
                    "prop={prop:?} compress={compress}"
                );
                assert_eq!(
                    desc.compressed, expected_compressed,
                    "prop={prop:?} compress={compress}"
                );
            }

            // Full column reads (including bit-exact -0.0) and byte-column reads match.
            for (prop, expected) in &value_columns {
                let actual = reader.read_column(*prop, None).unwrap();
                assert_eq!(actual.len(), expected.len());
                for (a, e) in actual.iter().zip(expected) {
                    match (a, e) {
                        (Value::Float(af), Value::Float(ef)) => {
                            assert_eq!(af.to_bits(), ef.to_bits());
                        }
                        _ => assert_eq!(a, e),
                    }
                }
            }
            assert_eq!(
                reader.read_byte_column(PropertyId(14)).unwrap(),
                residual_blobs
            );

            // Zone-map pruning still works unchanged over split-stream columns.
            assert_eq!(
                reader.prune(&ColumnPredicate::Equals {
                    property_id: PropertyId(11),
                    value: Value::Int(100),
                }),
                ColumnGroupPruneDecision::SkipChunk(ColumnGroupPruneReason::ZoneMapExcluded)
            );
            assert_eq!(
                reader.prune(&ColumnPredicate::Equals {
                    property_id: PropertyId(11),
                    value: timestamps[1].clone(),
                }),
                ColumnGroupPruneDecision::Open
            );

            // Point reads match across NULL and non-NULL rows.
            let props = [
                PropertyId(10),
                PropertyId(11),
                PropertyId(12),
                PropertyId(13),
            ];
            for row_idx in [0usize, 1, 17, 29, rows - 1] {
                let row = reader.read_row(row_idx as u32, &props).unwrap();
                for (col_idx, (_, expected)) in value_columns.iter().enumerate() {
                    match (&row[col_idx], &expected[row_idx]) {
                        (Value::Float(af), Value::Float(ef)) => {
                            assert_eq!(af.to_bits(), ef.to_bits());
                        }
                        (a, e) => assert_eq!(a, e),
                    }
                }
            }

            // Corrupting a persisted split-stream chunk fails closed.
            let original_bytes = fs::read(&path).unwrap();
            for (prop, _, _) in expected_encodings {
                let desc = reader.directory().column(prop).unwrap();
                let mut corrupted = original_bytes.clone();
                let flip_at = (desc.offset + desc.length / 2) as usize;
                corrupted[flip_at] ^= 0x5a;
                let corrupt_path = unique_path(&format!("split_corrupt_{compress}_{}", prop.0));
                fs::write(&corrupt_path, &corrupted).unwrap();
                let reopen = ColumnGroupReader::open_path(&corrupt_path).unwrap();
                let is_corrupt = if prop == PropertyId(14) {
                    matches!(
                        reopen.read_byte_column(prop),
                        Err(ColumnGroupError::Corrupt(_))
                    )
                } else {
                    matches!(
                        reopen.read_column(prop, None),
                        Err(ColumnGroupError::Corrupt(_))
                    )
                };
                assert!(is_corrupt, "expected Corrupt for prop={prop:?}");
                fs::remove_file(&corrupt_path).unwrap();
            }

            fs::remove_file(&path).unwrap();
        }
    }

    #[test]
    fn archive_compression_level_round_trips_shrinks_artifact_and_rejects_invalid_levels() {
        let rows = 512usize;
        let ids = (0..rows as u64).map(|i| i * 3 + 10).collect::<Vec<_>>();
        let topics = ["alpha", "beta", "gamma", "delta", "epsilon", "zeta"];
        let value_columns = vec![
            (
                PropertyId(20),
                (0..rows)
                    .map(|i| Value::Float(((i as f64) * 0.0125).sin() * 100.0))
                    .collect::<Vec<_>>(),
            ),
            (
                PropertyId(21),
                (0..rows)
                    .map(|i| {
                        Value::String(format!(
                            "{{\"id\":{i},\"topic\":\"{}\",\"bucket\":{},\"note\":\"immutable-column-group-archive-payload-{}\"}}",
                            topics[i % topics.len()],
                            i % 23,
                            (i * 37) % 97
                        ))
                    })
                    .collect::<Vec<_>>(),
            ),
        ];
        let byte_columns = vec![(
            PropertyId(22),
            (0..rows)
                .map(|i| {
                    if i % 13 == 0 {
                        None
                    } else {
                        Some(
                            format!(
                                "{{\"row\":{i},\"kind\":\"{}\",\"meta\":\"opaque-archive-blob-{}\"}}",
                                topics[i % topics.len()],
                                i % 29
                            )
                            .into_bytes(),
                        )
                    }
                })
                .collect::<Vec<_>>(),
        )];

        let default_path = unique_path("archive_level_default");
        let archive_path = unique_path("archive_level_12");
        let default_dir = ColumnGroupWriter::default()
            .write_with_byte_columns(
                &default_path,
                10,
                ManifestGeneration(5),
                &ids,
                &value_columns,
                &byte_columns,
            )
            .unwrap();
        let archive_dir = ColumnGroupWriter::new(ColumnGroupConfig::archive())
            .write_with_byte_columns(
                &archive_path,
                10,
                ManifestGeneration(5),
                &ids,
                &value_columns,
                &byte_columns,
            )
            .unwrap();

        let default_bytes = fs::read(&default_path).unwrap().len();
        let archive_bytes = fs::read(&archive_path).unwrap().len();
        assert!(
            archive_bytes < default_bytes,
            "archive level 12 ({archive_bytes} B) should shrink .colgrp below level 3 ({default_bytes} B)"
        );
        assert_eq!(archive_dir.row_count, default_dir.row_count);

        // Standard ColumnGroupReader opens and decodes both identically (flags=1).
        let reader = ColumnGroupReader::open_path(&archive_path).unwrap();
        assert_eq!(reader.read_ids().unwrap(), ids);
        for (prop, expected) in &value_columns {
            assert!(reader.directory().column(*prop).unwrap().compressed);
            let actual = reader.read_column(*prop, None).unwrap();
            assert_eq!(actual, *expected);
        }
        assert!(
            reader
                .directory()
                .column(PropertyId(22))
                .unwrap()
                .compressed
        );
        assert_eq!(
            reader.read_byte_column(PropertyId(22)).unwrap(),
            byte_columns[0].1
        );

        // Invalid compression levels fail closed before creating any artifact.
        let invalid_path = unique_path("archive_level_invalid");
        for invalid in [-1, 0, 20, 22] {
            let writer = ColumnGroupWriter::new(
                ColumnGroupConfig::default().with_compression_level(invalid),
            );
            assert!(matches!(
                writer.write(
                    &invalid_path,
                    11,
                    ManifestGeneration(6),
                    &ids[..2],
                    &[(PropertyId(1), vec![Value::Int(1), Value::Int(2)])],
                ),
                Err(ColumnGroupError::Unsupported(_))
            ));
            assert!(!invalid_path.exists());
        }

        fs::remove_file(&default_path).unwrap();
        fs::remove_file(&archive_path).unwrap();
    }
}
