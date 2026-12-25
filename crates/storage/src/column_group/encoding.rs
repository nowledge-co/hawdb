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

//! Physical column chunk encodings (§3.2.1).
//!
//! A chunk body is `u32 row_count | u32 value_count | validity bitmap |
//! payload`, little-endian throughout. The validity bitmap carries one bit
//! per row (set = non-null); the payload encodes exactly the non-null values
//! densely in row order. A body may additionally be zstd-compressed as a
//! whole; the compression flag travels in the chunk directory entry, not in
//! the body. Every chunk is independently decodable: no sibling chunk or
//! group state is needed beyond the encoding id and compression flag.

use super::{corrupt, unsupported, ColumnGroupError};
use crate::compression::FrameEncoder;
use hawdb_core::Value;
use std::io::{Read, Write};

/// Hard ceiling on rows in one chunk, defending decode-time allocations.
pub const MAX_CHUNK_ROWS: u32 = 1 << 24;
/// Hard ceiling on a decompressed chunk body.
pub const MAX_CHUNK_BODY_BYTES: u64 = 256 * 1024 * 1024;
/// Hard ceiling on materialized bytes (`Vec<Value>` slots + cloned/duplicated
/// per-row heap payloads) produced by any decoded `Value` chunk.
///
/// Applied uniformly across all `Value` chunk encodings (including legacy
/// `RunLength` and `Dictionary`) so no small encoded body can trigger an
/// unbounded decode allocation. Writers split large repeated-value datasets
/// across multiple bounded groups (`ColumnGroupWriter::write_split` /
/// `ShadowCheckpointBuilder`); pre-existing development artifacts containing a
/// single chunk above this ceiling fail closed as `ColumnGroupError::Corrupt`
/// (rebuilt automatically for derived shadows or via development-database
/// recreation).
pub const MAX_CHUNK_DECODED_BYTES: u64 = MAX_CHUNK_BODY_BYTES;
/// Bodies smaller than this are never worth compressing.
const MIN_COMPRESS_BYTES: usize = 64;
/// Minimum non-null values before split-stream pre-transforms are used for zstd.
const SPLIT_STREAM_MIN_VALUES: usize = 16;
/// Fixed-width (`f64`/`i64`) chunks at or below this count directly compare full
/// compressed legacy vs split chunks (`<= 4 KiB`), guaranteeing zero regression.
const SPLIT_EXACT_COMPARE_MAX_VALUES: usize = 512;
/// Contiguous windows sampled across large chunks (`4 x 128 = 512` values = `4 KiB`)
/// so local repeats/correlations are preserved at strictly O(1) probe cost.
const SPLIT_PROBE_WINDOWS: usize = 4;
const SPLIT_PROBE_WINDOW_LEN: usize = 128;
/// String/byte tables at or below this raw payload size directly compare full
/// compressed legacy vs split chunks.
const SPLIT_TABLE_EXACT_COMPARE_MAX_BYTES: usize = 8 * 1024;
/// Maximum sampled payload bytes across contiguous windows for large string/byte tables.
const SPLIT_TABLE_PROBE_MAX_BYTES: usize = 8 * 1024;
/// Skip split-stream probing for tables whose average row exceeds this size,
/// where 4-byte length metadata is negligible compared to blob bytes.
const SPLIT_TABLE_MAX_AVG_ROW_BYTES: usize = 2048;
const ZSTD_LEVEL: i32 = crate::compression::DEFAULT_COMPRESSION_LEVEL;

/// Physical encoding identifiers recorded in the group directory.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum ChunkEncoding {
    /// Fixed-width `i64` little-endian values.
    PlainInt,
    /// Fixed-width `f64` little-endian values.
    PlainFloat,
    /// One bit per non-null value.
    BoolBitmap,
    /// Scalar value table plus bit-packed `u32` codes.
    Dictionary,
    /// `(run length, scalar value)` pairs over the dense non-null values.
    RunLength,
    /// Frame-of-reference bit-packed integers.
    BitPackedInt,
    /// Cumulative `u32` offsets plus concatenated UTF-8 bytes.
    StringTable,
    /// Cumulative `u32` offsets plus concatenated opaque bytes: the
    /// byte-string analog of [`ChunkEncoding::StringTable`], carrying
    /// row-major blobs (residual property rows, label sets). Byte-table
    /// chunks encode through [`encode_byte_chunk`] and decode through
    /// [`decode_byte_chunk`]; they never travel through the `Value` codecs.
    ByteTable,
    /// Single constant scalar value shared by every non-null row.
    Const,
    /// UTF-8 strings whose distinct byte alphabet has at most 16 bytes,
    /// 4-bit nibble packed after cumulative `u32` original-byte offsets.
    HexString,
    /// Fixed-length UTF-8 strings sharing constant byte positions, storing
    /// common template bytes plus per-row differing bytes (optionally 4-bit
    /// nibble packed when the differing alphabet has at most 16 bytes).
    StringDiff,
    /// Variable-length UTF-8 strings sharing a common reference prefix,
    /// storing per-row prefix lengths and suffixes (optionally 4-bit nibble
    /// packed when the suffix alphabet has at most 16 bytes).
    StringPrefix,
    /// `f64` little-endian values transposed into 8 contiguous byte planes
    /// (OpenZL-style byte-stream split) to improve Zstd compression and decode speed.
    FloatByteSplit,
    /// `i64` values stored as zigzag-encoded wrapping deltas transposed into
    /// 8 contiguous byte planes to improve Zstd compression on monotonic or
    /// wide-range integer columns.
    DeltaIntByteSplit,
    /// UTF-8 strings stored as 4 byte-split planes of per-row `u32` lengths
    /// followed by concatenated UTF-8 bytes, keeping offset bytes out of the
    /// text stream for Zstd.
    StringTableSplit,
    /// Opaque byte blobs stored as 4 byte-split planes of per-row `u32` lengths
    /// followed by concatenated blob bytes (split-stream analog of
    /// [`ChunkEncoding::ByteTable`]).
    ByteTableSplit,
}

impl ChunkEncoding {
    // Encoding id 8 is reserved for the group id column
    // (`group::ID_CHUNK_ENCODING`), which lives in a separate directory
    // field but shares the one-byte id namespace for clarity.
    pub const fn id(self) -> u8 {
        match self {
            Self::PlainInt => 1,
            Self::PlainFloat => 2,
            Self::BoolBitmap => 3,
            Self::Dictionary => 4,
            Self::RunLength => 5,
            Self::BitPackedInt => 6,
            Self::StringTable => 7,
            Self::ByteTable => 9,
            Self::Const => 10,
            Self::HexString => 11,
            Self::StringDiff => 12,
            Self::StringPrefix => 13,
            Self::FloatByteSplit => 14,
            Self::DeltaIntByteSplit => 15,
            Self::StringTableSplit => 16,
            Self::ByteTableSplit => 17,
        }
    }

    pub fn from_id(id: u8) -> Result<Self, ColumnGroupError> {
        match id {
            1 => Ok(Self::PlainInt),
            2 => Ok(Self::PlainFloat),
            3 => Ok(Self::BoolBitmap),
            4 => Ok(Self::Dictionary),
            5 => Ok(Self::RunLength),
            6 => Ok(Self::BitPackedInt),
            7 => Ok(Self::StringTable),
            9 => Ok(Self::ByteTable),
            10 => Ok(Self::Const),
            11 => Ok(Self::HexString),
            12 => Ok(Self::StringDiff),
            13 => Ok(Self::StringPrefix),
            14 => Ok(Self::FloatByteSplit),
            15 => Ok(Self::DeltaIntByteSplit),
            16 => Ok(Self::StringTableSplit),
            17 => Ok(Self::ByteTableSplit),
            _ => Err(corrupt(format!("unknown chunk encoding id {id}"))),
        }
    }
}

/// One encoded chunk ready to be written: stored bytes plus the directory
/// facts required to decode them again.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EncodedChunk {
    pub encoding: ChunkEncoding,
    pub compressed: bool,
    pub bytes: Vec<u8>,
}

/// Encodes `values` (with `Value::Null` marking nulls) into an uncompressed
/// chunk body using one specific physical encoding.
pub fn encode_chunk_body(
    values: &[Value],
    encoding: ChunkEncoding,
) -> Result<Vec<u8>, ColumnGroupError> {
    let row_count = u32::try_from(values.len())
        .ok()
        .filter(|count| *count <= MAX_CHUNK_ROWS)
        .ok_or_else(|| {
            unsupported(format!(
                "chunk row count {} exceeds the {MAX_CHUNK_ROWS} row limit",
                values.len()
            ))
        })?;
    let dense = values
        .iter()
        .filter(|value| !matches!(value, Value::Null))
        .collect::<Vec<_>>();
    let mut total_heap_bytes = 0u64;
    for value in &dense {
        total_heap_bytes = total_heap_bytes
            .checked_add(scalar_heap_bytes(value))
            .ok_or_else(|| unsupported("chunk decoded footprint overflows".to_string()))?;
    }
    validate_writable_decoded_bytes(values.len(), total_heap_bytes, "chunk")?;
    let value_count = dense.len() as u32;
    let payload = match encoding {
        ChunkEncoding::PlainInt => encode_plain_int(&dense)?,
        ChunkEncoding::PlainFloat => encode_plain_float(&dense)?,
        ChunkEncoding::BoolBitmap => encode_bool_bitmap(&dense)?,
        ChunkEncoding::Dictionary => encode_dictionary(&dense)?,
        ChunkEncoding::RunLength => encode_run_length(&dense)?,
        ChunkEncoding::BitPackedInt => encode_bit_packed_int(&dense)?,
        ChunkEncoding::StringTable => encode_string_table(&dense)?,
        ChunkEncoding::ByteTable => encode_binary_table(&dense)?,
        ChunkEncoding::Const => encode_const(&dense)?,
        ChunkEncoding::HexString => encode_hex_string(&dense)?,
        ChunkEncoding::StringDiff => encode_string_diff(&dense)?,
        ChunkEncoding::StringPrefix => encode_string_prefix(&dense)?,
        ChunkEncoding::FloatByteSplit => encode_float_byte_split(&dense)?,
        ChunkEncoding::DeltaIntByteSplit => encode_delta_int_byte_split(&dense)?,
        ChunkEncoding::StringTableSplit => encode_string_table_split(&dense)?,
        ChunkEncoding::ByteTableSplit => encode_binary_table_split(&dense)?,
    };
    Ok(assemble_chunk_body(
        values,
        row_count,
        value_count,
        &payload,
    ))
}

fn assemble_chunk_body(
    values: &[Value],
    row_count: u32,
    value_count: u32,
    payload: &[u8],
) -> Vec<u8> {
    let mut body = Vec::with_capacity(8 + validity_bytes(row_count) + payload.len());
    body.extend(row_count.to_le_bytes());
    body.extend(value_count.to_le_bytes());
    let mut validity = vec![0u8; validity_bytes(row_count)];
    for (row, value) in values.iter().enumerate() {
        if !matches!(value, Value::Null) {
            validity[row / 8] |= 1 << (row % 8);
        }
    }
    body.extend(validity);
    body.extend(payload);
    body
}

pub(super) fn validate_compression_level(compression_level: i32) -> Result<(), ColumnGroupError> {
    crate::compression::encoder_workspace_bytes(compression_level).map_err(|error| {
        unsupported(format!(
            "unsupported column group compression level {compression_level}: {error}"
        ))
    })?;
    Ok(())
}

/// Encodes with one specific encoding and optionally compresses the body using
/// [`crate::compression::DEFAULT_COMPRESSION_LEVEL`].
pub fn encode_chunk_with(
    values: &[Value],
    encoding: ChunkEncoding,
    compress: bool,
) -> Result<EncodedChunk, ColumnGroupError> {
    encode_chunk_with_level(values, encoding, compress, ZSTD_LEVEL)
}

/// Encodes with one specific encoding and optionally compresses the body using
/// an explicit Zstd `compression_level`.
pub fn encode_chunk_with_level(
    values: &[Value],
    encoding: ChunkEncoding,
    compress: bool,
    compression_level: i32,
) -> Result<EncodedChunk, ColumnGroupError> {
    if compress {
        validate_compression_level(compression_level)?;
    }
    let body = encode_chunk_body(values, encoding)?;
    finish_chunk(encoding, body, compress, compression_level, None)
}

/// Picks the smallest valid physical encoding for `values`, optionally
/// compressing the winner (§3.5.1: encoding choice is per chunk) using
/// [`crate::compression::DEFAULT_COMPRESSION_LEVEL`].
pub fn encode_chunk_auto(
    values: &[Value],
    compress: bool,
) -> Result<EncodedChunk, ColumnGroupError> {
    encode_chunk_auto_with_level(values, compress, ZSTD_LEVEL)
}

/// Picks the smallest valid physical encoding for `values`, optionally
/// compressing the winner using an explicit Zstd `compression_level`.
pub fn encode_chunk_auto_with_level(
    values: &[Value],
    compress: bool,
    compression_level: i32,
) -> Result<EncodedChunk, ColumnGroupError> {
    encode_chunk_auto_with_encoder(values, compress, compression_level, None)
}

pub(super) fn encode_chunk_auto_with_encoder(
    values: &[Value],
    compress: bool,
    compression_level: i32,
    mut encoder: Option<&mut Option<FrameEncoder>>,
) -> Result<EncodedChunk, ColumnGroupError> {
    if compress {
        validate_compression_level(compression_level)?;
    }
    let row_count = u32::try_from(values.len())
        .ok()
        .filter(|count| *count <= MAX_CHUNK_ROWS)
        .ok_or_else(|| {
            unsupported(format!(
                "chunk row count {} exceeds the {MAX_CHUNK_ROWS} row limit",
                values.len()
            ))
        })?;
    let stats = ColumnProfile::scan(values)?;
    validate_writable_decoded_bytes(values.len(), stats.total_heap_bytes, "chunk")?;
    if stats.dense.is_empty() {
        let body = assemble_chunk_body(values, row_count, 0, &[]);
        return finish_chunk(
            ChunkEncoding::PlainInt,
            body,
            compress,
            compression_level,
            encoder,
        );
    }
    let dense = &stats.dense;
    let value_count = dense.len() as u32;
    let plan = select_plan(dense, &stats)?;

    // When zstd compression is enabled on non-trivial chunks, consider OpenZL-style
    // split-stream layouts for floats, wide/monotonic ints, string tables, and
    // binary tables. Small chunks directly compare full compressed legacy vs split
    // frames; larger chunks run a bounded O(1) multi-window probe (<= 4–8 KiB) to
    // avoid an unconditional second full compression pass while retaining the
    // compressed legacy path whenever split does not strictly win.
    let mut local_encoder: Option<FrameEncoder> = None;
    if compress && dense.len() >= SPLIT_STREAM_MIN_VALUES {
        let enc = match encoder.as_deref_mut() {
            Some(slot) => slot,
            None => &mut local_encoder,
        };
        match plan {
            SelectedPlan::Encoding(ChunkEncoding::PlainFloat) => {
                if dense.len() <= SPLIT_EXACT_COMPARE_MAX_VALUES {
                    let base_payload = encode_plain_float(dense)?;
                    let base_body =
                        assemble_chunk_body(values, row_count, value_count, &base_payload);
                    let base_chunk = finish_chunk(
                        ChunkEncoding::PlainFloat,
                        base_body,
                        true,
                        compression_level,
                        Some(enc),
                    )?;

                    let split_payload = encode_float_byte_split(dense)?;
                    let split_body =
                        assemble_chunk_body(values, row_count, value_count, &split_payload);
                    let split_chunk = finish_chunk(
                        ChunkEncoding::FloatByteSplit,
                        split_body,
                        true,
                        compression_level,
                        Some(enc),
                    )?;
                    if split_chunk.compressed && split_chunk.bytes.len() < base_chunk.bytes.len() {
                        return Ok(split_chunk);
                    }
                    return Ok(base_chunk);
                }
                if probe_float_split_wins(dense, compression_level, enc)? {
                    let split_payload = encode_float_byte_split(dense)?;
                    let split_body =
                        assemble_chunk_body(values, row_count, value_count, &split_payload);
                    let split_chunk = finish_chunk(
                        ChunkEncoding::FloatByteSplit,
                        split_body,
                        true,
                        compression_level,
                        Some(enc),
                    )?;
                    if split_chunk.compressed {
                        return Ok(split_chunk);
                    }
                }
            }
            SelectedPlan::Encoding(ChunkEncoding::StringTable) => {
                let raw_table_bytes = 4 * (dense.len() + 1) + stats.total_string_bytes;
                if raw_table_bytes <= SPLIT_TABLE_EXACT_COMPARE_MAX_BYTES {
                    let base_payload = encode_string_table(dense)?;
                    let base_body =
                        assemble_chunk_body(values, row_count, value_count, &base_payload);
                    let base_chunk = finish_chunk(
                        ChunkEncoding::StringTable,
                        base_body,
                        true,
                        compression_level,
                        Some(enc),
                    )?;

                    let split_payload = encode_string_table_split(dense)?;
                    let split_body =
                        assemble_chunk_body(values, row_count, value_count, &split_payload);
                    let split_chunk = finish_chunk(
                        ChunkEncoding::StringTableSplit,
                        split_body,
                        true,
                        compression_level,
                        Some(enc),
                    )?;
                    if split_chunk.compressed && split_chunk.bytes.len() < base_chunk.bytes.len() {
                        return Ok(split_chunk);
                    }
                    return Ok(base_chunk);
                }
                if probe_indexed_slices_split_wins(
                    dense.len(),
                    stats.total_string_bytes,
                    |i| match dense[i] {
                        Value::String(s) => s.as_bytes(),
                        _ => unreachable!("StringTable plan only holds strings"),
                    },
                    compression_level,
                    enc,
                ) {
                    let split_payload = encode_string_table_split(dense)?;
                    let split_body =
                        assemble_chunk_body(values, row_count, value_count, &split_payload);
                    let split_chunk = finish_chunk(
                        ChunkEncoding::StringTableSplit,
                        split_body,
                        true,
                        compression_level,
                        Some(enc),
                    )?;
                    if split_chunk.compressed {
                        return Ok(split_chunk);
                    }
                }
            }
            SelectedPlan::Encoding(ChunkEncoding::ByteTable) => {
                let raw_table_bytes = 4 * (dense.len() + 1) + stats.total_binary_bytes;
                if raw_table_bytes <= SPLIT_TABLE_EXACT_COMPARE_MAX_BYTES {
                    let base_payload = encode_binary_table(dense)?;
                    let base_body =
                        assemble_chunk_body(values, row_count, value_count, &base_payload);
                    let base_chunk = finish_chunk(
                        ChunkEncoding::ByteTable,
                        base_body,
                        true,
                        compression_level,
                        Some(enc),
                    )?;

                    let split_payload = encode_binary_table_split(dense)?;
                    let split_body =
                        assemble_chunk_body(values, row_count, value_count, &split_payload);
                    let split_chunk = finish_chunk(
                        ChunkEncoding::ByteTableSplit,
                        split_body,
                        true,
                        compression_level,
                        Some(enc),
                    )?;
                    if split_chunk.compressed && split_chunk.bytes.len() < base_chunk.bytes.len() {
                        return Ok(split_chunk);
                    }
                    return Ok(base_chunk);
                }
                if probe_indexed_slices_split_wins(
                    dense.len(),
                    stats.total_binary_bytes,
                    |i| match dense[i] {
                        Value::Binary(b) => b.as_slice(),
                        _ => unreachable!("ByteTable plan only holds binaries"),
                    },
                    compression_level,
                    enc,
                ) {
                    let split_payload = encode_binary_table_split(dense)?;
                    let split_body =
                        assemble_chunk_body(values, row_count, value_count, &split_payload);
                    let split_chunk = finish_chunk(
                        ChunkEncoding::ByteTableSplit,
                        split_body,
                        true,
                        compression_level,
                        Some(enc),
                    )?;
                    if split_chunk.compressed {
                        return Ok(split_chunk);
                    }
                }
            }
            SelectedPlan::Encoding(
                int_encoding @ (ChunkEncoding::PlainInt | ChunkEncoding::BitPackedInt),
            ) if stats.all_int
                && bits_for(stats.max_int.wrapping_sub(stats.min_int) as u64) >= 16 =>
            {
                let width = bits_for(stats.max_int.wrapping_sub(stats.min_int) as u64);
                let base_uncompressed_len = 8
                    + validity_bytes(row_count)
                    + match int_encoding {
                        ChunkEncoding::PlainInt => dense.len() * 8,
                        ChunkEncoding::BitPackedInt => {
                            9 + (dense.len() * usize::from(width)).div_ceil(8)
                        }
                        _ => unreachable!("matched PlainInt or BitPackedInt"),
                    };
                if dense.len() <= SPLIT_EXACT_COMPARE_MAX_VALUES {
                    let base_payload =
                        encode_selected_plan(SelectedPlan::Encoding(int_encoding), dense)?.1;
                    let base_body =
                        assemble_chunk_body(values, row_count, value_count, &base_payload);
                    let base_chunk =
                        finish_chunk(int_encoding, base_body, true, compression_level, Some(enc))?;

                    let split_payload = encode_delta_int_byte_split(dense)?;
                    let split_body =
                        assemble_chunk_body(values, row_count, value_count, &split_payload);
                    let split_chunk = finish_chunk(
                        ChunkEncoding::DeltaIntByteSplit,
                        split_body,
                        true,
                        compression_level,
                        Some(enc),
                    )?;
                    if split_chunk.compressed && split_chunk.bytes.len() < base_chunk.bytes.len() {
                        return Ok(split_chunk);
                    }
                    return Ok(base_chunk);
                }
                if probe_delta_int_split_wins(
                    dense,
                    int_encoding,
                    stats.min_int,
                    width,
                    compression_level,
                    enc,
                )? {
                    let split_payload = encode_delta_int_byte_split(dense)?;
                    let split_body =
                        assemble_chunk_body(values, row_count, value_count, &split_payload);
                    let split_chunk = finish_chunk(
                        ChunkEncoding::DeltaIntByteSplit,
                        split_body,
                        true,
                        compression_level,
                        Some(enc),
                    )?;
                    if split_chunk.compressed && split_chunk.bytes.len() < base_uncompressed_len {
                        return Ok(split_chunk);
                    }
                }
            }
            _ => {}
        }
    }

    let (encoding, payload) = encode_selected_plan(plan, dense)?;
    let body = assemble_chunk_body(values, row_count, value_count, &payload);
    let fallback_enc = match encoder {
        Some(slot) => Some(slot),
        None if local_encoder.is_some() => Some(&mut local_encoder),
        None => None,
    };
    finish_chunk(encoding, body, compress, compression_level, fallback_enc)
}

/// Decodes a stored chunk back to one `Value` per row, with `Value::Null`
/// at null positions per the validity bitmap.
pub fn decode_chunk(
    bytes: &[u8],
    encoding: ChunkEncoding,
    compressed: bool,
) -> Result<Vec<Value>, ColumnGroupError> {
    let body;
    let body = if compressed {
        body = decompress_body(bytes)?;
        body.as_slice()
    } else {
        validate_readable_chunk_body_len(bytes.len())?;
        bytes
    };
    let mut cursor = Cursor::new(body);
    let (row_count, value_count, validity) = read_chunk_prelude(&mut cursor)?;
    validate_readable_decoded_bytes(row_count, 0, "chunk")?;
    let dense = match encoding {
        ChunkEncoding::PlainInt => decode_plain_int(&mut cursor, value_count)?,
        ChunkEncoding::PlainFloat => decode_plain_float(&mut cursor, value_count)?,
        ChunkEncoding::BoolBitmap => decode_bool_bitmap(&mut cursor, value_count)?,
        ChunkEncoding::Dictionary => decode_dictionary(&mut cursor, row_count, value_count)?,
        ChunkEncoding::RunLength => decode_run_length(&mut cursor, row_count, value_count)?,
        ChunkEncoding::BitPackedInt => decode_bit_packed_int(&mut cursor, value_count)?,
        ChunkEncoding::StringTable => decode_string_table(&mut cursor, row_count, value_count)?,
        ChunkEncoding::ByteTable => decode_binary_table(&mut cursor, row_count, value_count)?,
        ChunkEncoding::Const => decode_const(&mut cursor, row_count, value_count)?,
        ChunkEncoding::HexString => decode_hex_string(&mut cursor, row_count, value_count)?,
        ChunkEncoding::StringDiff => decode_string_diff(&mut cursor, row_count, value_count)?,
        ChunkEncoding::StringPrefix => decode_string_prefix(&mut cursor, row_count, value_count)?,
        ChunkEncoding::FloatByteSplit => decode_float_byte_split(&mut cursor, value_count)?,
        ChunkEncoding::DeltaIntByteSplit => decode_delta_int_byte_split(&mut cursor, value_count)?,
        ChunkEncoding::StringTableSplit => {
            decode_string_table_split(&mut cursor, row_count, value_count)?
        }
        ChunkEncoding::ByteTableSplit => {
            decode_binary_table_split(&mut cursor, row_count, value_count)?
        }
    };
    cursor.expect_exhausted("chunk payload")?;
    debug_assert_eq!(dense.len(), value_count as usize);
    let mut dense = dense.into_iter();
    let values = (0..row_count as usize)
        .map(|row| {
            if validity[row / 8] & (1 << (row % 8)) != 0 {
                dense.next().ok_or_else(|| {
                    corrupt("chunk payload ends before its validity bitmap".to_string())
                })
            } else {
                Ok(Value::Null)
            }
        })
        .collect::<Result<Vec<_>, _>>()?;
    Ok(values)
}

fn finish_chunk(
    encoding: ChunkEncoding,
    body: Vec<u8>,
    compress: bool,
    compression_level: i32,
    encoder: Option<&mut Option<FrameEncoder>>,
) -> Result<EncodedChunk, ColumnGroupError> {
    // The limit describes the logical, uncompressed body. Enforce it before
    // compression so the writer can never publish a compact zstd frame that
    // the bounded reader must reject after decompression.
    validate_writable_chunk_body_len(body.len())?;
    // Require a meaningful compression win (>= 64 B and >= 10% reduction) so
    // incompressible or already-bitpacked chunks skip zstd decompression on read.
    if compress && body.len() >= MIN_COMPRESS_BYTES {
        let packed = compress_chunk_body(body.as_slice(), compression_level, encoder)?;
        if body.len().saturating_sub(packed.len()) >= 64
            && packed.len().saturating_mul(10) <= body.len().saturating_mul(9)
        {
            return Ok(EncodedChunk {
                encoding,
                compressed: true,
                bytes: packed,
            });
        }
    }
    Ok(EncodedChunk {
        encoding,
        compressed: false,
        bytes: body,
    })
}

fn compress_chunk_body(
    body: &[u8],
    compression_level: i32,
    encoder: Option<&mut Option<FrameEncoder>>,
) -> std::io::Result<Vec<u8>> {
    if let Some(slot) = encoder {
        if slot.is_none() {
            *slot = Some(FrameEncoder::new(compression_level)?);
        }
        let Some(frame_encoder) = slot.as_mut() else {
            unreachable!("initialized above");
        };
        let result = (|| {
            let mut writer = frame_encoder.frame(Some(body.len() as u64), Vec::new())?;
            writer.write_all(body)?;
            writer.finish()
        })();
        if result.is_err() {
            // A failed frame leaves the encoder unusable; drop it so the next
            // chunk allocates a fresh context.
            *slot = None;
        }
        return result;
    }
    crate::compression::encode_slice(body, compression_level)
}

fn chunk_body_len_u64(body_len: usize) -> u64 {
    u64::try_from(body_len).unwrap_or(u64::MAX)
}

fn validate_writable_chunk_body_len(body_len: usize) -> Result<(), ColumnGroupError> {
    let body_len = chunk_body_len_u64(body_len);
    if body_len > MAX_CHUNK_BODY_BYTES {
        return Err(unsupported(format!(
            "chunk body holds {body_len} bytes, exceeding the {MAX_CHUNK_BODY_BYTES} byte limit"
        )));
    }
    Ok(())
}

fn validate_readable_chunk_body_len(body_len: usize) -> Result<(), ColumnGroupError> {
    let body_len = chunk_body_len_u64(body_len);
    if body_len > MAX_CHUNK_BODY_BYTES {
        return Err(corrupt(format!(
            "chunk body holds {body_len} bytes, exceeding the {MAX_CHUNK_BODY_BYTES} byte limit"
        )));
    }
    Ok(())
}

pub(super) fn scalar_heap_bytes(value: &Value) -> u64 {
    match value {
        Value::String(s) => s.len() as u64,
        Value::Binary(b) => b.len() as u64,
        _ => 0,
    }
}

/// Materialized decode footprint contributed by one `Value` cell inside a
/// decoded column chunk (`size_of::<Value>()` slot plus any heap bytes cloned
/// per row).
pub fn value_decoded_footprint_bytes(value: &Value) -> u64 {
    (std::mem::size_of::<Value>() as u64).saturating_add(scalar_heap_bytes(value))
}

fn decoded_materialized_bytes(count: u32, payload_bytes: u64) -> Option<u64> {
    u64::from(count)
        .checked_mul(std::mem::size_of::<Value>() as u64)?
        .checked_add(payload_bytes)
}

pub(super) fn validate_writable_decoded_bytes(
    count: usize,
    payload_bytes: u64,
    encoding: &str,
) -> Result<(), ColumnGroupError> {
    let total = u32::try_from(count)
        .ok()
        .and_then(|c| decoded_materialized_bytes(c, payload_bytes));
    match total {
        Some(bytes) if bytes <= MAX_CHUNK_DECODED_BYTES => Ok(()),
        Some(bytes) => Err(unsupported(format!(
            "{encoding} decoded footprint {bytes} bytes exceeds the {MAX_CHUNK_DECODED_BYTES} byte limit"
        ))),
        None => Err(unsupported(format!(
            "{encoding} decoded footprint overflows the {MAX_CHUNK_DECODED_BYTES} byte limit"
        ))),
    }
}

fn validate_readable_decoded_bytes(
    count: u32,
    payload_bytes: u64,
    encoding: &str,
) -> Result<(), ColumnGroupError> {
    let total = decoded_materialized_bytes(count, payload_bytes)
        .ok_or_else(|| corrupt(format!("{encoding} decoded size overflows")))?;
    if total > MAX_CHUNK_DECODED_BYTES {
        return Err(corrupt(format!(
            "{encoding} decoded size {total} bytes exceeds the {MAX_CHUNK_DECODED_BYTES} byte limit"
        )));
    }
    Ok(())
}

/// Reads and validates the shared chunk-body prelude: row count, value
/// count, and the validity bitmap whose set bits must match the declared
/// value count.
fn read_chunk_prelude(cursor: &mut Cursor<'_>) -> Result<(u32, u32, Vec<u8>), ColumnGroupError> {
    let row_count = cursor.read_u32("chunk row count")?;
    let value_count = cursor.read_u32("chunk value count")?;
    if row_count > MAX_CHUNK_ROWS {
        return Err(corrupt(format!(
            "chunk row count {row_count} exceeds the {MAX_CHUNK_ROWS} row limit"
        )));
    }
    if value_count > row_count {
        return Err(corrupt(format!(
            "chunk value count {value_count} exceeds its row count {row_count}"
        )));
    }
    let validity = cursor
        .read_bytes(validity_bytes(row_count), "chunk validity bitmap")?
        .to_vec();
    let set_bits = validity
        .iter()
        .map(|byte| u32::from(byte.count_ones() as u8))
        .sum::<u32>();
    if set_bits != value_count {
        return Err(corrupt(format!(
            "chunk validity bitmap marks {set_bits} values but the header \
             declares {value_count}"
        )));
    }
    if row_count % 8 != 0 {
        let tail = validity[validity.len().saturating_sub(1)];
        if tail & !((1u16 << (row_count % 8)) as u8).wrapping_sub(1) != 0 {
            return Err(corrupt(
                "chunk validity bitmap sets bits beyond the row count".to_string(),
            ));
        }
    }
    Ok((row_count, value_count, validity))
}

/// Encodes a [`ChunkEncoding::ByteTable`] chunk: one optional opaque blob per
/// row (`None` = null). The body reuses the standard chunk prelude, then stores
/// `value_count + 1` cumulative `u32` offsets followed by the concatenated
/// blob bytes — the byte-string analog of the string table encoding.
///
/// Always emits [`ChunkEncoding::ByteTable`] so it pairs directly with
/// [`decode_byte_chunk`]. Use [`encode_byte_chunk_auto`] +
/// [`decode_byte_chunk_with`] to allow [`ChunkEncoding::ByteTableSplit`].
pub fn encode_byte_chunk(
    rows: &[Option<Vec<u8>>],
    compress: bool,
) -> Result<EncodedChunk, ColumnGroupError> {
    encode_byte_chunk_with_level(rows, compress, ZSTD_LEVEL)
}

/// Encodes a [`ChunkEncoding::ByteTable`] chunk with an explicit Zstd
/// `compression_level` when `compress` is `true`.
pub fn encode_byte_chunk_with_level(
    rows: &[Option<Vec<u8>>],
    compress: bool,
    compression_level: i32,
) -> Result<EncodedChunk, ColumnGroupError> {
    encode_byte_chunk_inner(rows, compress, compression_level, false, None)
}

/// Encodes an opaque byte-table chunk, selecting [`ChunkEncoding::ByteTableSplit`]
/// when zstd compression is enabled and shrinks the split-stream representation.
/// Pair with [`decode_byte_chunk_with`].
pub fn encode_byte_chunk_auto(
    rows: &[Option<Vec<u8>>],
    compress: bool,
) -> Result<EncodedChunk, ColumnGroupError> {
    encode_byte_chunk_auto_with_level(rows, compress, ZSTD_LEVEL)
}

/// Encodes an opaque byte-table chunk with an explicit Zstd `compression_level`,
/// selecting [`ChunkEncoding::ByteTableSplit`] when zstd compression is enabled
/// and shrinks the split-stream representation.
pub fn encode_byte_chunk_auto_with_level(
    rows: &[Option<Vec<u8>>],
    compress: bool,
    compression_level: i32,
) -> Result<EncodedChunk, ColumnGroupError> {
    encode_byte_chunk_auto_with_encoder(rows, compress, compression_level, None)
}

pub(super) fn encode_byte_chunk_auto_with_encoder(
    rows: &[Option<Vec<u8>>],
    compress: bool,
    compression_level: i32,
    encoder: Option<&mut Option<FrameEncoder>>,
) -> Result<EncodedChunk, ColumnGroupError> {
    encode_byte_chunk_inner(rows, compress, compression_level, true, encoder)
}

fn encode_byte_chunk_inner(
    rows: &[Option<Vec<u8>>],
    compress: bool,
    compression_level: i32,
    allow_split: bool,
    mut encoder: Option<&mut Option<FrameEncoder>>,
) -> Result<EncodedChunk, ColumnGroupError> {
    if compress {
        validate_compression_level(compression_level)?;
    }
    let row_count = u32::try_from(rows.len())
        .ok()
        .filter(|count| *count <= MAX_CHUNK_ROWS)
        .ok_or_else(|| {
            unsupported(format!(
                "chunk row count {} exceeds the {MAX_CHUNK_ROWS} row limit",
                rows.len()
            ))
        })?;
    let dense = rows.iter().flatten().collect::<Vec<_>>();
    let value_count = dense.len() as u32;
    let mut blob_bytes = 0usize;
    for blob in &dense {
        blob_bytes = blob_bytes
            .checked_add(blob.len())
            .filter(|total| u32::try_from(*total).is_ok())
            .ok_or_else(|| unsupported("byte table chunk exceeds u32 bytes".to_string()))?;
    }
    let mut validity = vec![0u8; validity_bytes(row_count)];
    for (row, blob) in rows.iter().enumerate() {
        if blob.is_some() {
            validity[row / 8] |= 1 << (row % 8);
        }
    }

    let build_plain_body = || {
        let mut body = Vec::with_capacity(8 + validity.len() + 4 * (dense.len() + 1) + blob_bytes);
        body.extend(row_count.to_le_bytes());
        body.extend(value_count.to_le_bytes());
        body.extend(&validity);
        let mut offset = 0u32;
        body.extend(offset.to_le_bytes());
        for blob in &dense {
            offset += blob.len() as u32;
            body.extend(offset.to_le_bytes());
        }
        for blob in &dense {
            body.extend_from_slice(blob);
        }
        body
    };

    let build_split_body = || {
        let count = dense.len();
        let mut split_body = Vec::with_capacity(8 + validity.len() + 4 * count + blob_bytes);
        split_body.extend(row_count.to_le_bytes());
        split_body.extend(value_count.to_le_bytes());
        split_body.extend(&validity);
        let plane_start = split_body.len();
        split_body.resize(plane_start + 4 * count, 0);
        for (i, blob) in dense.iter().enumerate() {
            let len_bytes = (blob.len() as u32).to_le_bytes();
            split_body[plane_start + i] = len_bytes[0];
            split_body[plane_start + count + i] = len_bytes[1];
            split_body[plane_start + count * 2 + i] = len_bytes[2];
            split_body[plane_start + count * 3 + i] = len_bytes[3];
        }
        for blob in &dense {
            split_body.extend_from_slice(blob);
        }
        split_body
    };

    let mut local_encoder: Option<FrameEncoder> = None;
    if allow_split && compress && dense.len() >= SPLIT_STREAM_MIN_VALUES {
        let enc = match encoder.as_deref_mut() {
            Some(slot) => slot,
            None => &mut local_encoder,
        };
        let raw_table_bytes = 4 * (dense.len() + 1) + blob_bytes;
        if raw_table_bytes <= SPLIT_TABLE_EXACT_COMPARE_MAX_BYTES {
            let base_chunk = finish_chunk(
                ChunkEncoding::ByteTable,
                build_plain_body(),
                true,
                compression_level,
                Some(enc),
            )?;
            let split_chunk = finish_chunk(
                ChunkEncoding::ByteTableSplit,
                build_split_body(),
                true,
                compression_level,
                Some(enc),
            )?;
            if split_chunk.compressed && split_chunk.bytes.len() < base_chunk.bytes.len() {
                return Ok(split_chunk);
            }
            return Ok(base_chunk);
        }
        if probe_indexed_slices_split_wins(
            dense.len(),
            blob_bytes,
            |i| dense[i].as_slice(),
            compression_level,
            enc,
        ) {
            let split_chunk = finish_chunk(
                ChunkEncoding::ByteTableSplit,
                build_split_body(),
                true,
                compression_level,
                Some(enc),
            )?;
            if split_chunk.compressed {
                return Ok(split_chunk);
            }
        }
    }

    let fallback_enc = match encoder {
        Some(slot) => Some(slot),
        None if local_encoder.is_some() => Some(&mut local_encoder),
        None => None,
    };
    finish_chunk(
        ChunkEncoding::ByteTable,
        build_plain_body(),
        compress,
        compression_level,
        fallback_enc,
    )
}

/// Decodes a [`ChunkEncoding::ByteTable`] chunk back to one optional blob per
/// row, `None` at null positions per the validity bitmap.
pub fn decode_byte_chunk(
    bytes: &[u8],
    compressed: bool,
) -> Result<Vec<Option<Vec<u8>>>, ColumnGroupError> {
    decode_byte_chunk_with(bytes, ChunkEncoding::ByteTable, compressed)
}

/// Decodes either a [`ChunkEncoding::ByteTable`] or [`ChunkEncoding::ByteTableSplit`]
/// byte-table chunk back to one optional blob per row.
pub fn decode_byte_chunk_with(
    bytes: &[u8],
    encoding: ChunkEncoding,
    compressed: bool,
) -> Result<Vec<Option<Vec<u8>>>, ColumnGroupError> {
    let body;
    let body = if compressed {
        body = decompress_body(bytes)?;
        body.as_slice()
    } else {
        validate_readable_chunk_body_len(bytes.len())?;
        bytes
    };
    let mut cursor = Cursor::new(body);
    let (row_count, value_count, validity) = read_chunk_prelude(&mut cursor)?;
    let mut dense = match encoding {
        ChunkEncoding::ByteTable => {
            let mut offsets = Vec::with_capacity(value_count as usize + 1);
            for _ in 0..=value_count {
                offsets.push(cursor.read_u32("byte table offset")?);
            }
            let total = *offsets
                .last()
                .expect("offsets holds value_count + 1 entries");
            let blob_bytes = cursor.read_bytes(total as usize, "byte table bytes")?;
            cursor.expect_exhausted("byte table chunk payload")?;
            offsets
                .windows(2)
                .map(|window| {
                    let (start, end) = (window[0] as usize, window[1] as usize);
                    if window[0] > window[1] || end > blob_bytes.len() {
                        return Err(corrupt(
                            "byte table offsets are not monotonically increasing".to_string(),
                        ));
                    }
                    Ok(blob_bytes[start..end].to_vec())
                })
                .collect::<Result<Vec<_>, _>>()?
                .into_iter()
        }
        ChunkEncoding::ByteTableSplit => {
            let count = value_count as usize;
            let len_plane_bytes = count
                .checked_mul(4)
                .ok_or_else(|| corrupt("split byte table length planes overflow".to_string()))?;
            let planes = cursor.read_bytes(len_plane_bytes, "split byte table length planes")?;
            let (p0, rest) = planes.split_at(count);
            let (p1, rest) = rest.split_at(count);
            let (p2, p3) = rest.split_at(count);
            let mut lengths = Vec::with_capacity(count);
            let mut total = 0u32;
            for i in 0..count {
                let len = u32::from_le_bytes([p0[i], p1[i], p2[i], p3[i]]);
                total = total.checked_add(len).ok_or_else(|| {
                    corrupt("split byte table total length overflows".to_string())
                })?;
                lengths.push(len as usize);
            }
            let blob_bytes = cursor.read_bytes(total as usize, "split byte table bytes")?;
            cursor.expect_exhausted("split byte table chunk payload")?;
            let mut blobs = Vec::with_capacity(count);
            let mut pos = 0usize;
            for len in lengths {
                blobs.push(blob_bytes[pos..pos + len].to_vec());
                pos += len;
            }
            blobs.into_iter()
        }
        other => {
            return Err(unsupported(format!(
                "encoding {other:?} is not a byte-table column"
            )));
        }
    };
    let rows = (0..row_count as usize)
        .map(|row| {
            if validity[row / 8] & (1 << (row % 8)) != 0 {
                dense.next().map(Some).ok_or_else(|| {
                    corrupt("byte table payload ends before its validity bitmap".to_string())
                })
            } else {
                Ok(None)
            }
        })
        .collect::<Result<Vec<_>, _>>()?;
    Ok(rows)
}

fn decompress_body(bytes: &[u8]) -> Result<Vec<u8>, ColumnGroupError> {
    let decoder = crate::compression::Decoder::new(bytes)
        .map_err(|error| corrupt(format!("chunk zstd stream is invalid: {error}")))?;
    let mut body = Vec::new();
    let read = decoder
        .take(MAX_CHUNK_BODY_BYTES + 1)
        .read_to_end(&mut body)
        .map_err(|error| corrupt(format!("chunk zstd stream is invalid: {error}")))?;
    if read as u64 > MAX_CHUNK_BODY_BYTES {
        return Err(corrupt(format!(
            "chunk decompresses beyond the {MAX_CHUNK_BODY_BYTES} byte limit"
        )));
    }
    Ok(body)
}

struct ColumnProfile<'a> {
    dense: Vec<&'a Value>,
    all_int: bool,
    all_float: bool,
    all_bool: bool,
    all_string: bool,
    all_binary: bool,
    all_equal: bool,
    min_int: i64,
    max_int: i64,
    total_string_bytes: usize,
    total_binary_bytes: usize,
    total_heap_bytes: u64,
    run_count: usize,
    run_scalar_bytes: usize,
}

impl<'a> ColumnProfile<'a> {
    fn scan(values: &'a [Value]) -> Result<Self, ColumnGroupError> {
        let mut dense = Vec::with_capacity(values.len());
        let mut all_int = true;
        let mut all_float = true;
        let mut all_bool = true;
        let mut all_string = true;
        let mut all_binary = true;
        let mut all_equal = true;
        let mut min_int = i64::MAX;
        let mut max_int = i64::MIN;
        let mut total_string_bytes = 0usize;
        let mut total_binary_bytes = 0usize;
        let mut total_heap_bytes = 0u64;
        let mut run_count = 0usize;
        let mut run_scalar_bytes = 0usize;
        let mut first: Option<&Value> = None;
        let mut previous: Option<&Value> = None;
        let mut current_run_len = 0u32;

        for value in values {
            match value {
                Value::Null => continue,
                Value::Int(v) => {
                    all_float = false;
                    all_bool = false;
                    all_string = false;
                    all_binary = false;
                    min_int = min_int.min(*v);
                    max_int = max_int.max(*v);
                }
                Value::Float(_) => {
                    all_int = false;
                    all_bool = false;
                    all_string = false;
                    all_binary = false;
                }
                Value::Bool(_) => {
                    all_int = false;
                    all_float = false;
                    all_string = false;
                    all_binary = false;
                }
                Value::String(s) => {
                    all_int = false;
                    all_float = false;
                    all_bool = false;
                    all_binary = false;
                    total_string_bytes = total_string_bytes.saturating_add(s.len());
                    total_heap_bytes =
                        total_heap_bytes
                            .checked_add(s.len() as u64)
                            .ok_or_else(|| {
                                unsupported("chunk decoded footprint overflows".to_string())
                            })?;
                }
                Value::Binary(b) => {
                    all_int = false;
                    all_float = false;
                    all_bool = false;
                    all_string = false;
                    total_binary_bytes = total_binary_bytes.saturating_add(b.len());
                    total_heap_bytes =
                        total_heap_bytes
                            .checked_add(b.len() as u64)
                            .ok_or_else(|| {
                                unsupported("chunk decoded footprint overflows".to_string())
                            })?;
                }
                Value::Uuid(_) => {
                    all_int = false;
                    all_float = false;
                    all_bool = false;
                    all_string = false;
                    all_binary = false;
                }
                // Decimal and temporal values live in the residual column: no chunk encoding or
                // zone-map format knows them, so older readers never see them here.
                Value::Decimal(_)
                | Value::Vector(_)
                | Value::List(_)
                | Value::Map(_)
                | Value::Date(_)
                | Value::LocalTime(_)
                | Value::LocalDateTime(_)
                | Value::DateTime(_)
                | Value::Duration(_) => {
                    return Err(unsupported(
                        "no physical encoding accepts this column; list and map values \
                         belong to the residual column"
                            .to_string(),
                    ));
                }
            }
            if let Some(first_value) = first {
                if all_equal && !scalar_eq_exact(first_value, value) {
                    all_equal = false;
                }
            } else {
                first = Some(value);
            }
            let same_run = previous
                .is_some_and(|prev| scalar_eq_exact(prev, value) && current_run_len < u32::MAX);
            if same_run {
                current_run_len += 1;
            } else {
                run_count += 1;
                run_scalar_bytes = run_scalar_bytes.saturating_add(scalar_encoded_len(value)?);
                current_run_len = 1;
                previous = Some(value);
            }
            dense.push(value);
        }

        Ok(Self {
            dense,
            all_int,
            all_float,
            all_bool,
            all_string,
            all_binary,
            all_equal,
            min_int,
            max_int,
            total_string_bytes,
            total_binary_bytes,
            total_heap_bytes,
            run_count,
            run_scalar_bytes,
        })
    }
}

enum SelectedPlan {
    Encoding(ChunkEncoding),
    Dictionary(DictPlan),
    HexString(HexStringPlan),
    StringDiff(StringDiffPlan),
    StringPrefix(StringPrefixPlan),
}

fn select_plan(
    dense: &[&Value],
    stats: &ColumnProfile<'_>,
) -> Result<SelectedPlan, ColumnGroupError> {
    let mut best_size = usize::MAX;
    let mut best_plan: Option<SelectedPlan> = None;

    // 1. Const is optimal whenever all non-null values are identical.
    if stats.all_equal {
        let const_size = scalar_encoded_len(dense[0])?;
        best_size = const_size;
        best_plan = Some(SelectedPlan::Encoding(ChunkEncoding::Const));
    }

    // 2. Typed direct codecs (O(1) analytical size).
    if stats.all_int {
        let plain_size = dense.len() * 8;
        if plain_size < best_size {
            best_size = plain_size;
            best_plan = Some(SelectedPlan::Encoding(ChunkEncoding::PlainInt));
        }
        let width = bits_for(stats.max_int.wrapping_sub(stats.min_int) as u64);
        let bit_packed_size = 9 + (dense.len() * usize::from(width)).div_ceil(8);
        if bit_packed_size < best_size {
            best_size = bit_packed_size;
            best_plan = Some(SelectedPlan::Encoding(ChunkEncoding::BitPackedInt));
        }
    }
    if stats.all_float {
        let plain_size = dense.len() * 8;
        if plain_size < best_size {
            best_size = plain_size;
            best_plan = Some(SelectedPlan::Encoding(ChunkEncoding::PlainFloat));
        }
    }
    if stats.all_bool {
        let bool_size = dense.len().div_ceil(8);
        if bool_size < best_size {
            best_size = bool_size;
            best_plan = Some(SelectedPlan::Encoding(ChunkEncoding::BoolBitmap));
        }
    }
    if stats.all_string && u32::try_from(stats.total_string_bytes).is_ok() {
        let str_size = 4 * (dense.len() + 1) + stats.total_string_bytes;
        if str_size < best_size {
            best_size = str_size;
            best_plan = Some(SelectedPlan::Encoding(ChunkEncoding::StringTable));
        }
    }
    if stats.all_binary && u32::try_from(stats.total_binary_bytes).is_ok() {
        let bin_size = 4 * (dense.len() + 1) + stats.total_binary_bytes;
        if bin_size < best_size {
            best_size = bin_size;
            best_plan = Some(SelectedPlan::Encoding(ChunkEncoding::ByteTable));
        }
    }

    // 3. Run-length (O(1) analytical size from scan pass).
    if u32::try_from(stats.run_count).is_ok() {
        let rle_size = 4 + stats.run_count * 4 + stats.run_scalar_bytes;
        if rle_size < best_size {
            best_size = rle_size;
            best_plan = Some(SelectedPlan::Encoding(ChunkEncoding::RunLength));
        }
    }

    // 4. Specialized UTF-8 string encodings: HexString, StringDiff, StringPrefix.
    //    Evaluate these lightweight linear-scan codecs before dictionary interning
    //    so `best_size` tightens first and high-cardinality string columns abort
    //    dictionary probing early without interning every row.
    if stats.all_string && !stats.all_equal {
        let hex_min_size = 1 + 1 + 4 * (dense.len() + 1) + stats.total_string_bytes.div_ceil(2);
        if hex_min_size < best_size
            && let Some(hex_plan) = HexStringPlan::build(dense)?
            && hex_plan.payload_len() < best_size
        {
            best_size = hex_plan.payload_len();
            best_plan = Some(SelectedPlan::HexString(hex_plan));
        }
        if let Some(diff_plan) = StringDiffPlan::build(dense)
            && diff_plan.payload_len() < best_size
        {
            best_size = diff_plan.payload_len();
            best_plan = Some(SelectedPlan::StringDiff(diff_plan));
        }
        if let Some(prefix_plan) = StringPrefixPlan::build(dense)?
            && prefix_plan.payload_len() < best_size
        {
            best_size = prefix_plan.payload_len();
            best_plan = Some(SelectedPlan::StringPrefix(prefix_plan));
        }
    }

    // 5. Dictionary: skip building when best_size already beats minimum
    //    possible dictionary overhead, and early-abort as soon as the exact
    //    monotonically growing lower bound reaches best_size.
    if best_size > 5
        && !stats.all_equal
        && let Some(dict_plan) = DictPlan::build_bounded(dense, best_size)?
    {
        let dict_size = dict_plan.payload_len();
        if dict_size < best_size {
            best_plan = Some(SelectedPlan::Dictionary(dict_plan));
        }
    }

    best_plan.ok_or_else(|| {
        unsupported(
            "no physical encoding accepts this column; list and map values \
             belong to the residual column"
                .to_string(),
        )
    })
}

fn encode_selected_plan(
    plan: SelectedPlan,
    dense: &[&Value],
) -> Result<(ChunkEncoding, Vec<u8>), ColumnGroupError> {
    match plan {
        SelectedPlan::Encoding(encoding) => {
            let payload = match encoding {
                ChunkEncoding::PlainInt => encode_plain_int(dense)?,
                ChunkEncoding::PlainFloat => encode_plain_float(dense)?,
                ChunkEncoding::BoolBitmap => encode_bool_bitmap(dense)?,
                ChunkEncoding::Dictionary => encode_dictionary(dense)?,
                ChunkEncoding::RunLength => encode_run_length(dense)?,
                ChunkEncoding::BitPackedInt => encode_bit_packed_int(dense)?,
                ChunkEncoding::StringTable => encode_string_table(dense)?,
                ChunkEncoding::ByteTable => encode_binary_table(dense)?,
                ChunkEncoding::Const => encode_const(dense)?,
                ChunkEncoding::HexString => encode_hex_string(dense)?,
                ChunkEncoding::StringDiff => encode_string_diff(dense)?,
                ChunkEncoding::StringPrefix => encode_string_prefix(dense)?,
                ChunkEncoding::FloatByteSplit => encode_float_byte_split(dense)?,
                ChunkEncoding::DeltaIntByteSplit => encode_delta_int_byte_split(dense)?,
                ChunkEncoding::StringTableSplit => encode_string_table_split(dense)?,
                ChunkEncoding::ByteTableSplit => encode_binary_table_split(dense)?,
            };
            Ok((encoding, payload))
        }
        SelectedPlan::Dictionary(plan) => Ok((ChunkEncoding::Dictionary, plan.encode()?)),
        SelectedPlan::HexString(plan) => Ok((ChunkEncoding::HexString, plan.encode(dense))),
        SelectedPlan::StringDiff(plan) => Ok((ChunkEncoding::StringDiff, plan.encode(dense))),
        SelectedPlan::StringPrefix(plan) => Ok((ChunkEncoding::StringPrefix, plan.encode(dense))),
    }
}

fn scalar_eq_exact(left: &Value, right: &Value) -> bool {
    match (left, right) {
        (Value::Bool(a), Value::Bool(b)) => a == b,
        (Value::Int(a), Value::Int(b)) => a == b,
        (Value::Float(a), Value::Float(b)) => a.to_bits() == b.to_bits(),
        (Value::String(a), Value::String(b)) => a == b,
        (Value::Binary(a), Value::Binary(b)) => a == b,
        (Value::Uuid(a), Value::Uuid(b)) => a == b,
        _ => false,
    }
}

fn scalar_encoded_len(value: &Value) -> Result<usize, ColumnGroupError> {
    match value {
        Value::Bool(_) => Ok(2),
        Value::Int(_) | Value::Float(_) => Ok(9),
        Value::String(s) => {
            let _ = u32::try_from(s.len())
                .map_err(|_| unsupported("scalar string exceeds u32 bytes".to_string()))?;
            Ok(5 + s.len())
        }
        Value::Binary(b) => {
            let _ = u32::try_from(b.len())
                .map_err(|_| unsupported("scalar binary exceeds u32 bytes".to_string()))?;
            Ok(5 + b.len())
        }
        Value::Uuid(_) => Ok(17),
        other => Err(unsupported(format!(
            "scalar encoding cannot hold {other:?}"
        ))),
    }
}

fn validity_bytes(row_count: u32) -> usize {
    (row_count as usize).div_ceil(8)
}

// --- typed payload codecs ---------------------------------------------------

fn expect_int(value: &Value) -> Result<i64, ColumnGroupError> {
    match value {
        Value::Int(value) => Ok(*value),
        other => Err(unsupported(format!(
            "integer chunk encoding cannot hold {other:?}"
        ))),
    }
}

fn encode_plain_int(dense: &[&Value]) -> Result<Vec<u8>, ColumnGroupError> {
    let mut payload = Vec::with_capacity(dense.len() * 8);
    for value in dense {
        payload.extend(expect_int(value)?.to_le_bytes());
    }
    Ok(payload)
}

fn decode_plain_int(cursor: &mut Cursor<'_>, count: u32) -> Result<Vec<Value>, ColumnGroupError> {
    (0..count)
        .map(|_| cursor.read_i64("plain int value").map(Value::Int))
        .collect()
}

fn encode_plain_float(dense: &[&Value]) -> Result<Vec<u8>, ColumnGroupError> {
    let mut payload = Vec::with_capacity(dense.len() * 8);
    for value in dense {
        match value {
            Value::Float(value) => payload.extend(value.to_le_bytes()),
            other => {
                return Err(unsupported(format!(
                    "float chunk encoding cannot hold {other:?}"
                )))
            }
        }
    }
    Ok(payload)
}

fn decode_plain_float(cursor: &mut Cursor<'_>, count: u32) -> Result<Vec<Value>, ColumnGroupError> {
    (0..count)
        .map(|_| {
            cursor
                .read_u64("plain float value")
                .map(|bits| Value::Float(f64::from_bits(bits)))
        })
        .collect()
}

fn encode_bool_bitmap(dense: &[&Value]) -> Result<Vec<u8>, ColumnGroupError> {
    let mut payload = vec![0u8; dense.len().div_ceil(8)];
    for (index, value) in dense.iter().enumerate() {
        match value {
            Value::Bool(value) => {
                if *value {
                    payload[index / 8] |= 1 << (index % 8);
                }
            }
            other => {
                return Err(unsupported(format!(
                    "bool chunk encoding cannot hold {other:?}"
                )))
            }
        }
    }
    Ok(payload)
}

fn decode_bool_bitmap(cursor: &mut Cursor<'_>, count: u32) -> Result<Vec<Value>, ColumnGroupError> {
    let bytes = cursor.read_bytes((count as usize).div_ceil(8), "bool bitmap payload")?;
    Ok((0..count as usize)
        .map(|index| Value::Bool(bytes[index / 8] & (1 << (index % 8)) != 0))
        .collect())
}

#[inline]
fn hash_scalar_bytes(bytes: &[u8]) -> u64 {
    let mut hash = 0xcbf2_9ce4_8422_2325u64;
    for &b in bytes {
        hash ^= u64::from(b);
        hash = hash.wrapping_mul(0x1000_0000_01b3);
    }
    hash
}

struct DictPlan {
    slab: Vec<u8>,
    entries: Vec<(usize, usize)>,
    raw_codes: Vec<u32>,
}

impl DictPlan {
    fn build(dense: &[&Value]) -> Result<Self, ColumnGroupError> {
        Self::build_bounded(dense, usize::MAX)?
            .ok_or_else(|| unsupported("dictionary plan exceeded budget".to_string()))
    }

    /// Interns distinct encoded scalars into a contiguous byte slab indexed by
    /// an open-addressed table (zero per-entry `Vec<u8>` allocations). Returns
    /// `Ok(None)` as soon as the exact monotonically non-decreasing lower bound
    /// on the final payload length reaches `max_payload_len`.
    fn build_bounded(
        dense: &[&Value],
        max_payload_len: usize,
    ) -> Result<Option<Self>, ColumnGroupError> {
        const EMPTY_SLOT: u32 = u32::MAX;
        let mut slab = Vec::new();
        let mut entries: Vec<(usize, usize)> = Vec::new();
        let mut entry_hashes: Vec<u64> = Vec::new();
        let mut raw_codes = Vec::with_capacity(dense.len().min(512));
        let mut slots = vec![EMPTY_SLOT; 64];
        let mut scratch = Vec::new();

        for value in dense {
            scratch.clear();
            encode_scalar(value, &mut scratch)?;
            let hash = hash_scalar_bytes(&scratch);
            let mask = slots.len() - 1;
            let mut slot_idx = (hash as usize) & mask;
            let mut found = None;
            loop {
                let existing = slots[slot_idx];
                if existing == EMPTY_SLOT {
                    break;
                }
                let idx = existing as usize;
                if entry_hashes[idx] == hash {
                    let (start, end) = entries[idx];
                    if &slab[start..end] == scratch.as_slice() {
                        found = Some(existing);
                        break;
                    }
                }
                slot_idx = (slot_idx + 1) & mask;
            }
            if let Some(code) = found {
                raw_codes.push(code);
            } else {
                let code = u32::try_from(entries.len())
                    .ok()
                    .filter(|&c| c != EMPTY_SLOT)
                    .ok_or_else(|| {
                        unsupported("dictionary table exceeds u32 entries".to_string())
                    })?;
                let start = slab.len();
                slab.extend_from_slice(&scratch);
                entries.push((start, slab.len()));
                entry_hashes.push(hash);
                let width = bits_for(entries.len().saturating_sub(1) as u64);
                let min_payload_len = 4usize
                    .saturating_add(slab.len())
                    .saturating_add(1)
                    .saturating_add((dense.len().saturating_mul(usize::from(width))).div_ceil(8));
                if min_payload_len >= max_payload_len {
                    return Ok(None);
                }
                slots[slot_idx] = code;
                if entries.len() * 2 >= slots.len() {
                    let new_cap = slots.len() * 2;
                    let new_mask = new_cap - 1;
                    let mut new_slots = vec![EMPTY_SLOT; new_cap];
                    for (idx, &entry_hash) in entry_hashes.iter().enumerate() {
                        let mut pos = (entry_hash as usize) & new_mask;
                        while new_slots[pos] != EMPTY_SLOT {
                            pos = (pos + 1) & new_mask;
                        }
                        new_slots[pos] = idx as u32;
                    }
                    slots = new_slots;
                }
                raw_codes.push(code);
            }
        }
        Ok(Some(Self {
            slab,
            entries,
            raw_codes,
        }))
    }

    fn payload_len(&self) -> usize {
        let width = bits_for(self.entries.len().saturating_sub(1) as u64);
        let packed_bytes = (self.raw_codes.len() * usize::from(width)).div_ceil(8);
        4 + self.slab.len() + 1 + packed_bytes
    }

    fn encode(self) -> Result<Vec<u8>, ColumnGroupError> {
        let table_len = u32::try_from(self.entries.len())
            .map_err(|_| unsupported("dictionary table exceeds u32 entries".to_string()))?;
        // Sort only the distinct entries by encoded bytes so the wire layout
        // stays deterministic while avoiding O(N) clones and binary searches.
        let mut order: Vec<usize> = (0..self.entries.len()).collect();
        order.sort_unstable_by(|&a, &b| {
            let (sa, ea) = self.entries[a];
            let (sb, eb) = self.entries[b];
            self.slab[sa..ea].cmp(&self.slab[sb..eb])
        });
        let mut remap = vec![0u64; self.entries.len()];
        for (sorted_code, &original_idx) in order.iter().enumerate() {
            remap[original_idx] = sorted_code as u64;
        }
        let codes = self
            .raw_codes
            .iter()
            .map(|&raw| remap[raw as usize])
            .collect::<Vec<_>>();
        let width = bits_for(u64::from(table_len.saturating_sub(1)));
        let packed = pack_values(&codes, width);
        let mut payload = Vec::with_capacity(4 + self.slab.len() + 1 + packed.len());
        payload.extend(table_len.to_le_bytes());
        for &original_idx in &order {
            let (start, end) = self.entries[original_idx];
            payload.extend_from_slice(&self.slab[start..end]);
        }
        payload.push(width);
        payload.extend_from_slice(&packed);
        Ok(payload)
    }
}

fn encode_dictionary(dense: &[&Value]) -> Result<Vec<u8>, ColumnGroupError> {
    DictPlan::build(dense)?.encode()
}

fn decode_dictionary(
    cursor: &mut Cursor<'_>,
    row_count: u32,
    count: u32,
) -> Result<Vec<Value>, ColumnGroupError> {
    let table_len = cursor.read_u32("dictionary table length")?;
    if table_len > count && !(count == 0 && table_len == 0) {
        return Err(corrupt(format!(
            "dictionary table holds {table_len} entries for {count} values"
        )));
    }
    let table = (0..table_len)
        .map(|_| decode_scalar(cursor))
        .collect::<Result<Vec<_>, _>>()?;
    let width = cursor.read_u8("dictionary code width")?;
    let codes = unpack_values(cursor, width, count as usize, "dictionary codes")?;
    let mut total_payload = 0u64;
    for &code in &codes {
        let entry = usize::try_from(code)
            .ok()
            .and_then(|idx| table.get(idx))
            .ok_or_else(|| corrupt(format!("dictionary code {code} is out of range")))?;
        total_payload = total_payload
            .checked_add(scalar_heap_bytes(entry))
            .ok_or_else(|| corrupt("dictionary decoded size overflows".to_string()))?;
    }
    validate_readable_decoded_bytes(row_count, total_payload, "dictionary")?;
    let mut out = Vec::with_capacity(codes.len());
    for code in codes {
        let entry = &table[code as usize];
        out.push(entry.clone());
    }
    Ok(out)
}

fn encode_run_length(dense: &[&Value]) -> Result<Vec<u8>, ColumnGroupError> {
    let mut payload = Vec::new();
    payload.extend(0u32.to_le_bytes());
    let mut run_count = 0u32;
    let mut index = 0usize;
    while index < dense.len() {
        let value = dense[index];
        let mut length = 1u32;
        while index + (length as usize) < dense.len()
            && length < u32::MAX
            && scalar_eq_exact(value, dense[index + (length as usize)])
        {
            length += 1;
        }
        run_count = run_count
            .checked_add(1)
            .ok_or_else(|| unsupported("run-length chunk exceeds u32 runs".to_string()))?;
        payload.extend(length.to_le_bytes());
        encode_scalar(value, &mut payload)?;
        index += length as usize;
    }
    payload[0..4].copy_from_slice(&run_count.to_le_bytes());
    Ok(payload)
}

fn decode_run_length(
    cursor: &mut Cursor<'_>,
    row_count: u32,
    count: u32,
) -> Result<Vec<Value>, ColumnGroupError> {
    let run_count = cursor.read_u32("run-length run count")?;
    if run_count > count {
        return Err(corrupt(format!(
            "run-length chunk declares {run_count} runs for {count} values"
        )));
    }
    let mut values = Vec::with_capacity(count as usize);
    let mut decoded_payload = 0u64;
    for _ in 0..run_count {
        let length = cursor.read_u32("run length")?;
        let value = decode_scalar(cursor)?;
        if length == 0 {
            return Err(corrupt(
                "run-length chunk contains an empty run".to_string(),
            ));
        }
        if values.len() + length as usize > count as usize {
            return Err(corrupt(format!(
                "run-length chunk overflows its declared {count} values"
            )));
        }
        let run_payload = u64::from(length)
            .checked_mul(scalar_heap_bytes(&value))
            .ok_or_else(|| corrupt("run-length decoded size overflows".to_string()))?;
        decoded_payload = decoded_payload
            .checked_add(run_payload)
            .ok_or_else(|| corrupt("run-length decoded size overflows".to_string()))?;
        validate_readable_decoded_bytes(row_count, decoded_payload, "run-length")?;
        values.extend(std::iter::repeat_n(value, length as usize));
    }
    if values.len() != count as usize {
        return Err(corrupt(format!(
            "run-length chunk decodes {} of {count} declared values",
            values.len()
        )));
    }
    Ok(values)
}

fn encode_bit_packed_int(dense: &[&Value]) -> Result<Vec<u8>, ColumnGroupError> {
    let mut min = i64::MAX;
    let mut max = i64::MIN;
    let mut ints = Vec::with_capacity(dense.len());
    for value in dense {
        let value = expect_int(value)?;
        min = min.min(value);
        max = max.max(value);
        ints.push(value);
    }
    if ints.is_empty() {
        min = 0;
        max = 0;
    }
    // The i64 range always fits u64, so wrapping subtraction is exact.
    let width = bits_for(max.wrapping_sub(min) as u64);
    let deltas = ints
        .iter()
        .map(|value| value.wrapping_sub(min) as u64)
        .collect::<Vec<_>>();
    let mut payload = Vec::new();
    payload.extend(min.to_le_bytes());
    payload.push(width);
    payload.extend(pack_values(&deltas, width));
    Ok(payload)
}

fn decode_bit_packed_int(
    cursor: &mut Cursor<'_>,
    count: u32,
) -> Result<Vec<Value>, ColumnGroupError> {
    let min = cursor.read_i64("bit-packed frame of reference")?;
    let width = cursor.read_u8("bit-packed width")?;
    let deltas = unpack_values(cursor, width, count as usize, "bit-packed values")?;
    deltas
        .into_iter()
        .map(|delta| {
            let value = min.wrapping_add_unsigned(delta);
            if value < min {
                return Err(corrupt(
                    "bit-packed value overflows the i64 range".to_string(),
                ));
            }
            Ok(Value::Int(value))
        })
        .collect()
}

fn encode_string_table(dense: &[&Value]) -> Result<Vec<u8>, ColumnGroupError> {
    let mut offsets = Vec::with_capacity(dense.len() + 1);
    let mut bytes: Vec<u8> = Vec::new();
    offsets.push(0u32);
    for value in dense {
        match value {
            Value::String(value) => {
                bytes.extend(value.as_bytes());
                let end = u32::try_from(bytes.len())
                    .map_err(|_| unsupported("string table chunk exceeds u32 bytes".to_string()))?;
                offsets.push(end);
            }
            other => {
                return Err(unsupported(format!(
                    "string table encoding cannot hold {other:?}"
                )))
            }
        }
    }
    let mut payload = Vec::with_capacity(4 * offsets.len() + bytes.len());
    for offset in offsets {
        payload.extend(offset.to_le_bytes());
    }
    payload.extend(bytes);
    Ok(payload)
}

fn decode_string_table(
    cursor: &mut Cursor<'_>,
    row_count: u32,
    count: u32,
) -> Result<Vec<Value>, ColumnGroupError> {
    let mut offsets = Vec::with_capacity(count as usize + 1);
    for _ in 0..=count {
        offsets.push(cursor.read_u32("string table offset")?);
    }
    let total = *offsets.last().expect("offsets holds count + 1 entries");
    validate_readable_decoded_bytes(row_count, u64::from(total), "string table")?;
    let bytes = cursor.read_bytes(total as usize, "string table bytes")?;
    offsets
        .windows(2)
        .map(|window| {
            let (start, end) = (window[0] as usize, window[1] as usize);
            if window[0] > window[1] || end > bytes.len() {
                return Err(corrupt(
                    "string table offsets are not monotonically increasing".to_string(),
                ));
            }
            String::from_utf8(bytes[start..end].to_vec())
                .map(Value::String)
                .map_err(|_| corrupt("string table bytes are not valid UTF-8".to_string()))
        })
        .collect()
}

fn encode_binary_table(dense: &[&Value]) -> Result<Vec<u8>, ColumnGroupError> {
    let mut offsets = Vec::with_capacity(dense.len() + 1);
    let mut bytes: Vec<u8> = Vec::new();
    offsets.push(0u32);
    for value in dense {
        let Value::Binary(value) = value else {
            return Err(unsupported(format!(
                "byte table encoding cannot hold {value:?}"
            )));
        };
        bytes.extend(value.as_slice());
        offsets.push(
            u32::try_from(bytes.len())
                .map_err(|_| unsupported("byte table chunk exceeds u32 bytes".to_string()))?,
        );
    }
    let mut payload = Vec::with_capacity(4 * offsets.len() + bytes.len());
    for offset in offsets {
        payload.extend(offset.to_le_bytes());
    }
    payload.extend(bytes);
    Ok(payload)
}

fn decode_binary_table(
    cursor: &mut Cursor<'_>,
    row_count: u32,
    count: u32,
) -> Result<Vec<Value>, ColumnGroupError> {
    let mut offsets = Vec::with_capacity(count as usize + 1);
    for _ in 0..=count {
        offsets.push(cursor.read_u32("byte table offset")?);
    }
    let total = *offsets.last().expect("offsets holds count + 1 entries");
    validate_readable_decoded_bytes(row_count, u64::from(total), "byte table")?;
    let bytes = cursor.read_bytes(total as usize, "byte table bytes")?;
    offsets
        .windows(2)
        .map(|window| {
            let (start, end) = (window[0] as usize, window[1] as usize);
            if window[0] > window[1] || end > bytes.len() {
                return Err(corrupt(
                    "byte table offsets are not monotonically increasing".to_string(),
                ));
            }
            Ok(Value::Binary(bytes[start..end].to_vec()))
        })
        .collect()
}

// --- OpenZL-style split-stream codecs for zstd-3 ----------------------------

fn sample_window_ranges(len: usize) -> [(usize, usize); SPLIT_PROBE_WINDOWS] {
    debug_assert!(len > SPLIT_PROBE_WINDOWS * SPLIT_PROBE_WINDOW_LEN);
    let span = len - SPLIT_PROBE_WINDOW_LEN;
    let stride = span / (SPLIT_PROBE_WINDOWS - 1);
    [
        (0, SPLIT_PROBE_WINDOW_LEN),
        (stride, stride + SPLIT_PROBE_WINDOW_LEN),
        (stride * 2, stride * 2 + SPLIT_PROBE_WINDOW_LEN),
        (span, len),
    ]
}

fn probe_float_split_wins(
    dense: &[&Value],
    compression_level: i32,
    encoder: &mut Option<FrameEncoder>,
) -> Result<bool, ColumnGroupError> {
    let sample_count = SPLIT_PROBE_WINDOWS * SPLIT_PROBE_WINDOW_LEN;
    let mut plain_sample = Vec::with_capacity(sample_count * 8);
    let mut split_sample = vec![0u8; sample_count * 8];
    let mut out_idx = 0usize;
    for (start, end) in sample_window_ranges(dense.len()) {
        for value in &dense[start..end] {
            let Value::Float(v) = value else {
                return Err(unsupported(format!(
                    "float byte-split encoding cannot hold {value:?}"
                )));
            };
            let bytes = v.to_le_bytes();
            plain_sample.extend_from_slice(&bytes);
            for (plane, &byte) in bytes.iter().enumerate() {
                split_sample[plane * sample_count + out_idx] = byte;
            }
            out_idx += 1;
        }
    }
    let Ok(plain_z) = compress_chunk_body(&plain_sample, compression_level, Some(encoder)) else {
        return Ok(false);
    };
    let Ok(split_z) = compress_chunk_body(&split_sample, compression_level, Some(encoder)) else {
        return Ok(false);
    };
    let best_plain = plain_sample.len().min(plain_z.len());
    Ok(split_z.len() < best_plain
        && best_plain.saturating_sub(split_z.len()) >= 32
        && split_z.len().saturating_mul(100) <= best_plain.saturating_mul(98)
        && split_z.len().saturating_mul(100) <= split_sample.len().saturating_mul(95))
}

fn probe_delta_int_split_wins(
    dense: &[&Value],
    int_encoding: ChunkEncoding,
    min_int: i64,
    width: u8,
    compression_level: i32,
    encoder: &mut Option<FrameEncoder>,
) -> Result<bool, ColumnGroupError> {
    let sample_count = SPLIT_PROBE_WINDOWS * SPLIT_PROBE_WINDOW_LEN;
    let mut ints = Vec::with_capacity(sample_count);
    let mut split_sample = vec![0u8; sample_count * 8];
    let mut out_idx = 0usize;
    for (start, end) in sample_window_ranges(dense.len()) {
        let mut prev = 0i64;
        for value in &dense[start..end] {
            let cur = expect_int(value)?;
            ints.push(cur);
            let encoded = zigzag_encode_i64(cur.wrapping_sub(prev)).to_le_bytes();
            prev = cur;
            for (plane, &byte) in encoded.iter().enumerate() {
                split_sample[plane * sample_count + out_idx] = byte;
            }
            out_idx += 1;
        }
    }
    let base_sample = match int_encoding {
        ChunkEncoding::PlainInt => {
            let mut buf = Vec::with_capacity(sample_count * 8);
            for &v in &ints {
                buf.extend_from_slice(&v.to_le_bytes());
            }
            buf
        }
        ChunkEncoding::BitPackedInt => {
            let deltas = ints
                .iter()
                .map(|value| value.wrapping_sub(min_int) as u64)
                .collect::<Vec<_>>();
            let mut buf = Vec::with_capacity(9 + (sample_count * usize::from(width)).div_ceil(8));
            buf.extend_from_slice(&min_int.to_le_bytes());
            buf.push(width);
            buf.extend(pack_values(&deltas, width));
            buf
        }
        _ => unreachable!("probe_delta_int_split_wins only accepts PlainInt or BitPackedInt"),
    };
    let Ok(base_z) = compress_chunk_body(&base_sample, compression_level, Some(encoder)) else {
        return Ok(false);
    };
    let Ok(split_z) = compress_chunk_body(&split_sample, compression_level, Some(encoder)) else {
        return Ok(false);
    };
    let best_base = base_sample.len().min(base_z.len());
    Ok(split_z.len() < best_base
        && best_base.saturating_sub(split_z.len()) >= 32
        && split_z.len().saturating_mul(100) <= best_base.saturating_mul(98)
        && split_z.len().saturating_mul(100) <= split_sample.len().saturating_mul(95))
}

fn probe_indexed_slices_split_wins<'a, F>(
    count: usize,
    total_bytes: usize,
    slice_at: F,
    compression_level: i32,
    encoder: &mut Option<FrameEncoder>,
) -> bool
where
    F: Fn(usize) -> &'a [u8],
{
    if count < SPLIT_STREAM_MIN_VALUES || total_bytes / count > SPLIT_TABLE_MAX_AVG_ROW_BYTES {
        return false;
    }
    let per_window_max_rows = (count / SPLIT_PROBE_WINDOWS).min(SPLIT_PROBE_WINDOW_LEN);
    if per_window_max_rows < 4 {
        return false;
    }
    let per_window_byte_cap = SPLIT_TABLE_PROBE_MAX_BYTES / SPLIT_PROBE_WINDOWS;
    let total_byte_cap = SPLIT_TABLE_PROBE_MAX_BYTES * 2;
    let stride = (count - per_window_max_rows) / (SPLIT_PROBE_WINDOWS - 1);

    let mut sampled: Vec<&'a [u8]> = Vec::with_capacity(per_window_max_rows * SPLIT_PROBE_WINDOWS);
    let mut sampled_bytes = 0usize;
    for w in 0..SPLIT_PROBE_WINDOWS {
        let start = if w + 1 == SPLIT_PROBE_WINDOWS {
            count - per_window_max_rows
        } else {
            w * stride
        };
        let end = start + per_window_max_rows;
        let mut win_rows = 0usize;
        let mut win_bytes = 0usize;
        for idx in start..end {
            let slice = slice_at(idx);
            if sampled_bytes.saturating_add(slice.len()) > total_byte_cap {
                break;
            }
            sampled.push(slice);
            sampled_bytes += slice.len();
            win_rows += 1;
            win_bytes += slice.len();
            if win_bytes >= per_window_byte_cap && win_rows >= 4 {
                break;
            }
        }
    }
    let sample_count = sampled.len();
    if sample_count < SPLIT_STREAM_MIN_VALUES {
        return false;
    }

    let mut base_sample = Vec::with_capacity(4 * (sample_count + 1) + sampled_bytes);
    let mut offset = 0u32;
    base_sample.extend_from_slice(&offset.to_le_bytes());
    for slice in &sampled {
        offset += slice.len() as u32;
        base_sample.extend_from_slice(&offset.to_le_bytes());
    }
    for slice in &sampled {
        base_sample.extend_from_slice(slice);
    }

    let plane_bytes = sample_count * 4;
    let mut split_sample = Vec::with_capacity(plane_bytes + sampled_bytes);
    split_sample.resize(plane_bytes, 0);
    for (i, slice) in sampled.iter().enumerate() {
        let len_bytes = (slice.len() as u32).to_le_bytes();
        split_sample[i] = len_bytes[0];
        split_sample[sample_count + i] = len_bytes[1];
        split_sample[sample_count * 2 + i] = len_bytes[2];
        split_sample[sample_count * 3 + i] = len_bytes[3];
        split_sample.extend_from_slice(slice);
    }

    let Ok(base_z) = compress_chunk_body(&base_sample, compression_level, Some(encoder)) else {
        return false;
    };
    let Ok(split_z) = compress_chunk_body(&split_sample, compression_level, Some(encoder)) else {
        return false;
    };
    let best_base = base_sample.len().min(base_z.len());
    split_z.len() < best_base
        && best_base.saturating_sub(split_z.len()) >= 32
        && split_z.len().saturating_mul(100) <= best_base.saturating_mul(99)
        && split_z.len().saturating_mul(100) <= split_sample.len().saturating_mul(95)
}

#[inline]
fn zigzag_encode_i64(value: i64) -> u64 {
    ((value << 1) ^ (value >> 63)) as u64
}

#[inline]
fn zigzag_decode_i64(encoded: u64) -> i64 {
    ((encoded >> 1) as i64) ^ (-((encoded & 1) as i64))
}

fn encode_float_byte_split(dense: &[&Value]) -> Result<Vec<u8>, ColumnGroupError> {
    let count = dense.len();
    let mut payload = vec![0u8; count * 8];
    for (i, value) in dense.iter().enumerate() {
        let Value::Float(value) = value else {
            return Err(unsupported(format!(
                "float byte-split encoding cannot hold {value:?}"
            )));
        };
        let bytes = value.to_le_bytes();
        for (plane, &byte) in bytes.iter().enumerate() {
            payload[plane * count + i] = byte;
        }
    }
    Ok(payload)
}

fn decode_float_byte_split(
    cursor: &mut Cursor<'_>,
    count: u32,
) -> Result<Vec<Value>, ColumnGroupError> {
    let count = count as usize;
    let total_bytes = count
        .checked_mul(8)
        .ok_or_else(|| corrupt("float byte-split payload overflows".to_string()))?;
    let planes = cursor.read_bytes(total_bytes, "float byte-split planes")?;
    let (p0, rest) = planes.split_at(count);
    let (p1, rest) = rest.split_at(count);
    let (p2, rest) = rest.split_at(count);
    let (p3, rest) = rest.split_at(count);
    let (p4, rest) = rest.split_at(count);
    let (p5, rest) = rest.split_at(count);
    let (p6, p7) = rest.split_at(count);
    let mut values = Vec::with_capacity(count);
    for i in 0..count {
        let bits = u64::from_le_bytes([p0[i], p1[i], p2[i], p3[i], p4[i], p5[i], p6[i], p7[i]]);
        values.push(Value::Float(f64::from_bits(bits)));
    }
    Ok(values)
}

fn encode_delta_int_byte_split(dense: &[&Value]) -> Result<Vec<u8>, ColumnGroupError> {
    let count = dense.len();
    let mut payload = vec![0u8; count * 8];
    let mut prev = 0i64;
    for (i, value) in dense.iter().enumerate() {
        let cur = expect_int(value)?;
        let encoded = zigzag_encode_i64(cur.wrapping_sub(prev)).to_le_bytes();
        prev = cur;
        for (plane, &byte) in encoded.iter().enumerate() {
            payload[plane * count + i] = byte;
        }
    }
    Ok(payload)
}

fn decode_delta_int_byte_split(
    cursor: &mut Cursor<'_>,
    count: u32,
) -> Result<Vec<Value>, ColumnGroupError> {
    let count = count as usize;
    let total_bytes = count
        .checked_mul(8)
        .ok_or_else(|| corrupt("delta int byte-split payload overflows".to_string()))?;
    let planes = cursor.read_bytes(total_bytes, "delta int byte-split planes")?;
    let (p0, rest) = planes.split_at(count);
    let (p1, rest) = rest.split_at(count);
    let (p2, rest) = rest.split_at(count);
    let (p3, rest) = rest.split_at(count);
    let (p4, rest) = rest.split_at(count);
    let (p5, rest) = rest.split_at(count);
    let (p6, p7) = rest.split_at(count);
    let mut values = Vec::with_capacity(count);
    let mut prev = 0i64;
    for i in 0..count {
        let encoded = u64::from_le_bytes([p0[i], p1[i], p2[i], p3[i], p4[i], p5[i], p6[i], p7[i]]);
        let cur = prev.wrapping_add(zigzag_decode_i64(encoded));
        prev = cur;
        values.push(Value::Int(cur));
    }
    Ok(values)
}

fn encode_string_table_split(dense: &[&Value]) -> Result<Vec<u8>, ColumnGroupError> {
    let count = dense.len();
    let mut total_bytes = 0usize;
    for value in dense {
        let Value::String(s) = value else {
            return Err(unsupported(format!(
                "split string table encoding cannot hold {value:?}"
            )));
        };
        total_bytes = total_bytes
            .checked_add(s.len())
            .filter(|total| u32::try_from(*total).is_ok())
            .ok_or_else(|| unsupported("split string table chunk exceeds u32 bytes".to_string()))?;
    }
    let plane_bytes = count
        .checked_mul(4)
        .ok_or_else(|| unsupported("split string table length planes overflow".to_string()))?;
    let mut payload = Vec::with_capacity(plane_bytes + total_bytes);
    payload.resize(plane_bytes, 0);
    for (i, value) in dense.iter().enumerate() {
        let Value::String(s) = value else {
            unreachable!("validated above");
        };
        let len_bytes = (s.len() as u32).to_le_bytes();
        payload[i] = len_bytes[0];
        payload[count + i] = len_bytes[1];
        payload[count * 2 + i] = len_bytes[2];
        payload[count * 3 + i] = len_bytes[3];
        payload.extend_from_slice(s.as_bytes());
    }
    Ok(payload)
}

fn decode_string_table_split(
    cursor: &mut Cursor<'_>,
    row_count: u32,
    count: u32,
) -> Result<Vec<Value>, ColumnGroupError> {
    let count = count as usize;
    let plane_bytes = count
        .checked_mul(4)
        .ok_or_else(|| corrupt("split string table length planes overflow".to_string()))?;
    let planes = cursor.read_bytes(plane_bytes, "split string table length planes")?;
    let (p0, rest) = planes.split_at(count);
    let (p1, rest) = rest.split_at(count);
    let (p2, p3) = rest.split_at(count);
    let mut lengths = Vec::with_capacity(count);
    let mut total = 0u32;
    for i in 0..count {
        let len = u32::from_le_bytes([p0[i], p1[i], p2[i], p3[i]]);
        total = total
            .checked_add(len)
            .ok_or_else(|| corrupt("split string table total length overflows".to_string()))?;
        lengths.push(len as usize);
    }
    validate_readable_decoded_bytes(row_count, u64::from(total), "split string table")?;
    let bytes = cursor.read_bytes(total as usize, "split string table bytes")?;
    let mut values = Vec::with_capacity(count);
    let mut pos = 0usize;
    for len in lengths {
        let text = std::str::from_utf8(&bytes[pos..pos + len])
            .map_err(|_| corrupt("split string table bytes are not valid UTF-8".to_string()))?;
        values.push(Value::String(text.to_owned()));
        pos += len;
    }
    Ok(values)
}

fn encode_binary_table_split(dense: &[&Value]) -> Result<Vec<u8>, ColumnGroupError> {
    let count = dense.len();
    let mut total_bytes = 0usize;
    for value in dense {
        let Value::Binary(b) = value else {
            return Err(unsupported(format!(
                "split byte table encoding cannot hold {value:?}"
            )));
        };
        total_bytes = total_bytes
            .checked_add(b.len())
            .filter(|total| u32::try_from(*total).is_ok())
            .ok_or_else(|| unsupported("split byte table chunk exceeds u32 bytes".to_string()))?;
    }
    let plane_bytes = count
        .checked_mul(4)
        .ok_or_else(|| unsupported("split byte table length planes overflow".to_string()))?;
    let mut payload = Vec::with_capacity(plane_bytes + total_bytes);
    payload.resize(plane_bytes, 0);
    for (i, value) in dense.iter().enumerate() {
        let Value::Binary(b) = value else {
            unreachable!("validated above");
        };
        let len_bytes = (b.len() as u32).to_le_bytes();
        payload[i] = len_bytes[0];
        payload[count + i] = len_bytes[1];
        payload[count * 2 + i] = len_bytes[2];
        payload[count * 3 + i] = len_bytes[3];
        payload.extend_from_slice(b.as_slice());
    }
    Ok(payload)
}

fn decode_binary_table_split(
    cursor: &mut Cursor<'_>,
    row_count: u32,
    count: u32,
) -> Result<Vec<Value>, ColumnGroupError> {
    let count = count as usize;
    let plane_bytes = count
        .checked_mul(4)
        .ok_or_else(|| corrupt("split byte table length planes overflow".to_string()))?;
    let planes = cursor.read_bytes(plane_bytes, "split byte table length planes")?;
    let (p0, rest) = planes.split_at(count);
    let (p1, rest) = rest.split_at(count);
    let (p2, p3) = rest.split_at(count);
    let mut lengths = Vec::with_capacity(count);
    let mut total = 0u32;
    for i in 0..count {
        let len = u32::from_le_bytes([p0[i], p1[i], p2[i], p3[i]]);
        total = total
            .checked_add(len)
            .ok_or_else(|| corrupt("split byte table total length overflows".to_string()))?;
        lengths.push(len as usize);
    }
    validate_readable_decoded_bytes(row_count, u64::from(total), "split byte table")?;
    let bytes = cursor.read_bytes(total as usize, "split byte table bytes")?;
    let mut values = Vec::with_capacity(count);
    let mut pos = 0usize;
    for len in lengths {
        values.push(Value::Binary(bytes[pos..pos + len].to_vec()));
        pos += len;
    }
    Ok(values)
}

// --- const and specialized string codecs ------------------------------------

fn encode_const(dense: &[&Value]) -> Result<Vec<u8>, ColumnGroupError> {
    if dense.is_empty() {
        return Ok(Vec::new());
    }
    let first = dense[0];
    let payload_bytes = (dense.len() as u64)
        .checked_mul(scalar_heap_bytes(first))
        .ok_or_else(|| unsupported("const decoded footprint overflows".to_string()))?;
    validate_writable_decoded_bytes(dense.len(), payload_bytes, "const")?;
    for value in dense.iter().skip(1) {
        if !scalar_eq_exact(first, value) {
            return Err(unsupported(
                "const encoding requires all non-null values to match".to_string(),
            ));
        }
    }
    let mut payload = Vec::with_capacity(scalar_encoded_len(first)?);
    encode_scalar(first, &mut payload)?;
    Ok(payload)
}

fn decode_const(
    cursor: &mut Cursor<'_>,
    row_count: u32,
    count: u32,
) -> Result<Vec<Value>, ColumnGroupError> {
    if count == 0 {
        return Ok(Vec::new());
    }
    validate_readable_decoded_bytes(row_count, 0, "const")?;
    let value = decode_scalar(cursor)?;
    let payload_bytes = u64::from(count)
        .checked_mul(scalar_heap_bytes(&value))
        .ok_or_else(|| corrupt("const decoded size overflows".to_string()))?;
    validate_readable_decoded_bytes(row_count, payload_bytes, "const")?;
    Ok(vec![value; count as usize])
}

fn expect_str<'a>(value: &'a Value, encoding_name: &str) -> Result<&'a str, ColumnGroupError> {
    match value {
        Value::String(s) => Ok(s.as_str()),
        other => Err(unsupported(format!(
            "{encoding_name} encoding cannot hold {other:?}"
        ))),
    }
}

struct NibbleWriter {
    bytes: Vec<u8>,
    pending_low: Option<u8>,
}

impl NibbleWriter {
    fn with_capacity(total_nibbles: usize) -> Self {
        Self {
            bytes: Vec::with_capacity(total_nibbles.div_ceil(2)),
            pending_low: None,
        }
    }

    #[inline]
    fn push(&mut self, nibble: u8) {
        debug_assert!(nibble < 16);
        if let Some(low) = self.pending_low.take() {
            self.bytes.push(low | (nibble << 4));
        } else {
            self.pending_low = Some(nibble);
        }
    }

    fn finish(mut self) -> Vec<u8> {
        if let Some(low) = self.pending_low.take() {
            self.bytes.push(low);
        }
        self.bytes
    }
}

fn decode_nibbles(
    packed: &[u8],
    total_nibbles: usize,
    alphabet: &[u8],
    what: &str,
) -> Result<Vec<u8>, ColumnGroupError> {
    let expected_bytes = total_nibbles.div_ceil(2);
    if packed.len() != expected_bytes {
        return Err(corrupt(format!(
            "{what} packed length {} does not match expected {expected_bytes}",
            packed.len()
        )));
    }
    if alphabet.is_empty() {
        return if total_nibbles == 0 {
            Ok(Vec::new())
        } else {
            Err(corrupt(format!(
                "{what} declares an empty alphabet for {total_nibbles} symbols"
            )))
        };
    }
    if alphabet.len() > 16 {
        return Err(corrupt(format!(
            "{what} alphabet length {} exceeds 16",
            alphabet.len()
        )));
    }
    let mut lut = [0u8; 16];
    lut[..alphabet.len()].copy_from_slice(alphabet);
    let mut out = vec![0u8; total_nibbles];
    let full_pairs = total_nibbles / 2;
    let (pairs, _) = out.as_chunks_mut::<2>();
    if alphabet.len() == 16 {
        for (&byte, pair) in packed[..full_pairs].iter().zip(pairs.iter_mut()) {
            pair[0] = lut[usize::from(byte & 0x0f)];
            pair[1] = lut[usize::from(byte >> 4)];
        }
    } else {
        let len = alphabet.len();
        for (&byte, pair) in packed[..full_pairs].iter().zip(pairs.iter_mut()) {
            let lo = usize::from(byte & 0x0f);
            let hi = usize::from(byte >> 4);
            if lo >= len {
                return Err(corrupt(format!("{what} nibble {lo} out of alphabet range")));
            }
            if hi >= len {
                return Err(corrupt(format!("{what} nibble {hi} out of alphabet range")));
            }
            pair[0] = lut[lo];
            pair[1] = lut[hi];
        }
    }
    if total_nibbles % 2 == 1 {
        let byte = packed[full_pairs];
        let lo = usize::from(byte & 0x0f);
        if byte >> 4 != 0 {
            return Err(corrupt(format!(
                "{what} sets non-zero trailing padding nibble"
            )));
        }
        if lo >= alphabet.len() {
            return Err(corrupt(format!("{what} nibble {lo} out of alphabet range")));
        }
        out[full_pairs * 2] = lut[lo];
    }
    Ok(out)
}

struct HexStringPlan {
    alphabet: Vec<u8>,
    indexes: [u8; 256],
    total_bytes: usize,
    value_count: usize,
}

impl HexStringPlan {
    fn build(dense: &[&Value]) -> Result<Option<Self>, ColumnGroupError> {
        let mut seen = [false; 256];
        let mut indexes = [0u8; 256];
        let mut alphabet = Vec::with_capacity(16);
        let mut total_bytes = 0usize;
        for value in dense {
            let s = expect_str(value, "hex string")?;
            total_bytes = total_bytes
                .checked_add(s.len())
                .filter(|total| u32::try_from(*total).is_ok())
                .ok_or_else(|| unsupported("hex string chunk exceeds u32 bytes".to_string()))?;
            for &byte in s.as_bytes() {
                if !seen[usize::from(byte)] {
                    if alphabet.len() == 16 {
                        return Ok(None);
                    }
                    seen[usize::from(byte)] = true;
                    indexes[usize::from(byte)] = alphabet.len() as u8;
                    alphabet.push(byte);
                }
            }
        }
        Ok(Some(Self {
            alphabet,
            indexes,
            total_bytes,
            value_count: dense.len(),
        }))
    }

    fn payload_len(&self) -> usize {
        if self.value_count == 0 {
            return 0;
        }
        1 + self.alphabet.len() + 4 * (self.value_count + 1) + self.total_bytes.div_ceil(2)
    }

    fn encode(self, dense: &[&Value]) -> Vec<u8> {
        if dense.is_empty() {
            return Vec::new();
        }
        let mut payload = Vec::with_capacity(self.payload_len());
        payload.push(self.alphabet.len() as u8);
        payload.extend_from_slice(&self.alphabet);
        let mut offset = 0u32;
        payload.extend_from_slice(&offset.to_le_bytes());
        let mut nibbles = NibbleWriter::with_capacity(self.total_bytes);
        for value in dense {
            let Value::String(s) = value else {
                unreachable!("validated as strings");
            };
            offset += s.len() as u32;
            payload.extend_from_slice(&offset.to_le_bytes());
            for &byte in s.as_bytes() {
                nibbles.push(self.indexes[usize::from(byte)]);
            }
        }
        payload.extend_from_slice(&nibbles.finish());
        payload
    }
}

fn encode_hex_string(dense: &[&Value]) -> Result<Vec<u8>, ColumnGroupError> {
    if dense.is_empty() {
        return Ok(Vec::new());
    }
    let plan = HexStringPlan::build(dense)?.ok_or_else(|| {
        unsupported("hex string encoding requires at most 16 distinct bytes".to_string())
    })?;
    validate_writable_decoded_bytes(dense.len(), plan.total_bytes as u64, "hex string")?;
    Ok(plan.encode(dense))
}

fn decode_hex_string(
    cursor: &mut Cursor<'_>,
    row_count: u32,
    count: u32,
) -> Result<Vec<Value>, ColumnGroupError> {
    if count == 0 {
        return Ok(Vec::new());
    }
    validate_readable_decoded_bytes(row_count, 0, "hex string")?;
    let alphabet_len = usize::from(cursor.read_u8("hex string alphabet length")?);
    if alphabet_len > 16 {
        return Err(corrupt(format!(
            "hex string alphabet length {alphabet_len} exceeds 16"
        )));
    }
    let alphabet = cursor.read_bytes(alphabet_len, "hex string alphabet")?;
    let mut offsets = Vec::with_capacity(count as usize + 1);
    let mut prev = 0u32;
    for index in 0..=count {
        let offset = cursor.read_u32("hex string offset")?;
        if index > 0 && offset < prev {
            return Err(corrupt(
                "hex string offsets are not monotonically increasing".to_string(),
            ));
        }
        prev = offset;
        offsets.push(offset);
    }
    let total = *offsets.last().expect("offsets holds count + 1 entries") as usize;
    validate_readable_decoded_bytes(row_count, total as u64, "hex string")?;
    let packed = cursor.read_bytes(total.div_ceil(2), "hex string nibbles")?;
    let bytes = decode_nibbles(packed, total, alphabet, "hex string")?;
    if alphabet.iter().all(u8::is_ascii)
        && let Ok(all_str) = std::str::from_utf8(&bytes)
    {
        return offsets
            .windows(2)
            .map(|window| {
                let (start, end) = (window[0] as usize, window[1] as usize);
                if window[0] > window[1] || end > all_str.len() {
                    return Err(corrupt(
                        "hex string offsets are not monotonically increasing".to_string(),
                    ));
                }
                Ok(Value::String(all_str[start..end].to_owned()))
            })
            .collect();
    }
    offsets
        .windows(2)
        .map(|window| {
            let (start, end) = (window[0] as usize, window[1] as usize);
            if window[0] > window[1] || end > bytes.len() {
                return Err(corrupt(
                    "hex string offsets are not monotonically increasing".to_string(),
                ));
            }
            String::from_utf8(bytes[start..end].to_vec())
                .map(Value::String)
                .map_err(|_| corrupt("hex string bytes are not valid UTF-8".to_string()))
        })
        .collect()
}

struct StringDiffPlan {
    string_len: usize,
    descriptors: Vec<u8>,
    common: Vec<u8>,
    diff_positions: Vec<bool>,
    diff_len: usize,
    alphabet: Vec<u8>,
    indexes: [u8; 256],
    value_count: usize,
}

impl StringDiffPlan {
    fn build(dense: &[&Value]) -> Option<Self> {
        if dense.len() < 2 {
            return None;
        }
        let Value::String(first) = dense[0] else {
            return None;
        };
        let first_bytes = first.as_bytes();
        let string_len = first_bytes.len();
        if string_len == 0 || string_len > usize::from(u16::MAX) {
            return None;
        }
        let mut diff_positions = vec![false; string_len];
        let mut common_remaining = string_len;
        for value in dense.iter().skip(1) {
            let Value::String(s) = value else {
                return None;
            };
            let bytes = s.as_bytes();
            if bytes.len() != string_len {
                return None;
            }
            for (pos, diff) in diff_positions.iter_mut().enumerate() {
                if !*diff && bytes[pos] != first_bytes[pos] {
                    *diff = true;
                    common_remaining -= 1;
                    if common_remaining == 0 {
                        return None;
                    }
                }
            }
        }
        let diff_len = string_len - common_remaining;
        if diff_len == 0 {
            return None;
        }
        let mut descriptors = Vec::new();
        let mut pos = 0usize;
        while pos < string_len {
            let is_diff = diff_positions[pos];
            let mut end = pos + 1;
            while end < string_len && diff_positions[end] == is_diff && end - pos < 127 {
                end += 1;
            }
            if descriptors.len() == usize::from(u8::MAX) {
                return None;
            }
            descriptors.push((((end - pos) as u8) << 1) | u8::from(is_diff));
            pos = end;
        }
        let mut common = Vec::with_capacity(common_remaining);
        for (idx, &is_diff) in diff_positions.iter().enumerate() {
            if !is_diff {
                common.push(first_bytes[idx]);
            }
        }
        let total_diff = dense.len().checked_mul(diff_len)?;
        // Check if differing bytes fit in a <= 16 byte alphabet for 4-bit packing.
        let mut seen = [false; 256];
        let mut indexes = [0u8; 256];
        let mut alphabet = Vec::with_capacity(16);
        let mut hex_ok = diff_len > 1 && total_diff.div_ceil(2) + 16 < total_diff;
        if hex_ok {
            'outer: for value in dense {
                let Value::String(s) = value else {
                    return None;
                };
                let bytes = s.as_bytes();
                for (idx, &is_diff) in diff_positions.iter().enumerate() {
                    if is_diff {
                        let byte = bytes[idx];
                        if !seen[usize::from(byte)] {
                            if alphabet.len() == 16 {
                                hex_ok = false;
                                break 'outer;
                            }
                            seen[usize::from(byte)] = true;
                            indexes[usize::from(byte)] = alphabet.len() as u8;
                            alphabet.push(byte);
                        }
                    }
                }
            }
        }
        if !hex_ok {
            alphabet.clear();
            indexes = [0u8; 256];
        }
        Some(Self {
            string_len,
            descriptors,
            common,
            diff_positions,
            diff_len,
            alphabet,
            indexes,
            value_count: dense.len(),
        })
    }

    fn payload_len(&self) -> usize {
        let total_diff = self.value_count * self.diff_len;
        let diff_bytes = if self.alphabet.is_empty() {
            total_diff
        } else {
            total_diff.div_ceil(2)
        };
        2 + 1 + self.descriptors.len() + self.common.len() + 1 + self.alphabet.len() + diff_bytes
    }

    fn encode(self, dense: &[&Value]) -> Vec<u8> {
        let mut payload = Vec::with_capacity(self.payload_len());
        payload.extend_from_slice(&(self.string_len as u16).to_le_bytes());
        payload.push(self.descriptors.len() as u8);
        payload.extend_from_slice(&self.descriptors);
        payload.extend_from_slice(&self.common);
        payload.push(self.alphabet.len() as u8);
        payload.extend_from_slice(&self.alphabet);
        if self.alphabet.is_empty() {
            for value in dense {
                let Value::String(s) = value else {
                    unreachable!("validated as strings");
                };
                let bytes = s.as_bytes();
                for (idx, &is_diff) in self.diff_positions.iter().enumerate() {
                    if is_diff {
                        payload.push(bytes[idx]);
                    }
                }
            }
        } else {
            let mut nibbles = NibbleWriter::with_capacity(self.value_count * self.diff_len);
            for value in dense {
                let Value::String(s) = value else {
                    unreachable!("validated as strings");
                };
                let bytes = s.as_bytes();
                for (idx, &is_diff) in self.diff_positions.iter().enumerate() {
                    if is_diff {
                        nibbles.push(self.indexes[usize::from(bytes[idx])]);
                    }
                }
            }
            payload.extend_from_slice(&nibbles.finish());
        }
        payload
    }
}

fn encode_string_diff(dense: &[&Value]) -> Result<Vec<u8>, ColumnGroupError> {
    if dense.is_empty() {
        return Ok(Vec::new());
    }
    for value in dense {
        let _ = expect_str(value, "string diff")?;
    }
    let plan = StringDiffPlan::build(dense).ok_or_else(|| {
        unsupported(
            "string diff encoding requires >= 2 fixed-length strings sharing common bytes"
                .to_string(),
        )
    })?;
    let payload_bytes = (dense.len() as u64)
        .checked_mul(plan.string_len as u64)
        .ok_or_else(|| unsupported("string diff decoded footprint overflows".to_string()))?;
    validate_writable_decoded_bytes(dense.len(), payload_bytes, "string diff")?;
    Ok(plan.encode(dense))
}

fn decode_string_diff(
    cursor: &mut Cursor<'_>,
    row_count: u32,
    count: u32,
) -> Result<Vec<Value>, ColumnGroupError> {
    if count == 0 {
        return Ok(Vec::new());
    }
    let string_len = usize::from(cursor.read_u16("string diff length")?);
    if string_len == 0 {
        return Err(corrupt(
            "string diff length must be greater than zero".to_string(),
        ));
    }
    let decoded_payload = u64::from(count)
        .checked_mul(string_len as u64)
        .ok_or_else(|| corrupt("string diff decoded size overflows".to_string()))?;
    validate_readable_decoded_bytes(row_count, decoded_payload, "string diff")?;
    let descriptor_count = usize::from(cursor.read_u8("string diff descriptor count")?);
    let descriptors = cursor.read_bytes(descriptor_count, "string diff descriptors")?;
    let mut total_len = 0usize;
    let mut common_len = 0usize;
    let mut diff_len = 0usize;
    for &desc in descriptors {
        let run_len = usize::from(desc >> 1);
        if run_len == 0 {
            return Err(corrupt(
                "string diff descriptor contains an empty run".to_string(),
            ));
        }
        total_len = total_len
            .checked_add(run_len)
            .ok_or_else(|| corrupt("string diff run length overflows".to_string()))?;
        if desc & 1 != 0 {
            diff_len += run_len;
        } else {
            common_len += run_len;
        }
    }
    if total_len != string_len || diff_len == 0 {
        return Err(corrupt(
            "string diff descriptors do not match declared string length".to_string(),
        ));
    }
    let common = cursor.read_bytes(common_len, "string diff common bytes")?;
    let alphabet_len = usize::from(cursor.read_u8("string diff alphabet length")?);
    if alphabet_len > 16 {
        return Err(corrupt(format!(
            "string diff alphabet length {alphabet_len} exceeds 16"
        )));
    }
    let alphabet = cursor.read_bytes(alphabet_len, "string diff alphabet")?;
    let total_diff = (count as usize)
        .checked_mul(diff_len)
        .ok_or_else(|| corrupt("string diff payload overflows".to_string()))?;
    let decoded_diff;
    let diff_bytes: &[u8] = if alphabet_len == 0 {
        cursor.read_bytes(total_diff, "string diff raw bytes")?
    } else {
        let packed = cursor.read_bytes(total_diff.div_ceil(2), "string diff nibbles")?;
        decoded_diff = decode_nibbles(packed, total_diff, alphabet, "string diff")?;
        decoded_diff.as_slice()
    };

    // Fast path for ASCII common + diff bytes: validate UTF-8 once over the
    // contiguous buffers and assemble each row directly into a String without
    // per-row template cloning or per-row UTF-8 re-validation.
    let diff_is_ascii = if alphabet_len > 0 {
        alphabet.iter().all(u8::is_ascii)
    } else {
        diff_bytes.is_ascii()
    };
    if common.is_ascii()
        && diff_is_ascii
        && let (Ok(common_str), Ok(diff_str)) =
            (std::str::from_utf8(common), std::str::from_utf8(diff_bytes))
    {
        let mut segments = Vec::with_capacity(descriptors.len());
        let mut c_pos = 0usize;
        let mut d_pos = 0usize;
        for &desc in descriptors {
            let run_len = usize::from(desc >> 1);
            if desc & 1 != 0 {
                segments.push((true, d_pos, d_pos + run_len));
                d_pos += run_len;
            } else {
                segments.push((false, c_pos, c_pos + run_len));
                c_pos += run_len;
            }
        }
        let mut out = Vec::with_capacity(count as usize);
        for row in 0..count as usize {
            let row_diff = &diff_str[row * diff_len..(row + 1) * diff_len];
            let mut s = String::with_capacity(string_len);
            for &(is_diff, start, end) in &segments {
                if is_diff {
                    s.push_str(&row_diff[start..end]);
                } else {
                    s.push_str(&common_str[start..end]);
                }
            }
            out.push(Value::String(s));
        }
        return Ok(out);
    }

    // General UTF-8 path (handles multi-byte codepoints spanning common/diff runs).
    let mut template = vec![0u8; string_len];
    let mut pos = 0usize;
    let mut common_pos = 0usize;
    for &desc in descriptors {
        let run_len = usize::from(desc >> 1);
        if desc & 1 == 0 {
            template[pos..pos + run_len].copy_from_slice(&common[common_pos..common_pos + run_len]);
            common_pos += run_len;
        }
        pos += run_len;
    }

    let mut out = Vec::with_capacity(count as usize);
    for row in 0..count as usize {
        let mut buf = template.clone();
        let row_diff = &diff_bytes[row * diff_len..(row + 1) * diff_len];
        let mut dst = 0usize;
        let mut src = 0usize;
        for &desc in descriptors {
            let run_len = usize::from(desc >> 1);
            if desc & 1 != 0 {
                buf[dst..dst + run_len].copy_from_slice(&row_diff[src..src + run_len]);
                src += run_len;
            }
            dst += run_len;
        }
        let s = String::from_utf8(buf)
            .map_err(|_| corrupt("string diff bytes are not valid UTF-8".to_string()))?;
        out.push(Value::String(s));
    }
    Ok(out)
}

fn common_prefix_len(a: &[u8], b: &[u8]) -> usize {
    let limit = a.len().min(b.len());
    let mut i = 0;
    while i + 8 <= limit {
        let wa = u64::from_ne_bytes(a[i..i + 8].try_into().expect("8 bytes"));
        let wb = u64::from_ne_bytes(b[i..i + 8].try_into().expect("8 bytes"));
        let diff = wa ^ wb;
        if diff != 0 {
            let matching = if cfg!(target_endian = "little") {
                (diff.trailing_zeros() / 8) as usize
            } else {
                (diff.leading_zeros() / 8) as usize
            };
            return i + matching;
        }
        i += 8;
    }
    while i < limit && a[i] == b[i] {
        i += 1;
    }
    i
}

struct StringPrefixPlan {
    prefix: Vec<u8>,
    alphabet: Vec<u8>,
    indexes: [u8; 256],
    total_suffix_bytes: usize,
    value_count: usize,
}

impl StringPrefixPlan {
    fn build(dense: &[&Value]) -> Result<Option<Self>, ColumnGroupError> {
        if dense.len() < 2 {
            return Ok(None);
        }
        let first = expect_str(dense[0], "string prefix")?;
        if first.is_empty() {
            return Ok(None);
        }
        let prefix_cap = first.len().min(usize::from(u16::MAX));
        let prefix = &first.as_bytes()[..prefix_cap];
        let mut total_common = 0usize;
        let mut total_suffix_bytes = 0usize;
        for value in dense {
            let s = expect_str(value, "string prefix")?;
            let common = common_prefix_len(prefix, s.as_bytes());
            total_common = total_common.saturating_add(common);
            total_suffix_bytes = total_suffix_bytes
                .checked_add(s.len() - common)
                .filter(|total| u32::try_from(*total).is_ok())
                .ok_or_else(|| unsupported("string prefix chunk exceeds u32 bytes".to_string()))?;
        }
        if total_common == 0 {
            return Ok(None);
        }
        // Check whether suffix bytes fit in a <= 16 byte alphabet.
        let mut seen = [false; 256];
        let mut indexes = [0u8; 256];
        let mut alphabet = Vec::with_capacity(16);
        let mut hex_ok = total_suffix_bytes.div_ceil(2) + 16 < total_suffix_bytes;
        if hex_ok {
            'outer: for value in dense {
                let Value::String(s) = value else {
                    unreachable!("validated above");
                };
                let common = common_prefix_len(prefix, s.as_bytes());
                for &byte in &s.as_bytes()[common..] {
                    if !seen[usize::from(byte)] {
                        if alphabet.len() == 16 {
                            hex_ok = false;
                            break 'outer;
                        }
                        seen[usize::from(byte)] = true;
                        indexes[usize::from(byte)] = alphabet.len() as u8;
                        alphabet.push(byte);
                    }
                }
            }
        }
        if !hex_ok {
            alphabet.clear();
            indexes = [0u8; 256];
        }
        Ok(Some(Self {
            prefix: prefix.to_vec(),
            alphabet,
            indexes,
            total_suffix_bytes,
            value_count: dense.len(),
        }))
    }

    fn payload_len(&self) -> usize {
        let suffix_payload = if self.alphabet.is_empty() {
            self.total_suffix_bytes
        } else {
            self.total_suffix_bytes.div_ceil(2)
        };
        2 + self.prefix.len()
            + 1
            + self.alphabet.len()
            + 2 * self.value_count
            + 4 * (self.value_count + 1)
            + suffix_payload
    }

    fn encode(self, dense: &[&Value]) -> Vec<u8> {
        let mut payload = Vec::with_capacity(self.payload_len());
        payload.extend_from_slice(&(self.prefix.len() as u16).to_le_bytes());
        payload.extend_from_slice(&self.prefix);
        payload.push(self.alphabet.len() as u8);
        payload.extend_from_slice(&self.alphabet);

        let mut common_lens = Vec::with_capacity(dense.len());
        let mut offset = 0u32;
        let mut suffix_offsets = Vec::with_capacity(dense.len() + 1);
        suffix_offsets.push(0u32);
        for value in dense {
            let Value::String(s) = value else {
                unreachable!("validated as strings");
            };
            let common = common_prefix_len(&self.prefix, s.as_bytes());
            common_lens.push(common as u16);
            offset += (s.len() - common) as u32;
            suffix_offsets.push(offset);
        }
        for len in &common_lens {
            payload.extend_from_slice(&len.to_le_bytes());
        }
        for off in suffix_offsets {
            payload.extend_from_slice(&off.to_le_bytes());
        }
        if self.alphabet.is_empty() {
            for (value, &common) in dense.iter().zip(&common_lens) {
                let Value::String(s) = value else {
                    unreachable!("validated as strings");
                };
                payload.extend_from_slice(&s.as_bytes()[usize::from(common)..]);
            }
        } else {
            let mut nibbles = NibbleWriter::with_capacity(self.total_suffix_bytes);
            for (value, &common) in dense.iter().zip(&common_lens) {
                let Value::String(s) = value else {
                    unreachable!("validated as strings");
                };
                for &byte in &s.as_bytes()[usize::from(common)..] {
                    nibbles.push(self.indexes[usize::from(byte)]);
                }
            }
            payload.extend_from_slice(&nibbles.finish());
        }
        payload
    }
}

fn encode_string_prefix(dense: &[&Value]) -> Result<Vec<u8>, ColumnGroupError> {
    if dense.is_empty() {
        return Ok(Vec::new());
    }
    let plan = StringPrefixPlan::build(dense)?.ok_or_else(|| {
        unsupported("string prefix encoding requires >= 2 strings sharing a prefix".to_string())
    })?;
    let payload_bytes = dense.iter().try_fold(0u64, |acc, value| {
        let s = expect_str(value, "string prefix")?;
        acc.checked_add(s.len() as u64)
            .ok_or_else(|| unsupported("string prefix decoded footprint overflows".to_string()))
    })?;
    validate_writable_decoded_bytes(dense.len(), payload_bytes, "string prefix")?;
    Ok(plan.encode(dense))
}

fn decode_string_prefix(
    cursor: &mut Cursor<'_>,
    row_count: u32,
    count: u32,
) -> Result<Vec<Value>, ColumnGroupError> {
    if count == 0 {
        return Ok(Vec::new());
    }
    validate_readable_decoded_bytes(row_count, 0, "string prefix")?;
    let prefix_len = usize::from(cursor.read_u16("string prefix length")?);
    if prefix_len == 0 {
        return Err(corrupt(
            "string prefix length must be greater than zero".to_string(),
        ));
    }
    let prefix = cursor.read_bytes(prefix_len, "string prefix bytes")?;
    let alphabet_len = usize::from(cursor.read_u8("string prefix alphabet length")?);
    if alphabet_len > 16 {
        return Err(corrupt(format!(
            "string prefix alphabet length {alphabet_len} exceeds 16"
        )));
    }
    let alphabet = cursor.read_bytes(alphabet_len, "string prefix alphabet")?;
    let mut common_lens = Vec::with_capacity(count as usize);
    let mut total_common = 0u64;
    for _ in 0..count {
        let len = usize::from(cursor.read_u16("string prefix common length")?);
        if len > prefix_len {
            return Err(corrupt(format!(
                "string prefix common length {len} exceeds prefix length {prefix_len}"
            )));
        }
        total_common = total_common
            .checked_add(len as u64)
            .ok_or_else(|| corrupt("string prefix decoded size overflows".to_string()))?;
        common_lens.push(len);
    }
    validate_readable_decoded_bytes(row_count, total_common, "string prefix")?;
    let mut offsets = Vec::with_capacity(count as usize + 1);
    let mut prev = 0u32;
    for index in 0..=count {
        let offset = cursor.read_u32("string prefix suffix offset")?;
        if index > 0 && offset < prev {
            return Err(corrupt(
                "string prefix suffix offsets are not monotonically increasing".to_string(),
            ));
        }
        prev = offset;
        offsets.push(offset);
    }
    let total_suffix = *offsets.last().expect("offsets holds count + 1 entries") as usize;
    let total_payload = total_common
        .checked_add(total_suffix as u64)
        .ok_or_else(|| corrupt("string prefix decoded size overflows".to_string()))?;
    validate_readable_decoded_bytes(row_count, total_payload, "string prefix")?;
    let decoded_suffix;
    let suffix_bytes: &[u8] = if alphabet_len == 0 {
        cursor.read_bytes(total_suffix, "string prefix suffix bytes")?
    } else {
        let packed = cursor.read_bytes(total_suffix.div_ceil(2), "string prefix suffix nibbles")?;
        decoded_suffix = decode_nibbles(packed, total_suffix, alphabet, "string prefix")?;
        decoded_suffix.as_slice()
    };

    let suffix_is_ascii = if alphabet_len > 0 {
        alphabet.iter().all(u8::is_ascii)
    } else {
        suffix_bytes.is_ascii()
    };
    if prefix.is_ascii()
        && suffix_is_ascii
        && let (Ok(prefix_str), Ok(suffix_str)) = (
            std::str::from_utf8(prefix),
            std::str::from_utf8(suffix_bytes),
        )
    {
        let mut out = Vec::with_capacity(count as usize);
        for (row, window) in offsets.windows(2).enumerate() {
            let (start, end) = (window[0] as usize, window[1] as usize);
            if window[0] > window[1] || end > suffix_str.len() {
                return Err(corrupt(
                    "string prefix suffix offsets are not monotonically increasing".to_string(),
                ));
            }
            let common = common_lens[row];
            let mut s = String::with_capacity(common + (end - start));
            s.push_str(&prefix_str[..common]);
            s.push_str(&suffix_str[start..end]);
            out.push(Value::String(s));
        }
        return Ok(out);
    }

    let mut out = Vec::with_capacity(count as usize);
    for (row, window) in offsets.windows(2).enumerate() {
        let (start, end) = (window[0] as usize, window[1] as usize);
        if window[0] > window[1] || end > suffix_bytes.len() {
            return Err(corrupt(
                "string prefix suffix offsets are not monotonically increasing".to_string(),
            ));
        }
        let common = common_lens[row];
        let mut buf = Vec::with_capacity(common + (end - start));
        buf.extend_from_slice(&prefix[..common]);
        buf.extend_from_slice(&suffix_bytes[start..end]);
        let s = String::from_utf8(buf)
            .map_err(|_| corrupt("string prefix bytes are not valid UTF-8".to_string()))?;
        out.push(Value::String(s));
    }
    Ok(out)
}

// --- tagged scalar codec ----------------------------------------------------

const SCALAR_BOOL: u8 = 1;
const SCALAR_INT: u8 = 2;
const SCALAR_FLOAT: u8 = 3;
const SCALAR_STRING: u8 = 4;
const SCALAR_BINARY: u8 = 5;
const SCALAR_UUID: u8 = 6;

fn encode_scalar(value: &Value, out: &mut Vec<u8>) -> Result<(), ColumnGroupError> {
    match value {
        Value::Bool(value) => {
            out.push(SCALAR_BOOL);
            out.push(u8::from(*value));
        }
        Value::Int(value) => {
            out.push(SCALAR_INT);
            out.extend(value.to_le_bytes());
        }
        Value::Float(value) => {
            out.push(SCALAR_FLOAT);
            out.extend(value.to_bits().to_le_bytes());
        }
        Value::String(value) => {
            out.push(SCALAR_STRING);
            let length = u32::try_from(value.len())
                .map_err(|_| unsupported("scalar string exceeds u32 bytes".to_string()))?;
            out.extend(length.to_le_bytes());
            out.extend(value.as_bytes());
        }
        Value::Binary(value) => {
            out.push(SCALAR_BINARY);
            let length = u32::try_from(value.len())
                .map_err(|_| unsupported("scalar binary exceeds u32 bytes".to_string()))?;
            out.extend(length.to_le_bytes());
            out.extend(value);
        }
        Value::Uuid(value) => {
            out.push(SCALAR_UUID);
            out.extend(value.as_bytes());
        }
        other => {
            return Err(unsupported(format!(
                "scalar encoding cannot hold {other:?}"
            )))
        }
    }
    Ok(())
}

fn decode_scalar(cursor: &mut Cursor<'_>) -> Result<Value, ColumnGroupError> {
    match cursor.read_u8("scalar tag")? {
        SCALAR_BOOL => match cursor.read_u8("scalar bool")? {
            0 => Ok(Value::Bool(false)),
            1 => Ok(Value::Bool(true)),
            other => Err(corrupt(format!("scalar bool byte {other} is invalid"))),
        },
        SCALAR_INT => cursor.read_i64("scalar int").map(Value::Int),
        SCALAR_FLOAT => cursor
            .read_u64("scalar float")
            .map(|bits| Value::Float(f64::from_bits(bits))),
        SCALAR_STRING => {
            let length = cursor.read_u32("scalar string length")?;
            let bytes = cursor.read_bytes(length as usize, "scalar string bytes")?;
            String::from_utf8(bytes.to_vec())
                .map(Value::String)
                .map_err(|_| corrupt("scalar string bytes are not valid UTF-8".to_string()))
        }
        SCALAR_BINARY => {
            let length = cursor.read_u32("scalar binary length")?;
            let bytes = cursor.read_bytes(length as usize, "scalar binary bytes")?;
            Ok(Value::Binary(bytes.to_vec()))
        }
        SCALAR_UUID => cursor.read_bytes(16, "scalar UUID").map(|bytes| {
            Value::Uuid(hawdb_core::Uuid::from_bytes(
                bytes.try_into().expect("UUID has a fixed length"),
            ))
        }),
        tag => Err(corrupt(format!("unknown scalar tag {tag}"))),
    }
}

// --- bit packing ------------------------------------------------------------

/// The bit width needed to represent `value`.
pub(super) fn bits_for(value: u64) -> u8 {
    (u64::BITS - value.leading_zeros()) as u8
}

/// Packs `values` at `width` bits each, LSB-first within a little-endian
/// bit stream. A width of zero packs to no bytes (all values are zero).
pub(super) fn pack_values(values: &[u64], width: u8) -> Vec<u8> {
    debug_assert!(width <= 64);
    if width == 0 || values.is_empty() {
        return Vec::new();
    }
    let total_bits = values.len() * usize::from(width);
    let total_bytes = total_bits.div_ceil(8);
    let mut bytes = Vec::with_capacity(total_bytes);
    match width {
        8 => {
            bytes.extend(values.iter().map(|&v| v as u8));
        }
        16 => {
            for &v in values {
                bytes.extend_from_slice(&(v as u16).to_le_bytes());
            }
        }
        32 => {
            for &v in values {
                bytes.extend_from_slice(&(v as u32).to_le_bytes());
            }
        }
        64 => {
            for &v in values {
                bytes.extend_from_slice(&v.to_le_bytes());
            }
        }
        _ => {
            let w = u32::from(width);
            let mut acc: u128 = 0;
            let mut acc_bits: u32 = 0;
            for &value in values {
                debug_assert!(value < (1u64 << width));
                acc |= u128::from(value) << acc_bits;
                acc_bits += w;
                if acc_bits >= 64 {
                    bytes.extend_from_slice(&(acc as u64).to_le_bytes());
                    acc >>= 64;
                    acc_bits -= 64;
                }
            }
            let rem_bytes = (acc_bits as usize).div_ceil(8);
            if rem_bytes > 0 {
                bytes.extend_from_slice(&(acc as u64).to_le_bytes()[..rem_bytes]);
            }
        }
    }
    debug_assert_eq!(bytes.len(), total_bytes);
    bytes
}

pub(super) fn unpack_values(
    cursor: &mut Cursor<'_>,
    width: u8,
    count: usize,
    what: &str,
) -> Result<Vec<u64>, ColumnGroupError> {
    if width > 64 {
        return Err(corrupt(format!("{what} declare a bit width of {width}")));
    }
    if width == 0 {
        return Ok(vec![0; count]);
    }
    let total_bits = count
        .checked_mul(usize::from(width))
        .ok_or_else(|| corrupt(format!("{what} overflow the addressable bit range")))?;
    let bytes = cursor.read_bytes(total_bits.div_ceil(8), what)?;
    let mut values = Vec::with_capacity(count);
    match width {
        8 => {
            values.extend(bytes.iter().map(|&b| u64::from(b)));
        }
        16 => {
            for chunk in bytes.as_chunks::<2>().0 {
                values.push(u64::from(u16::from_le_bytes(*chunk)));
            }
        }
        32 => {
            for chunk in bytes.as_chunks::<4>().0 {
                values.push(u64::from(u32::from_le_bytes(*chunk)));
            }
        }
        64 => {
            for chunk in bytes.as_chunks::<8>().0 {
                values.push(u64::from_le_bytes(*chunk));
            }
        }
        _ => {
            let w = u32::from(width);
            let mask = (1u64 << width) - 1;
            let mut acc: u128 = 0;
            let mut acc_bits: u32 = 0;
            let mut pos = 0usize;
            for _ in 0..count {
                if acc_bits < w {
                    let remaining = bytes.len() - pos;
                    if remaining >= 8 {
                        let word =
                            u64::from_le_bytes(bytes[pos..pos + 8].try_into().expect("8 bytes"));
                        acc |= u128::from(word) << acc_bits;
                        acc_bits += 64;
                        pos += 8;
                    } else if remaining > 0 {
                        let mut tail = [0u8; 8];
                        tail[..remaining].copy_from_slice(&bytes[pos..]);
                        let word = u64::from_le_bytes(tail);
                        acc |= u128::from(word) << acc_bits;
                        acc_bits += (remaining * 8) as u32;
                        pos = bytes.len();
                    }
                }
                values.push((acc as u64) & mask);
                acc >>= w;
                acc_bits -= w;
            }
        }
    }
    Ok(values)
}

// --- cursor -----------------------------------------------------------------

pub(super) struct Cursor<'a> {
    bytes: &'a [u8],
    position: usize,
}

impl<'a> Cursor<'a> {
    pub(super) fn new(bytes: &'a [u8]) -> Self {
        Self { bytes, position: 0 }
    }

    pub(super) fn read_bytes(
        &mut self,
        length: usize,
        what: &str,
    ) -> Result<&'a [u8], ColumnGroupError> {
        let end = self
            .position
            .checked_add(length)
            .filter(|end| *end <= self.bytes.len())
            .ok_or_else(|| corrupt(format!("{what} extend past the end of the buffer")))?;
        let slice = &self.bytes[self.position..end];
        self.position = end;
        Ok(slice)
    }

    pub(super) fn read_u8(&mut self, what: &str) -> Result<u8, ColumnGroupError> {
        Ok(self.read_bytes(1, what)?[0])
    }

    pub(super) fn read_u16(&mut self, what: &str) -> Result<u16, ColumnGroupError> {
        let bytes = self.read_bytes(2, what)?;
        Ok(u16::from_le_bytes(bytes.try_into().expect("2 bytes")))
    }

    pub(super) fn read_u32(&mut self, what: &str) -> Result<u32, ColumnGroupError> {
        let bytes = self.read_bytes(4, what)?;
        Ok(u32::from_le_bytes(bytes.try_into().expect("4 bytes")))
    }

    pub(super) fn read_u64(&mut self, what: &str) -> Result<u64, ColumnGroupError> {
        let bytes = self.read_bytes(8, what)?;
        Ok(u64::from_le_bytes(bytes.try_into().expect("8 bytes")))
    }

    pub(super) fn read_i64(&mut self, what: &str) -> Result<i64, ColumnGroupError> {
        self.read_u64(what).map(|value| value as i64)
    }

    pub(super) fn expect_exhausted(&self, what: &str) -> Result<(), ColumnGroupError> {
        if self.position != self.bytes.len() {
            return Err(corrupt(format!(
                "{what} leaves {} undecoded trailing bytes",
                self.bytes.len() - self.position
            )));
        }
        Ok(())
    }

    pub(super) const fn remaining_len(&self) -> usize {
        self.bytes.len() - self.position
    }
}

#[cfg(test)]
pub(super) mod tests {
    use super::*;

    fn round_trip(values: &[Value], encoding: ChunkEncoding, compress: bool) {
        let chunk = encode_chunk_with(values, encoding, compress).unwrap();
        let decoded = decode_chunk(&chunk.bytes, chunk.encoding, chunk.compressed).unwrap();
        assert_eq!(decoded, values, "{encoding:?} compress={compress}");
    }

    fn every_flag(values: &[Value], encoding: ChunkEncoding) {
        round_trip(values, encoding, false);
        round_trip(values, encoding, true);
    }

    #[test]
    fn plain_int_round_trips_with_nulls_and_compression() {
        let values = (0..1000)
            .map(|index| {
                if index % 7 == 0 {
                    Value::Null
                } else {
                    Value::Int(index * 3 - 500)
                }
            })
            .collect::<Vec<_>>();
        every_flag(&values, ChunkEncoding::PlainInt);
        every_flag(&values, ChunkEncoding::BitPackedInt);
        every_flag(&values, ChunkEncoding::Dictionary);
        every_flag(&values, ChunkEncoding::RunLength);
    }

    #[test]
    fn plain_float_round_trips_including_nan_and_infinities() {
        let values = vec![
            Value::Float(0.0),
            Value::Null,
            Value::Float(-0.0),
            Value::Float(f64::NAN),
            Value::Float(f64::INFINITY),
            Value::Float(f64::MIN),
        ];
        let chunk = encode_chunk_with(&values, ChunkEncoding::PlainFloat, false).unwrap();
        let decoded = decode_chunk(&chunk.bytes, chunk.encoding, chunk.compressed).unwrap();
        assert_eq!(decoded.len(), values.len());
        for (decoded, original) in decoded.iter().zip(&values) {
            match (decoded, original) {
                (Value::Float(decoded), Value::Float(original)) => {
                    assert_eq!(decoded.to_bits(), original.to_bits());
                }
                (decoded, original) => assert_eq!(decoded, original),
            }
        }
    }

    #[test]
    fn bool_bitmap_round_trips() {
        let values = (0..77)
            .map(|index| match index % 3 {
                0 => Value::Bool(true),
                1 => Value::Bool(false),
                _ => Value::Null,
            })
            .collect::<Vec<_>>();
        every_flag(&values, ChunkEncoding::BoolBitmap);
        every_flag(&values, ChunkEncoding::RunLength);
        every_flag(&values, ChunkEncoding::Dictionary);
    }

    #[test]
    fn string_table_round_trips_with_empty_and_unicode_strings() {
        let values = vec![
            Value::String(String::new()),
            Value::Null,
            Value::String("hawdb".to_string()),
            Value::String("列存储".to_string()),
            Value::String("z".repeat(300)),
        ];
        every_flag(&values, ChunkEncoding::StringTable);
        every_flag(&values, ChunkEncoding::Dictionary);
        every_flag(&values, ChunkEncoding::RunLength);
    }

    #[test]
    fn binary_table_round_trips_as_values_and_auto_selects_a_binary_encoding() {
        let values = vec![
            Value::Binary(Vec::new()),
            Value::Null,
            Value::Binary(vec![0, 1, 0xfe, 0xff]),
            Value::Binary(vec![0x5a; 300]),
        ];
        every_flag(&values, ChunkEncoding::ByteTable);
        every_flag(&values, ChunkEncoding::Dictionary);
        every_flag(&values, ChunkEncoding::RunLength);

        let auto = encode_chunk_auto(&values, true).unwrap();
        assert_eq!(
            decode_chunk(&auto.bytes, auto.encoding, auto.compressed).unwrap(),
            values
        );
    }

    #[test]
    fn bit_packed_int_covers_extreme_ranges() {
        let values = vec![
            Value::Int(i64::MIN),
            Value::Int(i64::MAX),
            Value::Int(0),
            Value::Null,
            Value::Int(-1),
        ];
        every_flag(&values, ChunkEncoding::BitPackedInt);
        every_flag(&values, ChunkEncoding::PlainInt);
    }

    #[test]
    fn empty_and_all_null_chunks_round_trip_for_every_encoding() {
        for encoding in [
            ChunkEncoding::PlainInt,
            ChunkEncoding::PlainFloat,
            ChunkEncoding::BoolBitmap,
            ChunkEncoding::Dictionary,
            ChunkEncoding::RunLength,
            ChunkEncoding::BitPackedInt,
            ChunkEncoding::StringTable,
        ] {
            every_flag(&[], encoding);
            every_flag(&[Value::Null, Value::Null, Value::Null], encoding);
        }
    }

    #[test]
    fn single_value_chunks_round_trip_for_matching_encodings() {
        every_flag(&[Value::Int(42)], ChunkEncoding::PlainInt);
        every_flag(&[Value::Int(42)], ChunkEncoding::BitPackedInt);
        every_flag(&[Value::Float(1.5)], ChunkEncoding::PlainFloat);
        every_flag(&[Value::Bool(true)], ChunkEncoding::BoolBitmap);
        every_flag(
            &[Value::String("only".to_string())],
            ChunkEncoding::StringTable,
        );
        every_flag(
            &[Value::String("only".to_string())],
            ChunkEncoding::Dictionary,
        );
        every_flag(&[Value::Int(9)], ChunkEncoding::RunLength);
    }

    #[test]
    fn auto_encoding_round_trips_and_beats_or_matches_plain() {
        let runs = (0..4096)
            .map(|index| Value::Int(i64::from(index / 512)))
            .collect::<Vec<_>>();
        let auto = encode_chunk_auto(&runs, false).unwrap();
        let plain = encode_chunk_with(&runs, ChunkEncoding::PlainInt, false).unwrap();
        assert!(auto.bytes.len() <= plain.bytes.len());
        assert_eq!(
            decode_chunk(&auto.bytes, auto.encoding, auto.compressed).unwrap(),
            runs
        );
        let mixed = vec![Value::Int(1), Value::String("two".to_string()), Value::Null];
        let chunk = encode_chunk_auto(&mixed, true).unwrap();
        assert_eq!(
            decode_chunk(&chunk.bytes, chunk.encoding, chunk.compressed).unwrap(),
            mixed
        );
    }

    #[test]
    fn nested_values_are_rejected_as_unsupported() {
        let values = vec![Value::List(vec![Value::Int(1)])];
        assert!(matches!(
            encode_chunk_auto(&values, false),
            Err(ColumnGroupError::Unsupported(_))
        ));
        assert!(matches!(
            encode_chunk_with(&values, ChunkEncoding::PlainInt, false),
            Err(ColumnGroupError::Unsupported(_))
        ));
    }

    #[test]
    fn wrong_typed_values_are_rejected_per_encoding() {
        let ints = vec![Value::Int(5)];
        assert!(matches!(
            encode_chunk_with(&ints, ChunkEncoding::StringTable, false),
            Err(ColumnGroupError::Unsupported(_))
        ));
        assert!(matches!(
            encode_chunk_with(&ints, ChunkEncoding::PlainFloat, false),
            Err(ColumnGroupError::Unsupported(_))
        ));
        assert!(matches!(
            encode_chunk_with(&ints, ChunkEncoding::BoolBitmap, false),
            Err(ColumnGroupError::Unsupported(_))
        ));
    }

    #[test]
    fn truncated_and_tampered_bodies_decode_to_corrupt_errors() {
        let values = (0..64).map(Value::Int).collect::<Vec<_>>();
        let chunk = encode_chunk_with(&values, ChunkEncoding::PlainInt, false).unwrap();
        for cut in [0, 1, 4, 7, chunk.bytes.len() - 1] {
            assert!(matches!(
                decode_chunk(&chunk.bytes[..cut], chunk.encoding, false),
                Err(ColumnGroupError::Corrupt(_))
            ));
        }
        // Trailing garbage is also rejected.
        let mut padded = chunk.bytes.clone();
        padded.push(0);
        assert!(matches!(
            decode_chunk(&padded, chunk.encoding, false),
            Err(ColumnGroupError::Corrupt(_))
        ));
        // A dictionary code pointing past the table is rejected: three
        // entries need two-bit codes, so a flipped code byte yields code 3.
        let dict = encode_chunk_with(
            &[
                Value::String("a".to_string()),
                Value::String("b".to_string()),
                Value::String("c".to_string()),
            ],
            ChunkEncoding::Dictionary,
            false,
        )
        .unwrap();
        let mut tampered = dict.bytes.clone();
        let last = tampered.len() - 1;
        tampered[last] ^= 0xff;
        assert!(decode_chunk(&tampered, ChunkEncoding::Dictionary, false).is_err());
        // Invalid zstd bytes are corrupt, not a panic.
        assert!(matches!(
            decode_chunk(&chunk.bytes, chunk.encoding, true),
            Err(ColumnGroupError::Corrupt(_))
        ));
    }

    #[test]
    fn validity_bitmap_mismatches_are_corrupt() {
        let values = vec![Value::Int(1), Value::Null, Value::Int(3)];
        let chunk = encode_chunk_with(&values, ChunkEncoding::PlainInt, false).unwrap();
        // Flip a validity bit: bitmap starts at offset 8.
        let mut tampered = chunk.bytes.clone();
        tampered[8] ^= 0b10;
        assert!(matches!(
            decode_chunk(&tampered, chunk.encoding, false),
            Err(ColumnGroupError::Corrupt(_))
        ));
    }

    #[test]
    fn byte_table_round_trips_with_nulls_binary_and_empty_blobs() {
        let rows = vec![
            Some(vec![0u8, 255, 7, 0, 128]),
            None,
            Some(Vec::new()),
            Some(b"hawdb".to_vec()),
            None,
            Some(vec![0xde; 300]),
        ];
        for compress in [false, true] {
            let chunk = encode_byte_chunk(&rows, compress).unwrap();
            assert_eq!(chunk.encoding, ChunkEncoding::ByteTable);
            let decoded = decode_byte_chunk(&chunk.bytes, chunk.compressed).unwrap();
            assert_eq!(decoded, rows, "compress={compress}");
        }
        // Empty and all-null chunks round trip too.
        for rows in [Vec::new(), vec![None, None, None]] {
            let chunk = encode_byte_chunk(&rows, true).unwrap();
            assert_eq!(
                decode_byte_chunk(&chunk.bytes, chunk.compressed).unwrap(),
                rows
            );
        }
    }

    #[test]
    fn byte_table_rejects_truncation_tampering_and_non_binary_values() {
        let rows = vec![Some(vec![1u8, 2, 3]), None, Some(vec![4u8; 100])];
        let chunk = encode_byte_chunk(&rows, false).unwrap();
        for cut in [0, 1, 4, 7, chunk.bytes.len() - 1] {
            assert!(matches!(
                decode_byte_chunk(&chunk.bytes[..cut], false),
                Err(ColumnGroupError::Corrupt(_))
            ));
        }
        let mut padded = chunk.bytes.clone();
        padded.push(0);
        assert!(matches!(
            decode_byte_chunk(&padded, false),
            Err(ColumnGroupError::Corrupt(_))
        ));
        // Byte-table Value encoding accepts only binary values.
        assert!(matches!(
            encode_chunk_with(&[Value::Int(1)], ChunkEncoding::ByteTable, false),
            Err(ColumnGroupError::Unsupported(_))
        ));
        assert_eq!(
            decode_chunk(&chunk.bytes, ChunkEncoding::ByteTable, false).unwrap(),
            vec![
                Value::Binary(vec![1, 2, 3]),
                Value::Null,
                Value::Binary(vec![4; 100]),
            ]
        );
        // Invalid zstd bytes are corrupt, not a panic.
        assert!(matches!(
            decode_byte_chunk(&chunk.bytes, true),
            Err(ColumnGroupError::Corrupt(_))
        ));
    }

    #[test]
    fn writer_and_reader_enforce_the_same_chunk_body_limit() {
        let within_limit = usize::try_from(MAX_CHUNK_BODY_BYTES).unwrap();
        assert!(validate_writable_chunk_body_len(within_limit).is_ok());
        assert!(validate_readable_chunk_body_len(within_limit).is_ok());

        let beyond_limit = within_limit.checked_add(1).unwrap();
        assert!(matches!(
            validate_writable_chunk_body_len(beyond_limit),
            Err(ColumnGroupError::Unsupported(message))
                if message.contains("exceeding")
        ));
        assert!(matches!(
            validate_readable_chunk_body_len(beyond_limit),
            Err(ColumnGroupError::Corrupt(message))
                if message.contains("exceeding")
        ));
    }

    #[test]
    fn bit_packing_round_trips_across_widths() {
        fn reference_pack_bit_by_bit(values: &[u64], width: u8) -> Vec<u8> {
            if width == 0 {
                return Vec::new();
            }
            let total_bits = values.len() * usize::from(width);
            let mut bytes = vec![0u8; total_bits.div_ceil(8)];
            let mut bit = 0usize;
            for value in values {
                for offset in 0..usize::from(width) {
                    if value >> offset & 1 != 0 {
                        bytes[(bit + offset) / 8] |= 1 << ((bit + offset) % 8);
                    }
                }
                bit += usize::from(width);
            }
            bytes
        }

        for width in 0u8..=64 {
            for count in [0usize, 1, 2, 7, 8, 9, 17, 65] {
                let values = (0..count as u64)
                    .map(|index| {
                        if width == 64 {
                            u64::MAX.wrapping_sub(index.wrapping_mul(0x9e37_79b9_7f4a_7c15))
                        } else if width == 0 {
                            0
                        } else {
                            (index.wrapping_mul(0x9e37_79b9_7f4a_7c15)) & ((1u64 << width) - 1)
                        }
                    })
                    .collect::<Vec<_>>();
                let packed = pack_values(&values, width);
                assert_eq!(
                    packed,
                    reference_pack_bit_by_bit(&values, width),
                    "wire parity mismatch for width={width} count={count}"
                );
                let mut cursor = Cursor::new(&packed);
                let unpacked = unpack_values(&mut cursor, width, values.len(), "test").unwrap();
                assert_eq!(unpacked, values, "width={width} count={count}");
                cursor.expect_exhausted("packed values").unwrap();
            }
        }
    }

    #[test]
    fn const_encoding_round_trips_and_preserves_float_bits() {
        let const_str = vec![
            Value::String("active".to_string()),
            Value::Null,
            Value::String("active".to_string()),
            Value::String("active".to_string()),
        ];
        every_flag(&const_str, ChunkEncoding::Const);
        let auto = encode_chunk_auto(&const_str, false).unwrap();
        assert_eq!(auto.encoding, ChunkEncoding::Const);
        assert_eq!(
            decode_chunk(&auto.bytes, auto.encoding, false).unwrap(),
            const_str
        );

        // -0.0 and +0.0 have distinct IEEE-754 bits and must not collapse to Const.
        let signed_zeros = vec![Value::Float(0.0), Value::Float(-0.0)];
        assert!(matches!(
            encode_chunk_with(&signed_zeros, ChunkEncoding::Const, false),
            Err(ColumnGroupError::Unsupported(_))
        ));
        let auto_zeros = encode_chunk_auto(&signed_zeros, false).unwrap();
        let decoded = decode_chunk(&auto_zeros.bytes, auto_zeros.encoding, false).unwrap();
        match (&decoded[0], &decoded[1]) {
            (Value::Float(a), Value::Float(b)) => {
                assert_eq!(a.to_bits(), 0.0f64.to_bits());
                assert_eq!(b.to_bits(), (-0.0f64).to_bits());
            }
            other => panic!("unexpected decoded values: {other:?}"),
        }
    }

    #[test]
    fn specialized_string_codecs_compress_uuids_timestamps_hex_and_paths() {
        // 1. UUIDs -> StringDiff with 4-bit hex packing of differing nibbles.
        let uuids = (0..256u32)
            .map(|i| {
                if i % 19 == 0 {
                    Value::Null
                } else {
                    Value::String(format!(
                        "{:08x}-{:04x}-4{:03x}-8{:03x}-{:012x}",
                        i.wrapping_mul(0x9e37_79b9),
                        (i * 13) & 0xffff,
                        (i * 7) & 0x0fff,
                        (i * 29) & 0x0fff,
                        u64::from(i).wrapping_mul(0x1000_0000_01b3) & 0xffff_ffff_ffff
                    ))
                }
            })
            .collect::<Vec<_>>();
        every_flag(&uuids, ChunkEncoding::StringDiff);
        let uuid_auto = encode_chunk_auto(&uuids, false).unwrap();
        let uuid_plain = encode_chunk_with(&uuids, ChunkEncoding::StringTable, false).unwrap();
        assert_eq!(uuid_auto.encoding, ChunkEncoding::StringDiff);
        assert!(uuid_auto.bytes.len() * 2 < uuid_plain.bytes.len());
        assert_eq!(
            decode_chunk(&uuid_auto.bytes, uuid_auto.encoding, false).unwrap(),
            uuids
        );

        // 2. ISO-8601 timestamps -> StringDiff with tiny diff window.
        let timestamps = (0..256u32)
            .map(|i| {
                Value::String(format!(
                    "2026-12-06T22:{:02}:{:02}.{:03}Z",
                    (i / 60) % 60,
                    i % 60,
                    (i * 37) % 1000
                ))
            })
            .collect::<Vec<_>>();
        every_flag(&timestamps, ChunkEncoding::StringDiff);
        let ts_auto = encode_chunk_auto(&timestamps, false).unwrap();
        let ts_plain = encode_chunk_with(&timestamps, ChunkEncoding::StringTable, false).unwrap();
        assert_eq!(ts_auto.encoding, ChunkEncoding::StringDiff);
        assert!(ts_auto.bytes.len() * 5 < ts_plain.bytes.len());
        assert_eq!(
            decode_chunk(&ts_auto.bytes, ts_auto.encoding, false).unwrap(),
            timestamps
        );

        // 3. Variable-length hex strings -> HexString.
        let hexes = (0..128u32)
            .map(|i| {
                let len = 8 + (i as usize % 9);
                let mut s = format!("{:016x}", u64::from(i).wrapping_mul(0x517c_c1b7_2722_0a95));
                s.truncate(len);
                Value::String(s)
            })
            .collect::<Vec<_>>();
        every_flag(&hexes, ChunkEncoding::HexString);
        let hex_auto = encode_chunk_auto(&hexes, false).unwrap();
        let hex_plain = encode_chunk_with(&hexes, ChunkEncoding::StringTable, false).unwrap();
        assert!(hex_auto.bytes.len() < hex_plain.bytes.len());
        assert_eq!(
            decode_chunk(&hex_auto.bytes, hex_auto.encoding, false).unwrap(),
            hexes
        );

        // 4. Shared-prefix variable-length paths -> StringPrefix.
        let paths = (0..256u32)
            .map(|i| {
                Value::String(format!(
                    "/nowledge/workspaces/default/memories/note_{i}_slug_{}",
                    "x".repeat((i % 7) as usize)
                ))
            })
            .collect::<Vec<_>>();
        every_flag(&paths, ChunkEncoding::StringPrefix);
        let path_auto = encode_chunk_auto(&paths, false).unwrap();
        let path_plain = encode_chunk_with(&paths, ChunkEncoding::StringTable, false).unwrap();
        assert_eq!(path_auto.encoding, ChunkEncoding::StringPrefix);
        assert!(path_auto.bytes.len() * 2 < path_plain.bytes.len());
        assert_eq!(
            decode_chunk(&path_auto.bytes, path_auto.encoding, false).unwrap(),
            paths
        );
    }

    #[test]
    fn specialized_string_codecs_reject_corruption_and_truncation() {
        let hexes = vec![
            Value::String("012345".to_string()),
            Value::String("abcdef0".to_string()),
        ];
        let hex_chunk = encode_chunk_with(&hexes, ChunkEncoding::HexString, false).unwrap();
        for cut in [0, 8, hex_chunk.bytes.len() - 1] {
            assert!(matches!(
                decode_chunk(&hex_chunk.bytes[..cut], ChunkEncoding::HexString, false),
                Err(ColumnGroupError::Corrupt(_))
            ));
        }
        // Corrupt trailing padding nibble (total_bytes = 13 -> odd).
        let mut bad_pad = hex_chunk.bytes.clone();
        let last = bad_pad.len() - 1;
        bad_pad[last] |= 0xf0;
        assert!(matches!(
            decode_chunk(&bad_pad, ChunkEncoding::HexString, false),
            Err(ColumnGroupError::Corrupt(_))
        ));

        let diffs = vec![
            Value::String("2026-12-06T10:00:01Z".to_string()),
            Value::String("2026-12-06T10:00:02Z".to_string()),
        ];
        let diff_chunk = encode_chunk_with(&diffs, ChunkEncoding::StringDiff, false).unwrap();
        for cut in [0, 9, diff_chunk.bytes.len() - 1] {
            assert!(matches!(
                decode_chunk(&diff_chunk.bytes[..cut], ChunkEncoding::StringDiff, false),
                Err(ColumnGroupError::Corrupt(_))
            ));
        }

        let prefixes = vec![
            Value::String("/shared/prefix/alpha".to_string()),
            Value::String("/shared/prefix/beta2".to_string()),
        ];
        let prefix_chunk =
            encode_chunk_with(&prefixes, ChunkEncoding::StringPrefix, false).unwrap();
        for cut in [0, 9, prefix_chunk.bytes.len() - 1] {
            assert!(matches!(
                decode_chunk(
                    &prefix_chunk.bytes[..cut],
                    ChunkEncoding::StringPrefix,
                    false
                ),
                Err(ColumnGroupError::Corrupt(_))
            ));
        }

        // Empty and all-null round trips for new encodings too.
        for encoding in [
            ChunkEncoding::Const,
            ChunkEncoding::HexString,
            ChunkEncoding::StringDiff,
            ChunkEncoding::StringPrefix,
        ] {
            every_flag(&[], encoding);
            every_flag(&[Value::Null, Value::Null], encoding);
        }
    }

    #[test]
    #[ignore = "manual release encoding/bit-packing benchmark"]
    fn column_group_encoding_benchmark() {
        use std::hint::black_box;
        use std::time::Instant;

        let n = 65_536usize;
        let bit_vals: Vec<u64> = (0..n as u64).map(|i| (i * 37) & 0x1fff).collect();
        let t0 = Instant::now();
        let mut packed = Vec::new();
        for _ in 0..20 {
            packed = pack_values(black_box(&bit_vals), 13);
        }
        let pack_us = t0.elapsed().as_micros() / 20;
        let t1 = Instant::now();
        for _ in 0..20 {
            let mut cur = Cursor::new(black_box(&packed));
            let out = unpack_values(&mut cur, 13, n, "bench").unwrap();
            black_box(out);
        }
        let unpack_us = t1.elapsed().as_micros() / 20;
        println!("BITPACK_65K_13B pack_us={pack_us} unpack_us={unpack_us}");

        let uuids: Vec<Value> = (0..4096u32)
            .map(|i| {
                Value::String(format!(
                    "{:08x}-{:04x}-4{:03x}-8{:03x}-{:012x}",
                    i.wrapping_mul(0x9e37_79b9),
                    (i * 13) & 0xffff,
                    (i * 7) & 0x0fff,
                    (i * 29) & 0x0fff,
                    u64::from(i).wrapping_mul(0x1000_0000_01b3) & 0xffff_ffff_ffff
                ))
            })
            .collect();
        let plain_u = encode_chunk_with(&uuids, ChunkEncoding::StringTable, false).unwrap();
        let plain_uz = encode_chunk_with(&uuids, ChunkEncoding::StringTable, true).unwrap();
        let t2 = Instant::now();
        let auto_u = encode_chunk_auto(&uuids, false).unwrap();
        let auto_u_us = t2.elapsed().as_micros();
        let auto_uz = encode_chunk_auto(&uuids, true).unwrap();
        println!(
            "UUID_4K plain={}B plain_zstd={}B auto={:?} raw={}B zstd={}B auto_encode_us={auto_u_us}",
            plain_u.bytes.len(),
            plain_uz.bytes.len(),
            auto_u.encoding,
            auto_u.bytes.len(),
            auto_uz.bytes.len(),
        );

        let paths: Vec<Value> = (0..4096u32)
            .map(|i| Value::String(format!("/nowledge/workspaces/default/memories/item_{i:06}")))
            .collect();
        let plain_p = encode_chunk_with(&paths, ChunkEncoding::StringTable, false).unwrap();
        let plain_pz = encode_chunk_with(&paths, ChunkEncoding::StringTable, true).unwrap();
        let auto_p = encode_chunk_auto(&paths, false).unwrap();
        let auto_pz = encode_chunk_auto(&paths, true).unwrap();
        println!(
            "PATH_4K plain={}B plain_zstd={}B auto={:?} raw={}B zstd={}B",
            plain_p.bytes.len(),
            plain_pz.bytes.len(),
            auto_p.encoding,
            auto_p.bytes.len(),
            auto_pz.bytes.len(),
        );

        let bench_codec = |label: &str, values: &[Value], legacy: ChunkEncoding| {
            let iters = 20u128;
            let raw = encode_chunk_with(values, legacy, false).unwrap();
            let mut enc_slot: Option<FrameEncoder> = None;
            let t_le = Instant::now();
            let mut leg = encode_chunk_with(values, legacy, true).unwrap();
            for _ in 1..iters {
                leg = encode_chunk_with(black_box(values), legacy, true).unwrap();
            }
            let leg_enc_us = t_le.elapsed().as_micros() / iters;
            let t_ld = Instant::now();
            for _ in 0..iters {
                let d = decode_chunk(black_box(&leg.bytes), leg.encoding, leg.compressed).unwrap();
                black_box(d);
            }
            let leg_dec_us = t_ld.elapsed().as_micros() / iters;

            let t_ae = Instant::now();
            let mut auto = encode_chunk_auto_with_encoder(
                values,
                true,
                crate::compression::DEFAULT_COMPRESSION_LEVEL,
                Some(&mut enc_slot),
            )
            .unwrap();
            for _ in 1..iters {
                auto = encode_chunk_auto_with_encoder(
                    black_box(values),
                    true,
                    crate::compression::DEFAULT_COMPRESSION_LEVEL,
                    Some(&mut enc_slot),
                )
                .unwrap();
            }
            let auto_enc_us = t_ae.elapsed().as_micros() / iters;
            let t_ad = Instant::now();
            for _ in 0..iters {
                let d =
                    decode_chunk(black_box(&auto.bytes), auto.encoding, auto.compressed).unwrap();
                black_box(d);
            }
            let auto_dec_us = t_ad.elapsed().as_micros() / iters;

            let mut archive_slot: Option<FrameEncoder> = None;
            let t_he = Instant::now();
            let mut archive = encode_chunk_auto_with_encoder(
                values,
                true,
                crate::compression::ARCHIVE_COMPRESSION_LEVEL,
                Some(&mut archive_slot),
            )
            .unwrap();
            for _ in 1..iters {
                archive = encode_chunk_auto_with_encoder(
                    black_box(values),
                    true,
                    crate::compression::ARCHIVE_COMPRESSION_LEVEL,
                    Some(&mut archive_slot),
                )
                .unwrap();
            }
            let archive_enc_us = t_he.elapsed().as_micros() / iters;
            let t_hd = Instant::now();
            for _ in 0..iters {
                let d = decode_chunk(
                    black_box(&archive.bytes),
                    archive.encoding,
                    archive.compressed,
                )
                .unwrap();
                black_box(d);
            }
            let archive_dec_us = t_hd.elapsed().as_micros() / iters;
            println!(
                "{label} raw={}B legacy_L3({:?})={}B (enc={}us dec={}us) auto_L3({:?})={}B (enc={}us dec={}us) auto_L12({:?})={}B (enc={}us dec={}us)",
                raw.bytes.len(),
                leg.encoding,
                leg.bytes.len(),
                leg_enc_us,
                leg_dec_us,
                auto.encoding,
                auto.bytes.len(),
                auto_enc_us,
                auto_dec_us,
                archive.encoding,
                archive.bytes.len(),
                archive_enc_us,
                archive_dec_us,
            );
        };

        let floats: Vec<Value> = (0..4096usize)
            .map(|i| {
                let x = i as f64 * 0.0125;
                Value::Float((x.sin() * 0.5 + x.cos() * 0.25) * 1.0001)
            })
            .collect();
        bench_codec("FLOAT_4K", &floats, ChunkEncoding::PlainFloat);

        let mut seed = 123_456_789u64;
        let mut repeated_floats = Vec::with_capacity(4096);
        let mut last = 0.0f64;
        for i in 0..4096usize {
            seed = seed.wrapping_mul(6_364_136_223_846_793_005).wrapping_add(1);
            let value = if i > 0 && i % 5 == 0 {
                last
            } else {
                let next = (seed >> 11) as f64 / (1u64 << 53) as f64;
                last = next;
                next
            };
            repeated_floats.push(Value::Float(value));
        }
        bench_codec(
            "FLOAT_REPEAT_4K",
            &repeated_floats,
            ChunkEncoding::PlainFloat,
        );

        let mut ts = 1_700_000_000_000i64;
        let timestamps: Vec<Value> = (0..4096usize)
            .map(|i| {
                ts += 1_000 + ((i * 17) % 13) as i64;
                Value::Int(ts)
            })
            .collect();
        bench_codec("TS_4K", &timestamps, ChunkEncoding::BitPackedInt);

        let mut int_seed = 987_654_321u64;
        let random_ints: Vec<Value> = (0..4096usize)
            .map(|_| {
                int_seed = int_seed
                    .wrapping_mul(6_364_136_223_846_793_005)
                    .wrapping_add(1);
                Value::Int((int_seed >> 20) as i64)
            })
            .collect();
        bench_codec("INT_RANDOM_4K", &random_ints, ChunkEncoding::BitPackedInt);

        let topics = ["alpha", "beta", "gamma", "delta", "epsilon", "zeta"];
        let strings: Vec<Value> = (0..4096usize)
            .map(|i| {
                Value::String(format!(
                    "{}://{}/note-{i:04}-payload-{}",
                    topics[i % topics.len()],
                    i % 19,
                    (i * 31) % 997
                ))
            })
            .collect();
        bench_codec("STR_4K", &strings, ChunkEncoding::StringTable);

        let blobs: Vec<Value> = (0..4096usize)
            .map(|i| {
                Value::Binary(
                    format!(
                        "{{\"id\":{i},\"kind\":\"{}\",\"score\":{}}}",
                        topics[i % topics.len()],
                        i % 100
                    )
                    .into_bytes(),
                )
            })
            .collect();
        bench_codec("BIN_4K", &blobs, ChunkEncoding::ByteTable);
    }

    fn build_all_valid_prelude(count: u32) -> Vec<u8> {
        let mut body = Vec::new();
        body.extend(count.to_le_bytes());
        body.extend(count.to_le_bytes());
        let full_bytes = (count / 8) as usize;
        body.resize(body.len() + full_bytes, 0xff);
        let rem = count % 8;
        if rem != 0 {
            body.push(((1u16 << rem) - 1) as u8);
        }
        body
    }

    #[test]
    fn decoded_size_amplification_is_refused_before_materialization() {
        // 1. Const with a 100 KiB string repeated 4,096 times (~409.6 MiB > 256 MiB).
        {
            let count = 4_096u32;
            let mut body = build_all_valid_prelude(count);
            let big = Value::String("x".repeat(100 * 1024));
            encode_scalar(&big, &mut body).unwrap();
            let err = decode_chunk(&body, ChunkEncoding::Const, false).unwrap_err();
            assert!(matches!(err, ColumnGroupError::Corrupt(_)), "{err:?}");
        }

        // 2. Const with a small integer repeated beyond MAX_CHUNK_DECODED_BYTES / size_of::<Value>().
        {
            let count = (MAX_CHUNK_DECODED_BYTES / std::mem::size_of::<Value>() as u64) as u32 + 1;
            let mut body = build_all_valid_prelude(count);
            encode_scalar(&Value::Int(7), &mut body).unwrap();
            let err = decode_chunk(&body, ChunkEncoding::Const, false).unwrap_err();
            assert!(matches!(err, ColumnGroupError::Corrupt(_)), "{err:?}");
        }

        // 3. HexString claiming a decoded byte total beyond MAX_CHUNK_DECODED_BYTES.
        {
            let count = 1u32;
            let mut body = build_all_valid_prelude(count);
            body.push(1); // alphabet_len = 1
            body.push(b'a');
            body.extend(0u32.to_le_bytes());
            body.extend(((MAX_CHUNK_DECODED_BYTES as u32) + 1).to_le_bytes());
            let err = decode_chunk(&body, ChunkEncoding::HexString, false).unwrap_err();
            assert!(matches!(err, ColumnGroupError::Corrupt(_)), "{err:?}");
        }

        // 4. StringDiff with 65,535-byte common template and 1-byte diff repeated 4,200 times (~275 MiB).
        {
            let count = 4_200u32;
            let mut body = build_all_valid_prelude(count);
            body.extend(65_535u16.to_le_bytes());
            // descriptors won't even be reached because decoded size fails immediately after string_len.
            let err = decode_chunk(&body, ChunkEncoding::StringDiff, false).unwrap_err();
            assert!(matches!(err, ColumnGroupError::Corrupt(_)), "{err:?}");
        }

        // 5. StringPrefix with 65,535-byte prefix duplicated 4,200 times (~275 MiB from ~84 KiB body).
        {
            let count = 4_200u32;
            let prefix_len = 65_535u16;
            let mut body = build_all_valid_prelude(count);
            body.extend(prefix_len.to_le_bytes());
            body.resize(body.len() + usize::from(prefix_len), b'p');
            body.push(0); // alphabet_len = 0 (raw suffixes)
            for _ in 0..count {
                body.extend(prefix_len.to_le_bytes());
            }
            for _ in 0..=count {
                body.extend(0u32.to_le_bytes());
            }
            let err = decode_chunk(&body, ChunkEncoding::StringPrefix, false).unwrap_err();
            assert!(matches!(err, ColumnGroupError::Corrupt(_)), "{err:?}");
        }

        // 6. RunLength with a single run repeating a 100 KiB string 4,096 times (~409.6 MiB).
        {
            let count = 4_096u32;
            let mut body = build_all_valid_prelude(count);
            body.extend(1u32.to_le_bytes()); // run_count = 1
            body.extend(count.to_le_bytes()); // run length = 4,096
            let big = Value::String("r".repeat(100 * 1024));
            encode_scalar(&big, &mut body).unwrap();
            let err = decode_chunk(&body, ChunkEncoding::RunLength, false).unwrap_err();
            assert!(matches!(err, ColumnGroupError::Corrupt(_)), "{err:?}");
        }

        // 7. Dictionary with 1 entry of 100 KiB string referenced 4,096 times (~409.6 MiB).
        {
            let count = 4_096u32;
            let mut body = build_all_valid_prelude(count);
            body.extend(1u32.to_le_bytes()); // table_len = 1
            let big = Value::String("d".repeat(100 * 1024));
            encode_scalar(&big, &mut body).unwrap();
            body.push(0); // width = 0 (all codes 0)
            let err = decode_chunk(&body, ChunkEncoding::Dictionary, false).unwrap_err();
            assert!(matches!(err, ColumnGroupError::Corrupt(_)), "{err:?}");
        }
    }

    /// Serializes tests that allocate a full `> MAX_CHUNK_DECODED_BYTES` (256 MiB)
    /// column vector so concurrent `libtest` threads never stack multiple >256 MiB
    /// allocations simultaneously inside `hawdb_storage_tests`.
    pub(crate) fn lock_large_decoded_budget_test() -> std::sync::MutexGuard<'static, ()> {
        static GUARD: std::sync::Mutex<()> = std::sync::Mutex::new(());
        GUARD
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    #[test]
    fn encode_chunk_auto_enforces_decoded_footprint_consistently_across_all_codecs() {
        let _guard = lock_large_decoded_budget_test();
        // 260 rows x 1 MiB (~260 MiB materialized > 256 MiB MAX_CHUNK_DECODED_BYTES):
        // drop each vector before constructing the next so peak heap stays bounded
        // near ~260 MiB instead of stacking multiple live ~410 MiB vectors.
        {
            let identical = vec![Value::String("a".repeat(1024 * 1024)); 260];
            for compress in [false, true] {
                let err = encode_chunk_auto(&identical, compress).unwrap_err();
                assert!(matches!(err, ColumnGroupError::Unsupported(_)), "{err:?}");
            }
            for encoding in [
                ChunkEncoding::Const,
                ChunkEncoding::RunLength,
                ChunkEncoding::Dictionary,
            ] {
                let err = encode_chunk_with(&identical, encoding, false).unwrap_err();
                assert!(
                    matches!(err, ColumnGroupError::Unsupported(_)),
                    "{encoding:?}: {err:?}"
                );
            }
        }

        // 260 alternating 1 MiB strings (2 distinct values -> Dictionary candidate):
        // auto selection and explicit Dictionary encoding must both refuse consistently.
        {
            let s0 = Value::String("a".repeat(1024 * 1024));
            let s1 = Value::String("b".repeat(1024 * 1024));
            let alternating: Vec<Value> = (0..260)
                .map(|i| if i % 2 == 0 { s0.clone() } else { s1.clone() })
                .collect();
            let err = encode_chunk_auto(&alternating, false).unwrap_err();
            assert!(matches!(err, ColumnGroupError::Unsupported(_)), "{err:?}");
            let err =
                encode_chunk_with(&alternating, ChunkEncoding::Dictionary, false).unwrap_err();
            assert!(matches!(err, ColumnGroupError::Unsupported(_)), "{err:?}");
        }

        // Within-budget repeated and alternating strings still round-trip cleanly via auto.
        let small_identical = vec![Value::String("ok-payload-".repeat(8)); 128];
        let encoded = encode_chunk_auto(&small_identical, true).unwrap();
        assert_eq!(encoded.encoding, ChunkEncoding::Const);
        assert_eq!(
            decode_chunk(&encoded.bytes, encoded.encoding, encoded.compressed).unwrap(),
            small_identical
        );
    }

    #[test]
    fn split_stream_codecs_round_trip_beat_plain_zstd_and_preserve_legacy_compat() {
        // 1. Encoding ID round-trip and fail-closed unknown ID rejection.
        for (encoding, expected_id) in [
            (ChunkEncoding::FloatByteSplit, 14),
            (ChunkEncoding::DeltaIntByteSplit, 15),
            (ChunkEncoding::StringTableSplit, 16),
            (ChunkEncoding::ByteTableSplit, 17),
        ] {
            assert_eq!(encoding.id(), expected_id);
            assert_eq!(ChunkEncoding::from_id(expected_id).unwrap(), encoding);
            every_flag(&[], encoding);
            every_flag(&[Value::Null, Value::Null], encoding);
        }
        assert!(matches!(
            ChunkEncoding::from_id(18),
            Err(ColumnGroupError::Corrupt(_))
        ));

        // 2. FloatByteSplit: bit-exact special values + compression win over PlainFloat+zstd.
        let special_floats = vec![
            Value::Float(-0.0),
            Value::Float(0.0),
            Value::Null,
            Value::Float(f64::INFINITY),
            Value::Float(f64::NEG_INFINITY),
            Value::Float(f64::MIN_POSITIVE),
            Value::Float(f64::from_bits(0x7ff8_0000_0000_1234)),
            Value::Float(-12345.6789),
        ];
        for compress in [false, true] {
            let split = encode_chunk_with(&special_floats, ChunkEncoding::FloatByteSplit, compress)
                .unwrap();
            let decoded = decode_chunk(
                &split.bytes,
                ChunkEncoding::FloatByteSplit,
                split.compressed,
            )
            .unwrap();
            assert_eq!(decoded.len(), special_floats.len());
            for (actual, expected) in decoded.iter().zip(&special_floats) {
                match (actual, expected) {
                    (Value::Float(a), Value::Float(e)) => assert_eq!(a.to_bits(), e.to_bits()),
                    _ => assert_eq!(actual, expected),
                }
            }
        }

        let correlated_floats: Vec<Value> = (0..1024usize)
            .map(|i| {
                if i % 37 == 0 {
                    Value::Null
                } else {
                    let x = i as f64 * 0.0125;
                    Value::Float((x.sin() * 0.5 + x.cos() * 0.25) * 1.0001)
                }
            })
            .collect();
        let plain_f_zstd =
            encode_chunk_with(&correlated_floats, ChunkEncoding::PlainFloat, true).unwrap();
        let auto_f_raw = encode_chunk_auto(&correlated_floats, false).unwrap();
        let auto_f_zstd = encode_chunk_auto(&correlated_floats, true).unwrap();
        assert_eq!(auto_f_raw.encoding, ChunkEncoding::PlainFloat);
        assert!(!auto_f_raw.compressed);
        assert_eq!(auto_f_zstd.encoding, ChunkEncoding::FloatByteSplit);
        assert!(auto_f_zstd.compressed);
        assert!(
            auto_f_zstd.bytes.len() < plain_f_zstd.bytes.len(),
            "FloatByteSplit+zstd ({}) should beat PlainFloat+zstd ({})",
            auto_f_zstd.bytes.len(),
            plain_f_zstd.bytes.len()
        );
        // Both new split chunks and legacy PlainFloat chunks decode identically.
        assert_eq!(
            decode_chunk(
                &auto_f_zstd.bytes,
                auto_f_zstd.encoding,
                auto_f_zstd.compressed
            )
            .unwrap(),
            correlated_floats
        );
        assert_eq!(
            decode_chunk(
                &plain_f_zstd.bytes,
                ChunkEncoding::PlainFloat,
                plain_f_zstd.compressed
            )
            .unwrap(),
            correlated_floats
        );

        // Incompressible random-bit floats fall back to uncompressed PlainFloat.
        let mut state = 0x1234_5678_9abc_def0u64;
        let random_floats: Vec<Value> = (0..256)
            .map(|_| {
                state ^= state << 13;
                state ^= state >> 7;
                state ^= state << 17;
                // Keep finite by clearing top exponent bit while keeping all other bits chaotic.
                Value::Float(f64::from_bits(state & 0xbfff_ffff_ffff_ffff))
            })
            .collect();
        let auto_rand_f = encode_chunk_auto(&random_floats, true).unwrap();
        assert_eq!(auto_rand_f.encoding, ChunkEncoding::PlainFloat);
        assert!(!auto_rand_f.compressed);

        // 3. DeltaIntByteSplit: full i64 wrapping boundary + monotonic timestamp win.
        let extreme_ints = vec![
            Value::Int(i64::MIN),
            Value::Int(i64::MAX),
            Value::Null,
            Value::Int(i64::MIN + 1),
            Value::Int(0),
            Value::Int(-1),
            Value::Int(i64::MAX - 1),
            Value::Int(i64::MIN),
        ];
        every_flag(&extreme_ints, ChunkEncoding::DeltaIntByteSplit);

        let mut ts = 1_700_000_000_000i64;
        let timestamps: Vec<Value> = (0..1024usize)
            .map(|i| {
                if i % 29 == 0 {
                    Value::Null
                } else {
                    ts += 1_000 + ((i * 17) % 13) as i64;
                    Value::Int(ts)
                }
            })
            .collect();
        let bitpack_ts_zstd =
            encode_chunk_with(&timestamps, ChunkEncoding::BitPackedInt, true).unwrap();
        let plain_ts_zstd = encode_chunk_with(&timestamps, ChunkEncoding::PlainInt, true).unwrap();
        let auto_ts_raw = encode_chunk_auto(&timestamps, false).unwrap();
        let auto_ts_zstd = encode_chunk_auto(&timestamps, true).unwrap();
        assert_eq!(auto_ts_raw.encoding, ChunkEncoding::BitPackedInt);
        assert!(!auto_ts_raw.compressed);
        assert_eq!(auto_ts_zstd.encoding, ChunkEncoding::DeltaIntByteSplit);
        assert!(auto_ts_zstd.compressed);
        assert!(
            auto_ts_zstd.bytes.len() < bitpack_ts_zstd.bytes.len()
                && auto_ts_zstd.bytes.len() < plain_ts_zstd.bytes.len(),
            "DeltaIntByteSplit+zstd ({}) should beat BitPackedInt+zstd ({}) and PlainInt+zstd ({})",
            auto_ts_zstd.bytes.len(),
            bitpack_ts_zstd.bytes.len(),
            plain_ts_zstd.bytes.len()
        );
        assert_eq!(
            decode_chunk(
                &auto_ts_zstd.bytes,
                auto_ts_zstd.encoding,
                auto_ts_zstd.compressed
            )
            .unwrap(),
            timestamps
        );
        assert_eq!(
            decode_chunk(
                &bitpack_ts_zstd.bytes,
                ChunkEncoding::BitPackedInt,
                bitpack_ts_zstd.compressed
            )
            .unwrap(),
            timestamps
        );

        // 4. StringTableSplit: mixed-prefix UTF-8 strings beat StringTable+zstd.
        let topics = ["alpha", "beta", "gamma", "delta", "epsilon", "zeta"];
        let strings: Vec<Value> = (0..1024usize)
            .map(|i| {
                if i % 31 == 0 {
                    Value::Null
                } else if i % 43 == 0 {
                    Value::String(String::new())
                } else {
                    let prefix = topics[i % topics.len()];
                    Value::String(format!(
                        "{prefix}://{}/note-{i:04}-笔记-{}",
                        i % 19,
                        (i * 31) % 997
                    ))
                }
            })
            .collect();
        let plain_s_zstd = encode_chunk_with(&strings, ChunkEncoding::StringTable, true).unwrap();
        let auto_s_raw = encode_chunk_auto(&strings, false).unwrap();
        let auto_s_zstd = encode_chunk_auto(&strings, true).unwrap();
        assert_eq!(auto_s_raw.encoding, ChunkEncoding::StringTable);
        assert!(!auto_s_raw.compressed);
        assert_eq!(auto_s_zstd.encoding, ChunkEncoding::StringTableSplit);
        assert!(auto_s_zstd.compressed);
        assert!(
            auto_s_zstd.bytes.len() < plain_s_zstd.bytes.len(),
            "StringTableSplit+zstd ({}) should beat StringTable+zstd ({})",
            auto_s_zstd.bytes.len(),
            plain_s_zstd.bytes.len()
        );
        assert_eq!(
            decode_chunk(
                &auto_s_zstd.bytes,
                auto_s_zstd.encoding,
                auto_s_zstd.compressed
            )
            .unwrap(),
            strings
        );
        assert_eq!(
            decode_chunk(
                &plain_s_zstd.bytes,
                ChunkEncoding::StringTable,
                plain_s_zstd.compressed
            )
            .unwrap(),
            strings
        );

        // 5. ByteTableSplit: Value::Binary and opaque byte-column paths.
        let byte_rows: Vec<Option<Vec<u8>>> = (0..1024usize)
            .map(|i| {
                if i % 23 == 0 {
                    None
                } else if i % 41 == 0 {
                    Some(Vec::new())
                } else {
                    Some(
                        format!(
                            "{{\"id\":{i},\"kind\":\"{}\",\"score\":{}}}",
                            topics[i % topics.len()],
                            i % 100
                        )
                        .into_bytes(),
                    )
                }
            })
            .collect();
        let bin_values: Vec<Value> = byte_rows
            .iter()
            .map(|row| row.clone().map_or(Value::Null, Value::Binary))
            .collect();

        let plain_b_zstd = encode_chunk_with(&bin_values, ChunkEncoding::ByteTable, true).unwrap();
        let auto_b_raw = encode_chunk_auto(&bin_values, false).unwrap();
        let auto_b_zstd = encode_chunk_auto(&bin_values, true).unwrap();
        assert_eq!(auto_b_raw.encoding, ChunkEncoding::ByteTable);
        assert!(!auto_b_raw.compressed);
        assert_eq!(auto_b_zstd.encoding, ChunkEncoding::ByteTableSplit);
        assert!(auto_b_zstd.compressed);
        assert!(
            auto_b_zstd.bytes.len() < plain_b_zstd.bytes.len(),
            "ByteTableSplit+zstd ({}) should beat ByteTable+zstd ({})",
            auto_b_zstd.bytes.len(),
            plain_b_zstd.bytes.len()
        );
        assert_eq!(
            decode_chunk(
                &auto_b_zstd.bytes,
                auto_b_zstd.encoding,
                auto_b_zstd.compressed
            )
            .unwrap(),
            bin_values
        );

        // Public `encode_byte_chunk` stays paired with `decode_byte_chunk` (always ByteTable).
        let legacy_byte_chunk = encode_byte_chunk(&byte_rows, true).unwrap();
        assert_eq!(legacy_byte_chunk.encoding, ChunkEncoding::ByteTable);
        assert_eq!(
            decode_byte_chunk(&legacy_byte_chunk.bytes, legacy_byte_chunk.compressed).unwrap(),
            byte_rows
        );
        // `encode_byte_chunk_auto` selects ByteTableSplit when compressed and beats legacy ByteTable+zstd.
        let split_byte_chunk = encode_byte_chunk_auto(&byte_rows, true).unwrap();
        assert_eq!(split_byte_chunk.encoding, ChunkEncoding::ByteTableSplit);
        assert!(split_byte_chunk.compressed);
        assert!(split_byte_chunk.bytes.len() < legacy_byte_chunk.bytes.len());
        assert_eq!(
            decode_byte_chunk_with(
                &split_byte_chunk.bytes,
                split_byte_chunk.encoding,
                split_byte_chunk.compressed,
            )
            .unwrap(),
            byte_rows
        );
        // Uncompressed `encode_byte_chunk_auto` stays ByteTable.
        let raw_byte_chunk = encode_byte_chunk_auto(&byte_rows, false).unwrap();
        assert_eq!(raw_byte_chunk.encoding, ChunkEncoding::ByteTable);
        assert!(!raw_byte_chunk.compressed);
    }

    #[test]
    fn split_stream_codecs_reject_corruption_overflow_and_wrong_types() {
        // Wrong value types fail as Unsupported.
        assert!(matches!(
            encode_chunk_with(&[Value::Int(1)], ChunkEncoding::FloatByteSplit, false),
            Err(ColumnGroupError::Unsupported(_))
        ));
        assert!(matches!(
            encode_chunk_with(
                &[Value::Float(1.0)],
                ChunkEncoding::DeltaIntByteSplit,
                false
            ),
            Err(ColumnGroupError::Unsupported(_))
        ));
        assert!(matches!(
            encode_chunk_with(&[Value::Int(1)], ChunkEncoding::StringTableSplit, false),
            Err(ColumnGroupError::Unsupported(_))
        ));
        assert!(matches!(
            encode_chunk_with(
                &[Value::String("a".into())],
                ChunkEncoding::ByteTableSplit,
                false
            ),
            Err(ColumnGroupError::Unsupported(_))
        ));

        // Truncation and trailing garbage bytes fail closed as Corrupt.
        let cases: Vec<(ChunkEncoding, Vec<Value>)> = vec![
            (
                ChunkEncoding::FloatByteSplit,
                vec![Value::Float(1.25), Value::Float(-2.5)],
            ),
            (
                ChunkEncoding::DeltaIntByteSplit,
                vec![Value::Int(100), Value::Int(250)],
            ),
            (
                ChunkEncoding::StringTableSplit,
                vec![Value::String("hello".into()), Value::String("world".into())],
            ),
            (
                ChunkEncoding::ByteTableSplit,
                vec![Value::Binary(vec![1, 2, 3]), Value::Binary(vec![4, 5])],
            ),
        ];
        for (encoding, values) in cases {
            let chunk = encode_chunk_with(&values, encoding, false).unwrap();
            for cut in [0, 4, 8, chunk.bytes.len() - 1] {
                assert!(
                    matches!(
                        decode_chunk(&chunk.bytes[..cut], encoding, false),
                        Err(ColumnGroupError::Corrupt(_))
                    ),
                    "{encoding:?} cut={cut}"
                );
            }
            let mut padded = chunk.bytes.clone();
            padded.push(0);
            assert!(
                matches!(
                    decode_chunk(&padded, encoding, false),
                    Err(ColumnGroupError::Corrupt(_))
                ),
                "{encoding:?} trailing byte"
            );
        }

        // Invalid UTF-8 in StringTableSplit is rejected as Corrupt.
        {
            let mut body = build_all_valid_prelude(1);
            body.extend(2u32.to_le_bytes()); // 4 length planes for count=1
            body.extend([0xff, 0xfe]);
            assert!(matches!(
                decode_chunk(&body, ChunkEncoding::StringTableSplit, false),
                Err(ColumnGroupError::Corrupt(_))
            ));
        }

        // Total u32 length overflow in StringTableSplit and ByteTableSplit is rejected before allocation.
        for encoding in [
            ChunkEncoding::StringTableSplit,
            ChunkEncoding::ByteTableSplit,
        ] {
            let mut body = build_all_valid_prelude(2);
            // Two rows each claiming u32::MAX bytes (transposed across 4 planes of length 2).
            body.extend([0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff]);
            assert!(matches!(
                decode_chunk(&body, encoding, false),
                Err(ColumnGroupError::Corrupt(_))
            ));
            if encoding == ChunkEncoding::ByteTableSplit {
                assert!(matches!(
                    decode_byte_chunk_with(&body, encoding, false),
                    Err(ColumnGroupError::Corrupt(_))
                ));
            }
        }

        // Decoded size exceeding MAX_CHUNK_DECODED_BYTES is rejected before reading payload.
        for encoding in [
            ChunkEncoding::StringTableSplit,
            ChunkEncoding::ByteTableSplit,
        ] {
            let mut body = build_all_valid_prelude(1);
            body.extend(((MAX_CHUNK_DECODED_BYTES as u32) + 1).to_le_bytes());
            assert!(matches!(
                decode_chunk(&body, encoding, false),
                Err(ColumnGroupError::Corrupt(_))
            ));
        }
    }

    #[test]
    fn split_stream_auto_retains_legacy_when_split_loses_on_repeated_and_mixed_readings() {
        // 1. Small mixed-repeat floats (exact compare path <= 512 values):
        //    PlainFloat + zstd-3 beats FloatByteSplit + zstd-3 because the 12-row
        //    repeat forms one contiguous 96-byte LZ77 match in PlainFloat.
        {
            let mut seed = 123_456_789u64;
            let mut values = Vec::new();
            for _ in 0..64 {
                seed = seed.wrapping_mul(6_364_136_223_846_793_005).wrapping_add(1);
                values.push(Value::Float(f64::from_bits(seed)));
            }
            values.extend_from_within(..12);
            assert_eq!(
                encode_chunk_auto(&values, false).unwrap().encoding,
                ChunkEncoding::PlainFloat
            );
            let base = encode_chunk_with(&values, ChunkEncoding::PlainFloat, true).unwrap();
            let forced_split =
                encode_chunk_with(&values, ChunkEncoding::FloatByteSplit, true).unwrap();
            let auto = encode_chunk_auto(&values, true).unwrap();
            assert!(base.compressed);
            assert!(
                base.bytes.len() < forced_split.bytes.len(),
                "fixture expects PlainFloat+zstd ({}) < FloatByteSplit+zstd ({})",
                base.bytes.len(),
                forced_split.bytes.len()
            );
            assert_eq!(auto.encoding, ChunkEncoding::PlainFloat);
            assert!(auto.compressed);
            assert!(
                auto.bytes.len() <= base.bytes.len(),
                "auto ({}) must not exceed PlainFloat+zstd ({})",
                auto.bytes.len(),
                base.bytes.len()
            );
            let decoded = decode_chunk(&auto.bytes, auto.encoding, auto.compressed).unwrap();
            for (a, e) in decoded.iter().zip(&values) {
                match (a, e) {
                    (Value::Float(af), Value::Float(ef)) => assert_eq!(af.to_bits(), ef.to_bits()),
                    _ => assert_eq!(a, e),
                }
            }
        }

        // 2. Large repeated-adjacent floats (bounded probe path > 512 values):
        //    copying the previous [0, 1) reading every fifth row breaks 8-byte LZ77
        //    matches under FloatByteSplit; probe must retain compressed PlainFloat.
        {
            let mut seed = 123_456_789u64;
            let mut values = Vec::with_capacity(4096);
            let mut last = 0.0f64;
            for i in 0..4096usize {
                seed = seed.wrapping_mul(6_364_136_223_846_793_005).wrapping_add(1);
                let v = if i > 0 && i % 5 == 0 {
                    last
                } else {
                    let next = (seed >> 11) as f64 / (1u64 << 53) as f64;
                    last = next;
                    next
                };
                values.push(Value::Float(v));
            }
            let base = encode_chunk_with(&values, ChunkEncoding::PlainFloat, true).unwrap();
            let forced_split =
                encode_chunk_with(&values, ChunkEncoding::FloatByteSplit, true).unwrap();
            let auto = encode_chunk_auto(&values, true).unwrap();
            assert!(base.compressed);
            assert!(
                base.bytes.len() < forced_split.bytes.len(),
                "fixture expects PlainFloat+zstd ({}) < FloatByteSplit+zstd ({})",
                base.bytes.len(),
                forced_split.bytes.len()
            );
            assert_eq!(auto.encoding, ChunkEncoding::PlainFloat);
            assert!(auto.compressed);
            assert_eq!(auto.bytes.len(), base.bytes.len());
            assert_eq!(
                decode_chunk(&auto.bytes, auto.encoding, auto.compressed).unwrap(),
                values
            );
        }

        // 3. Repeated wide integers (both exact-compare and bounded-probe sizes):
        //    auto must never exceed legacy BitPackedInt/PlainInt + zstd or drop compression.
        for count in [128usize, 2048usize] {
            let mut seed = 42_000_001u64;
            let mut ints = Vec::with_capacity(count);
            let mut last = 0i64;
            for i in 0..count {
                seed = seed.wrapping_mul(6_364_136_223_846_793_005).wrapping_add(1);
                let v = if i > 0 && i % 3 == 0 {
                    last
                } else {
                    let next = ((seed >> 16) as i64) - (1i64 << 40);
                    last = next;
                    next
                };
                ints.push(Value::Int(v));
            }
            let raw_plan = encode_chunk_auto(&ints, false).unwrap().encoding;
            let base = encode_chunk_with(&ints, raw_plan, true).unwrap();
            let auto = encode_chunk_auto(&ints, true).unwrap();
            assert!(
                auto.bytes.len() <= base.bytes.len(),
                "count={count} auto({:?}={}B) exceeded base({:?}={}B)",
                auto.encoding,
                auto.bytes.len(),
                base.encoding,
                base.bytes.len()
            );
            assert_eq!(
                decode_chunk(&auto.bytes, auto.encoding, auto.compressed).unwrap(),
                ints
            );
        }

        // 4. Small and large mixed/repeated StringTable and ByteTable (Value + opaque byte chunk):
        //    auto must never exceed legacy StringTable/ByteTable + zstd and must keep compression
        //    enabled whenever legacy compresses (including large-blob tables skipped by probe).
        {
            let mut seed = 777_777_777u64;
            let mut small_blobs: Vec<Option<Vec<u8>>> = Vec::with_capacity(32);
            for i in 0..32usize {
                if i >= 24 {
                    small_blobs.push(small_blobs[i - 24].clone());
                } else {
                    let mut buf = Vec::with_capacity(64);
                    for _ in 0..8 {
                        seed = seed.wrapping_mul(6_364_136_223_846_793_005).wrapping_add(1);
                        buf.extend_from_slice(&seed.to_le_bytes());
                    }
                    small_blobs.push(Some(buf));
                }
            }
            let base_opaque = encode_byte_chunk(&small_blobs, true).unwrap();
            let auto_opaque = encode_byte_chunk_auto(&small_blobs, true).unwrap();
            assert!(base_opaque.compressed);
            assert!(auto_opaque.compressed);
            assert!(auto_opaque.bytes.len() <= base_opaque.bytes.len());
            assert_eq!(
                decode_byte_chunk_with(
                    &auto_opaque.bytes,
                    auto_opaque.encoding,
                    auto_opaque.compressed
                )
                .unwrap(),
                small_blobs
            );

            let small_bin_values: Vec<Value> = small_blobs
                .iter()
                .enumerate()
                .map(|(i, b)| {
                    b.clone().map_or(Value::Null, |mut bytes| {
                        // Keep all 32 values distinct so `select_plan` selects `ByteTable`
                        // rather than `Dictionary`, while preserving 64-byte LZ77 repeats.
                        bytes.push(i as u8);
                        Value::Binary(bytes)
                    })
                })
                .collect();
            assert_eq!(
                encode_chunk_auto(&small_bin_values, false)
                    .unwrap()
                    .encoding,
                ChunkEncoding::ByteTable
            );
            let base_bin =
                encode_chunk_with(&small_bin_values, ChunkEncoding::ByteTable, true).unwrap();
            let auto_bin = encode_chunk_auto(&small_bin_values, true).unwrap();
            assert!(base_bin.compressed);
            assert!(auto_bin.compressed);
            assert!(auto_bin.bytes.len() <= base_bin.bytes.len());
            assert_eq!(
                decode_chunk(&auto_bin.bytes, auto_bin.encoding, auto_bin.compressed).unwrap(),
                small_bin_values
            );

            // Large-blob table (> 2 KiB average): probe skips split without disabling zstd.
            let large_blobs: Vec<Option<Vec<u8>>> = (0..24usize)
                .map(|i| {
                    Some(format!("header-{i:02}:{}", "payload-block-".repeat(200)).into_bytes())
                })
                .collect();
            let base_large = encode_byte_chunk(&large_blobs, true).unwrap();
            let auto_large = encode_byte_chunk_auto(&large_blobs, true).unwrap();
            assert_eq!(auto_large.encoding, ChunkEncoding::ByteTable);
            assert!(auto_large.compressed);
            assert_eq!(auto_large.bytes.len(), base_large.bytes.len());
            assert_eq!(
                decode_byte_chunk_with(
                    &auto_large.bytes,
                    auto_large.encoding,
                    auto_large.compressed
                )
                .unwrap(),
                large_blobs
            );

            // Small mixed/repeated UTF-8 strings: ensure StringTable is selected (distinct
            // prefixes, >16-char alphabet, all unique values) and auto never exceeds StringTable+zstd.
            let alphabet = b"abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789";
            let mut s_seed = 555_123_456u64;
            let mut small_strings: Vec<Value> = Vec::with_capacity(40);
            for i in 0..40usize {
                if i >= 28 {
                    let Value::String(prev) = &small_strings[i - 28] else {
                        unreachable!();
                    };
                    small_strings.push(Value::String(format!("{prev}-{i:02}")));
                } else {
                    let mut s = String::with_capacity(48);
                    for _ in 0..40 {
                        s_seed = s_seed
                            .wrapping_mul(6_364_136_223_846_793_005)
                            .wrapping_add(1);
                        let ch = alphabet[((s_seed >> 32) as usize) % alphabet.len()] as char;
                        s.push(ch);
                    }
                    small_strings.push(Value::String(s));
                }
            }
            assert_eq!(
                encode_chunk_auto(&small_strings, false).unwrap().encoding,
                ChunkEncoding::StringTable
            );
            let base_str =
                encode_chunk_with(&small_strings, ChunkEncoding::StringTable, true).unwrap();
            let auto_str = encode_chunk_auto(&small_strings, true).unwrap();
            assert!(base_str.compressed);
            assert!(auto_str.compressed);
            assert!(auto_str.bytes.len() <= base_str.bytes.len());
            assert_eq!(
                decode_chunk(&auto_str.bytes, auto_str.encoding, auto_str.compressed).unwrap(),
                small_strings
            );
        }
    }

    #[test]
    fn high_level_zstd_chunk_encoding_round_trips_and_rejects_unqualified_levels() {
        use crate::compression::{
            ARCHIVE_COMPRESSION_LEVEL, DEFAULT_COMPRESSION_LEVEL, MAX_QUALIFIED_COMPRESSION_LEVEL,
        };

        // Structured strings and JSON blobs where higher Zstd levels find
        // denser matches across the split-stream payload.
        let topics = ["alpha", "beta", "gamma", "delta", "epsilon", "zeta"];
        let strings: Vec<Value> = (0..1024usize)
            .map(|i| {
                Value::String(format!(
                    "{{\"id\":{i},\"topic\":\"{}\",\"bucket\":{},\"note\":\"archive-entry-{}-shared-context-phrase\"}}",
                    topics[i % topics.len()],
                    i % 29,
                    (i * 37) % 113
                ))
            })
            .collect();
        let floats: Vec<Value> = (0..1024usize)
            .map(|i| Value::Float(((i as f64) * 0.0125).sin() * 100.0))
            .collect();
        let byte_rows: Vec<Option<Vec<u8>>> = (0..512usize)
            .map(|i| {
                if i % 11 == 0 {
                    None
                } else {
                    Some(
                        format!(
                            "{{\"row\":{i},\"kind\":\"{}\",\"payload\":\"repeated-structured-bytes-{}\"}}",
                            topics[i % topics.len()],
                            i % 31
                        )
                        .into_bytes(),
                    )
                }
            })
            .collect();

        let str_default =
            encode_chunk_auto_with_level(&strings, true, DEFAULT_COMPRESSION_LEVEL).unwrap();
        let str_archive =
            encode_chunk_auto_with_level(&strings, true, ARCHIVE_COMPRESSION_LEVEL).unwrap();
        let str_max =
            encode_chunk_auto_with_level(&strings, true, MAX_QUALIFIED_COMPRESSION_LEVEL).unwrap();
        assert!(str_archive.compressed);
        assert!(str_max.compressed);
        assert!(
            str_archive.bytes.len() < str_default.bytes.len(),
            "archive level {} ({} B) should shrink strings below default level {} ({} B)",
            ARCHIVE_COMPRESSION_LEVEL,
            str_archive.bytes.len(),
            DEFAULT_COMPRESSION_LEVEL,
            str_default.bytes.len()
        );
        assert_eq!(
            decode_chunk(
                &str_archive.bytes,
                str_archive.encoding,
                str_archive.compressed
            )
            .unwrap(),
            strings
        );
        assert_eq!(
            decode_chunk(&str_max.bytes, str_max.encoding, str_max.compressed).unwrap(),
            strings
        );

        let float_archive =
            encode_chunk_auto_with_level(&floats, true, ARCHIVE_COMPRESSION_LEVEL).unwrap();
        assert_eq!(float_archive.encoding, ChunkEncoding::FloatByteSplit);
        assert!(float_archive.compressed);
        assert_eq!(
            decode_chunk(
                &float_archive.bytes,
                float_archive.encoding,
                float_archive.compressed
            )
            .unwrap(),
            floats
        );

        let explicit_str = encode_chunk_with_level(
            &strings,
            ChunkEncoding::StringTable,
            true,
            ARCHIVE_COMPRESSION_LEVEL,
        )
        .unwrap();
        assert_eq!(explicit_str.encoding, ChunkEncoding::StringTable);
        assert!(explicit_str.compressed);
        assert_eq!(
            decode_chunk(
                &explicit_str.bytes,
                explicit_str.encoding,
                explicit_str.compressed
            )
            .unwrap(),
            strings
        );

        let bytes_default =
            encode_byte_chunk_auto_with_level(&byte_rows, true, DEFAULT_COMPRESSION_LEVEL).unwrap();
        let bytes_archive =
            encode_byte_chunk_auto_with_level(&byte_rows, true, ARCHIVE_COMPRESSION_LEVEL).unwrap();
        assert!(bytes_archive.compressed);
        assert!(bytes_archive.bytes.len() <= bytes_default.bytes.len());
        assert_eq!(
            decode_byte_chunk_with(
                &bytes_archive.bytes,
                bytes_archive.encoding,
                bytes_archive.compressed
            )
            .unwrap(),
            byte_rows
        );
        let bytes_plain_archive =
            encode_byte_chunk_with_level(&byte_rows, true, ARCHIVE_COMPRESSION_LEVEL).unwrap();
        assert_eq!(bytes_plain_archive.encoding, ChunkEncoding::ByteTable);
        assert_eq!(
            decode_byte_chunk(&bytes_plain_archive.bytes, bytes_plain_archive.compressed).unwrap(),
            byte_rows
        );

        // Unqualified levels must fail closed even on tiny chunks below MIN_COMPRESS_BYTES.
        let tiny = vec![Value::Int(1), Value::Int(2)];
        let tiny_bytes = vec![Some(b"a".to_vec())];
        for invalid in [-1, 0, 20, 22] {
            assert!(matches!(
                encode_chunk_auto_with_level(&tiny, true, invalid),
                Err(ColumnGroupError::Unsupported(_))
            ));
            assert!(matches!(
                encode_chunk_with_level(&tiny, ChunkEncoding::PlainInt, true, invalid),
                Err(ColumnGroupError::Unsupported(_))
            ));
            assert!(matches!(
                encode_byte_chunk_auto_with_level(&tiny_bytes, true, invalid),
                Err(ColumnGroupError::Unsupported(_))
            ));
            assert!(matches!(
                encode_byte_chunk_with_level(&tiny_bytes, true, invalid),
                Err(ColumnGroupError::Unsupported(_))
            ));
            // Disabled compression does not require a qualified level.
            assert!(encode_chunk_auto_with_level(&tiny, false, invalid).is_ok());
            assert!(encode_byte_chunk_auto_with_level(&tiny_bytes, false, invalid).is_ok());
        }
    }
}
