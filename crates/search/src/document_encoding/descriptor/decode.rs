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

//! Fixed-grammar descriptor admission before maps, sets and record vectors.

use crate::build_memory::read::{ReadAdmission, ReaderMemory};
use crate::build_memory::{
    btree_entry_bytes, btree_root_bytes, checked_add as add, checked_mul as mul, MAP_ENTRY_BYTES,
};
use crate::{
    HawDBError, Result, SearchSegmentDescriptor, SearchSegmentDescriptorEntry,
    SearchSegmentFieldSummary,
};
use std::mem::size_of;

const STREAM_READ_BYTES: usize = 8192;
const STREAM_SCRATCH_BASE_BYTES: usize = 64 << 10;
const SEGMENT_RESERVE_BATCH: usize = 256;

#[derive(Debug)]
pub(crate) struct DecodedDescriptor {
    value: SearchSegmentDescriptor,
    // Neither this guard nor the decoded result retains construction execution.
    _memory: Vec<ReaderMemory>,
}

impl std::ops::Deref for DecodedDescriptor {
    type Target = SearchSegmentDescriptor;
    fn deref(&self) -> &Self::Target {
        &self.value
    }
}

impl DecodedDescriptor {
    /// Reader memory admitted for the decoded records; zero when unaccounted.
    pub(crate) fn admitted_bytes(&self) -> u64 {
        use hawdb_core::RuntimeMemoryPermit as _;
        self._memory.iter().map(|memory| memory.bytes()).sum()
    }

    pub(crate) fn decode(text: &str, admission: Option<&ReadAdmission<'_>>) -> Result<Self> {
        let (memory, scratch) = if let Some(admission) = admission {
            let plan = Plan::inspect(text, admission)?;
            (
                vec![admission.retained(plan.retained)?],
                Some(admission.scratch(plan.scratch)?),
            )
        } else {
            (Vec::new(), None)
        };
        // Bound value sets while decoding, including descriptors written
        // before #1746, so a reader never keeps document bodies resident.
        let value = crate::decode_search_segment_descriptor_with_context(
            text,
            admission.map(|context| context.task),
            true,
        );
        if let Some(context) = admission {
            crate::build_control::checkpoint(context.task)?;
        }
        let value = value?;
        drop(scratch);
        Ok(Self {
            value,
            _memory: memory,
        })
    }

    /// Streams and validates a descriptor file for cleanup closure verification
    /// without loading the entire file or retaining field metadata maps/sets.
    pub(crate) fn decode_admitted_file_without_metadata(
        file: &hawdb_storage::file_io::File,
        expected_len: u64,
        expected_file_checksum: u64,
        maximum: u64,
        admission: &ReadAdmission<'_>,
    ) -> Result<(Self, crate::DescriptorHeaderVersion)> {
        use std::io::Read as _;

        admission.require_read_limit(expected_len, maximum)?;
        let _io_scratch = admission.scratch(STREAM_SCRATCH_BASE_BYTES)?;
        let mut extra_scratch = Vec::new();
        let mut reserved_line_bytes = STREAM_SCRATCH_BASE_BYTES / 2;
        let max_line_bytes = usize::try_from(maximum).unwrap_or(usize::MAX);

        let mut memory = vec![admission.retained(size_of::<SearchSegmentDescriptor>())?];
        let mut decoder =
            crate::SearchSegmentDescriptorStreamDecoder::streaming(admission.scratch(0)?);
        let mut file_checksum = hawdb_integrity::Crc32cHasher::new();
        let mut total_read = 0u64;
        let mut line_buf = Vec::<u8>::new();
        let mut pending = Vec::<u8>::new();
        let mut has_pending = false;
        let mut first_line_checked = false;
        let mut header_version = crate::DescriptorHeaderVersion::Legacy;
        let mut accounted_segments = 0usize;

        let ensure_line_scratch = |needed: usize,
                                   reserved: &mut usize,
                                   leases: &mut Vec<hawdb_executor::QueryMemoryLease>|
         -> Result<()> {
            if needed > max_line_bytes {
                return Err(HawDBError::Storage(
                    "search segment descriptor exceeds maximum read length".to_string(),
                ));
            }
            if needed > *reserved {
                let delta = needed - *reserved;
                leases.push(admission.scratch(delta)?);
                *reserved = needed;
            }
            Ok(())
        };

        let check_first_line =
            |raw_line: &[u8],
             first_checked: &mut bool,
             version: &mut crate::DescriptorHeaderVersion| {
                if !*first_checked {
                    *first_checked = true;
                    let line_no_nl = raw_line.strip_suffix(b"\n").unwrap_or(raw_line);
                    *version = if line_no_nl
                        == crate::SEARCH_SEGMENT_DESCRIPTOR_V5_HEADER.as_bytes()
                    {
                        crate::DescriptorHeaderVersion::V5
                    } else if line_no_nl == crate::SEARCH_SEGMENT_DESCRIPTOR_V4_HEADER.as_bytes() {
                        crate::DescriptorHeaderVersion::V4
                    } else {
                        crate::DescriptorHeaderVersion::Legacy
                    };
                }
            };

        let mut feed_body_raw = |raw_line: &[u8]| -> Result<()> {
            check_first_line(raw_line, &mut first_line_checked, &mut header_version);
            let line_str = std::str::from_utf8(raw_line).map_err(|error| {
                HawDBError::or_stop(&error, || {
                    HawDBError::Storage(format!("search segment descriptor is not UTF-8: {error}"))
                })
            })?;
            decoder.hash_body_bytes(raw_line);
            let trimmed = line_str
                .strip_suffix('\n')
                .unwrap_or(line_str)
                .strip_suffix('\r')
                .unwrap_or_else(|| line_str.strip_suffix('\n').unwrap_or(line_str));
            decoder.feed_line(trimmed, Some(admission.task))?;
            if decoder.segment_count() >= accounted_segments + SEGMENT_RESERVE_BATCH {
                let added = decoder.segment_bytes_since(accounted_segments)?;
                accounted_segments = decoder.segment_count();
                if added > 0 {
                    memory.push(admission.retained(added)?);
                }
            }
            Ok(())
        };

        let (final_has_pending, final_line_empty) =
            admission.with_read_scope(file, expected_len, maximum, |reader| {
                let mut buf = [0u8; STREAM_READ_BYTES];
                loop {
                    crate::build_control::checkpoint(admission.task)?;
                    let count = match reader.read(&mut buf) {
                        Err(error) if error.kind() == std::io::ErrorKind::Interrupted => continue,
                        result => result?,
                    };
                    if count == 0 {
                        break;
                    }
                    if count as u64 > expected_len - total_read {
                        return Err(HawDBError::Storage(
                            "search segment descriptor grew during read".into(),
                        ));
                    }
                    total_read += count as u64;
                    file_checksum.update(&buf[..count]);
                    let mut rest = &buf[..count];
                    while let Some(pos) = rest.iter().position(|&b| b == b'\n') {
                        let part = &rest[..=pos];
                        let needed = pending.len().saturating_add(line_buf.len() + part.len());
                        ensure_line_scratch(needed, &mut reserved_line_bytes, &mut extra_scratch)?;
                        line_buf.extend_from_slice(part);
                        if has_pending {
                            feed_body_raw(&pending)?;
                            pending.clear();
                        }
                        std::mem::swap(&mut pending, &mut line_buf);
                        has_pending = true;
                        rest = &rest[pos + 1..];
                    }
                    if !rest.is_empty() {
                        let needed = pending.len().saturating_add(line_buf.len() + rest.len());
                        ensure_line_scratch(needed, &mut reserved_line_bytes, &mut extra_scratch)?;
                        line_buf.extend_from_slice(rest);
                    }
                }
                if total_read != expected_len {
                    return Err(HawDBError::Storage(
                        "search segment descriptor ended before expected length".into(),
                    ));
                }
                if file_checksum.finish() != expected_file_checksum {
                    return Err(HawDBError::SearchProjectionIntegrity {
                        detail: "reader range checksum mismatch".into(),
                        artifact: None,
                    });
                }
                if !line_buf.is_empty() && has_pending {
                    feed_body_raw(&pending)?;
                    pending.clear();
                    return Ok((false, false));
                }
                Ok((has_pending, line_buf.is_empty()))
            })?;

        let last_raw: &[u8] = if !final_line_empty {
            &line_buf
        } else if final_has_pending {
            &pending
        } else {
            return Err(HawDBError::Storage(
                "search projection missing checksum footer".to_string(),
            ));
        };
        if !first_line_checked {
            // Single-line (missing \n) cannot match the multi-line V4/V5 headers.
            header_version = crate::DescriptorHeaderVersion::Legacy;
        }
        let last_str = std::str::from_utf8(last_raw).map_err(|error| {
            HawDBError::or_stop(&error, || {
                HawDBError::Storage(format!("search segment descriptor is not UTF-8: {error}"))
            })
        })?;
        let (tail_body, inner_checksum) = crate::split_checksum(last_str)?;
        if !tail_body.is_empty() {
            decoder.hash_body_bytes(tail_body.as_bytes());
            for line in tail_body.lines() {
                decoder.feed_line(line, Some(admission.task))?;
            }
        }
        let remaining_bytes = decoder.segment_bytes_since(accounted_segments)?;
        let value = decoder.finish(inner_checksum)?;
        if remaining_bytes > 0 {
            memory.push(admission.retained(remaining_bytes)?);
        }
        drop(extra_scratch);
        Ok((
            Self {
                value,
                _memory: memory,
            },
            header_version,
        ))
    }
}

struct Plan {
    retained: usize,
    scratch: usize,
}

impl Plan {
    fn inspect(text: &str, admission: &ReadAdmission<'_>) -> Result<Self> {
        let mut records = 0;
        let mut fields = 0;
        let mut typed_fields = 0;
        let mut values = 0;
        let mut value_sets = 0;
        let mut largest = 0;
        let mut line_bytes = 0;
        let mut prefix = [0; 8];
        let mut prefix_len = 0;
        let mut is_field = false;
        let mut column = 0;
        // Value columns the bounded decode omits retain no strings (#1746).
        let mut omitted = OmittedValues::default();
        let mut value_column = ValueColumn::default();
        // Inspect actual bytes between checkpoints, including a single huge
        // line/value. No tab/line split table or token is allocated here.
        for chunk in text.as_bytes().chunks(8192) {
            admission
                .checkpoint()
                .map_err(HawDBError::RuntimeTaskStopped)?;
            for &byte in chunk {
                if byte == b'\n' {
                    if is_field && column == 3 {
                        value_column.finish(&mut omitted);
                    }
                    largest = largest.max(line_bytes);
                    line_bytes = 0;
                    prefix_len = 0;
                    is_field = false;
                    column = 0;
                    continue;
                }
                line_bytes += 1;
                if prefix_len < prefix.len() {
                    prefix[prefix_len] = byte;
                    prefix_len += 1;
                    if prefix_len == 6 && &prefix[..6] == b"field\t" {
                        fields = add(fields, 1)?;
                        is_field = true;
                    } else if prefix_len == 6 && &prefix[..6] == b"typed\t" {
                        typed_fields = add(typed_fields, 1)?;
                    } else if prefix_len == 8 && &prefix == b"segment\t" {
                        records = add(records, 1)?;
                    }
                }
                if is_field {
                    if byte == b'\t' {
                        if column == 3 {
                            value_column.finish(&mut omitted);
                        }
                        column += 1;
                    } else if column == 3 {
                        // An empty column decodes to an empty set. Any other
                        // column holds one value more than its commas.
                        if value_column.hex_bytes == 0 {
                            values = add(values, 1)?;
                            value_sets = add(value_sets, 1)?;
                        }
                        if byte == b',' {
                            values = add(values, 1)?;
                            value_column.next_value();
                        } else {
                            value_column.byte();
                        }
                    }
                }
            }
        }
        if is_field && column == 3 {
            value_column.finish(&mut omitted);
        }
        largest = largest.max(line_bytes);
        let text_bytes = text.len().saturating_sub(omitted.bytes);
        let values = values.saturating_sub(omitted.values);
        // The fixed table avoids a transient Vec proportional to excess tabs.
        // Every owned key/value comes from hex bytes in this input. Counting
        // duplicate field/value records also covers replacement overlap.
        let vector = mul(add(records, 4)?, size_of::<SearchSegmentDescriptorEntry>())?;
        // Node bytes of the decoded trees: one field map per segment and one
        // value set per non-empty column. Their strings are in `text_bytes`.
        let field_maps = add(
            mul(
                records,
                btree_root_bytes(size_of::<String>(), size_of::<SearchSegmentFieldSummary>()),
            )?,
            mul(
                fields,
                btree_entry_bytes(size_of::<String>(), size_of::<SearchSegmentFieldSummary>()),
            )?,
        )?;
        let sets = add(
            mul(value_sets, btree_root_bytes(size_of::<String>(), 0))?,
            mul(values, btree_entry_bytes(size_of::<String>(), 0))?,
        )?;
        let typed = mul(
            typed_fields,
            add(
                add(
                    MAP_ENTRY_BYTES,
                    size_of::<crate::typed_predicates::TypedFieldSynopsis>(),
                )?,
                add(MAP_ENTRY_BYTES, size_of::<(u32, bool, u8)>())?,
            )?,
        )?;
        let retained = [
            text_bytes,
            mul(vector, 2)?,
            field_maps,
            sets,
            typed,
            size_of::<SearchSegmentDescriptor>(),
        ]
        .into_iter()
        .try_fold(0, add)?;
        let scratch = add(add(vector, mul(largest, 2)?)?, 4096)?;
        Ok(Self { retained, scratch })
    }
}

/// Hex bytes and value records of columns the bounded decode omits.
#[derive(Default)]
struct OmittedValues {
    bytes: usize,
    values: usize,
}

/// One field line's value column, measured as the bounded decode measures it.
#[derive(Default)]
struct ValueColumn {
    hex_bytes: usize,
    value_hex_bytes: usize,
    value_bytes: usize,
    largest_value_bytes: usize,
    values: usize,
}

impl ValueColumn {
    fn byte(&mut self) {
        self.hex_bytes += 1;
        self.value_hex_bytes += 1;
    }

    fn next_value(&mut self) {
        self.hex_bytes += 1;
        self.end_value();
    }

    fn end_value(&mut self) {
        let bytes = self.value_hex_bytes / 2;
        self.value_bytes = self.value_bytes.saturating_add(bytes);
        self.largest_value_bytes = self.largest_value_bytes.max(bytes);
        self.value_hex_bytes = 0;
        self.values += 1;
    }

    fn finish(&mut self, omitted: &mut OmittedValues) {
        self.end_value();
        if self.largest_value_bytes > crate::SEARCH_SEGMENT_VALUE_SUMMARY_MAX_VALUE_BYTES
            || self.value_bytes > crate::SEARCH_SEGMENT_VALUE_SUMMARY_MAX_FIELD_BYTES
        {
            omitted.bytes = omitted.bytes.saturating_add(self.hex_bytes);
            omitted.values = omitted.values.saturating_add(self.values);
        }
        *self = Self::default();
    }
}

#[cfg(test)]
mod tests;
