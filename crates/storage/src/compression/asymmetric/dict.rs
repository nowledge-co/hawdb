// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

//! Portable pure-Rust prefix dictionary and shared Huffman tables for the
//! asymmetric codec.
//!
//! A dictionary packs:
//! - Up to `MAX_DICTIONARY_BYTES` (32 KiB) of prefix content ordered so the
//!   highest-value phrases sit at the tail (closest backward LZ77 offset).
//! - Four pre-compiled canonical 11-bit Huffman tables (`tokens`, `offsets_lo`,
//!   `offsets_hi`, `literals`) so small immutable records decode with zero
//!   per-block table header bytes and zero LUT-build overhead.
//! - A deterministic CRC32C checksum and dictionary ID (`id()`) so corrupted
//!   dictionaries and mismatched dictionary IDs fail closed.

use super::codec;
use super::huffman::SharedHuffTable;
use hawdb_integrity::crc32c;
use std::collections::HashMap;
use std::fmt;
use std::io;

/// Maximum prefix content bytes carried by one [`AsymmetricDictionary`].
pub const MAX_DICTIONARY_BYTES: usize = 32 * 1024;

const DICT_MAGIC: &[u8; 4] = b"HWD1";
const DICT_HEADER_BYTES: usize = 8;
const DICT_TABLES_BYTES: usize = 4 * 128;
const DICT_CHECKSUM_BYTES: usize = 4;

/// Trained prefix dictionary + pre-compiled shared Huffman decode LUTs.
#[derive(Clone)]
pub struct AsymmetricDictionary {
    id: u32,
    pub(crate) content: Vec<u8>,
    pub(crate) tok_table: SharedHuffTable,
    pub(crate) off_lo_table: SharedHuffTable,
    pub(crate) off_hi_table: SharedHuffTable,
    pub(crate) lit_table: SharedHuffTable,
}

impl fmt::Debug for AsymmetricDictionary {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("AsymmetricDictionary")
            .field("id", &self.id)
            .field("content_len", &self.content.len())
            .finish()
    }
}

impl AsymmetricDictionary {
    /// Deterministically trains a portable dictionary from representative sample
    /// records (bounded to at most `max_content_bytes.min(MAX_DICTIONARY_BYTES)`).
    pub fn train(samples: &[&[u8]], max_content_bytes: usize) -> Self {
        let cap = max_content_bytes.min(MAX_DICTIONARY_BYTES);
        let content = train_prefix_content(samples, cap);
        let (tok_f, off_lo_f, off_hi_f, lit_f) = codec::collect_dict_histograms(samples, &content);
        let tok_table = SharedHuffTable::from_frequencies(&tok_f);
        let off_lo_table = SharedHuffTable::from_frequencies(&off_lo_f);
        let off_hi_table = SharedHuffTable::from_frequencies(&off_hi_f);
        let lit_table = SharedHuffTable::from_frequencies(&lit_f);
        let id = compute_dict_id(
            &content,
            &tok_table,
            &off_lo_table,
            &off_hi_table,
            &lit_table,
        );
        Self {
            id,
            content,
            tok_table,
            off_lo_table,
            off_hi_table,
            lit_table,
        }
    }

    /// Stable 32-bit CRC32C identifier bound into every dictionary-compressed frame.
    pub const fn id(&self) -> u32 {
        self.id
    }

    /// Length in bytes of the prefix content window.
    pub fn content_len(&self) -> usize {
        self.content.len()
    }

    /// Serializes the dictionary into a self-contained checksummed byte blob
    /// portable across native targets and `wasm32-unknown-unknown`.
    pub fn to_bytes(&self) -> Vec<u8> {
        serialize_dict(
            &self.content,
            &self.tok_table,
            &self.off_lo_table,
            &self.off_hi_table,
            &self.lit_table,
        )
    }

    /// Validates checksum and table invariants, then pre-compiles all four
    /// L1-resident Huffman decode LUTs once.
    pub fn from_bytes(bytes: &[u8]) -> io::Result<Self> {
        let min_len = DICT_HEADER_BYTES + DICT_TABLES_BYTES + DICT_CHECKSUM_BYTES;
        if bytes.len() < min_len || &bytes[0..4] != DICT_MAGIC {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "invalid asymmetric dictionary header",
            ));
        }
        let content_len = usize::try_from(u32::from_le_bytes(
            bytes[4..8].try_into().expect("4 bytes"),
        ))
        .map_err(|_| io::Error::new(io::ErrorKind::InvalidData, "dictionary length overflow"))?;
        let expected_len = min_len.checked_add(content_len).ok_or_else(|| {
            io::Error::new(io::ErrorKind::InvalidData, "dictionary length overflow")
        })?;
        if content_len > MAX_DICTIONARY_BYTES || bytes.len() != expected_len {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "invalid asymmetric dictionary length",
            ));
        }

        let payload_end = bytes.len() - DICT_CHECKSUM_BYTES;
        let stored_crc = u32::from_le_bytes(bytes[payload_end..].try_into().expect("4 bytes"));
        let actual_crc = crc32c(&bytes[..payload_end]).get();
        if stored_crc != actual_crc {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "asymmetric dictionary checksum mismatch",
            ));
        }

        let mut pos = DICT_HEADER_BYTES;
        let mut read_table = || -> io::Result<SharedHuffTable> {
            let mut lengths = [0u8; 256];
            for (i, &packed) in bytes[pos..pos + 128].iter().enumerate() {
                lengths[i * 2] = packed & 0x0F;
                lengths[i * 2 + 1] = packed >> 4;
            }
            pos += 128;
            SharedHuffTable::from_lengths(lengths)
        };
        let tok_table = read_table()?;
        let off_lo_table = read_table()?;
        let off_hi_table = read_table()?;
        let lit_table = read_table()?;
        let content = bytes[pos..payload_end].to_vec();

        Ok(Self {
            id: actual_crc,
            content,
            tok_table,
            off_lo_table,
            off_hi_table,
            lit_table,
        })
    }
}

fn serialize_dict(
    content: &[u8],
    tok_table: &SharedHuffTable,
    off_lo_table: &SharedHuffTable,
    off_hi_table: &SharedHuffTable,
    lit_table: &SharedHuffTable,
) -> Vec<u8> {
    let mut out = Vec::with_capacity(
        DICT_HEADER_BYTES + DICT_TABLES_BYTES + content.len() + DICT_CHECKSUM_BYTES,
    );
    out.extend_from_slice(DICT_MAGIC);
    out.extend_from_slice(&(content.len() as u32).to_le_bytes());
    for tbl in [tok_table, off_lo_table, off_hi_table, lit_table] {
        for &[a, b] in tbl.lengths.as_chunks::<2>().0 {
            out.push((a & 0x0F) | ((b & 0x0F) << 4));
        }
    }
    out.extend_from_slice(content);
    let checksum = crc32c(&out).get();
    out.extend_from_slice(&checksum.to_le_bytes());
    out
}

fn compute_dict_id(
    content: &[u8],
    tok_table: &SharedHuffTable,
    off_lo_table: &SharedHuffTable,
    off_hi_table: &SharedHuffTable,
    lit_table: &SharedHuffTable,
) -> u32 {
    let bytes = serialize_dict(content, tok_table, off_lo_table, off_hi_table, lit_table);
    let payload_end = bytes.len() - DICT_CHECKSUM_BYTES;
    u32::from_le_bytes(bytes[payload_end..].try_into().expect("4 bytes"))
}

/// Deterministic frequent-phrase extractor inspired by Zstd FASTCOVER:
/// scores multi-scale chunks (48B, 24B, 12B) by frequency * saved bytes,
/// removes subsumed fragments, and packs selected phrases in reverse score
/// order so the hottest phrases sit at the tail (closest backward offset).
fn train_prefix_content(samples: &[&[u8]], max_bytes: usize) -> Vec<u8> {
    if samples.is_empty() || max_bytes == 0 {
        return Vec::new();
    }

    let stride = (samples.len() / 256).max(1);
    let mut counts: HashMap<&[u8], u32> = HashMap::new();

    for &sample in samples.iter().step_by(stride) {
        for &win in &[48usize, 24, 12] {
            if sample.len() < win {
                continue;
            }
            let step = (win / 3).max(4);
            let mut pos = 0usize;
            while pos + win <= sample.len() {
                let slice = &sample[pos..pos + win];
                let entry = counts.entry(slice).or_insert(0);
                *entry = entry.saturating_add(1);
                pos += step;
            }
        }
    }

    let mut candidates: Vec<(u64, &[u8])> = counts
        .into_iter()
        .filter_map(|(slice, freq)| {
            if freq < 2 {
                return None;
            }
            let net_gain = u64::from(freq - 1) * (slice.len().saturating_sub(3) as u64);
            Some((net_gain, slice))
        })
        .collect();
    // Tie-break lexicographically by bytes so dictionary training is bit-for-bit
    // deterministic regardless of `HashMap` iteration order.
    candidates.sort_by(|a, b| {
        b.0.cmp(&a.0)
            .then_with(|| b.1.len().cmp(&a.1.len()))
            .then_with(|| a.1.cmp(b.1))
    });

    let mut selected: Vec<&[u8]> = Vec::new();
    let mut total_bytes = 0usize;
    let mut seen_prefix: HashMap<[u8; 8], Vec<usize>> = HashMap::new();

    for &(_, phrase) in &candidates {
        if total_bytes >= max_bytes {
            break;
        }
        let key: [u8; 8] = phrase[..8].try_into().expect("phrase >= 12 bytes");
        let redundant = seen_prefix.get(&key).is_some_and(|indices| {
            indices.iter().any(|&idx| {
                let existing = selected[idx];
                existing.len() >= phrase.len()
                    && existing.windows(phrase.len()).any(|w| w == phrase)
            })
        });
        if redundant {
            continue;
        }
        let idx = selected.len();
        selected.push(phrase);
        total_bytes += phrase.len();
        for start in (0..=phrase.len() - 8).step_by(4) {
            let k: [u8; 8] = phrase[start..start + 8].try_into().expect("8 bytes");
            seen_prefix.entry(k).or_default().push(idx);
        }
    }

    let mut dict = Vec::with_capacity(total_bytes.min(max_bytes));
    for phrase in selected.into_iter().rev() {
        let rem = max_bytes.saturating_sub(dict.len());
        if rem == 0 {
            break;
        }
        if phrase.len() <= rem {
            dict.extend_from_slice(phrase);
        }
    }
    dict
}
