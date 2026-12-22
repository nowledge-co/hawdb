// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

//! Pure-Rust misa77-inspired split-stream WORM (Write-Once, Read-Many) codec
//! with optimal-parse LZ77, 4-way L1 canonical Huffman, portable prefix
//! dictionary + shared Huffman tables, strictly 0-alloc decode into caller
//! buffers, and native `wasm32-unknown-unknown` compatibility (zero C deps).

use super::dict::AsymmetricDictionary;
use super::huffman::{self, SharedHuffTable};
use std::fmt;
use std::io;

/// Independent block size (`128 KiB`). Bounds peak decoder scratch memory to
/// `~260 KiB` regardless of frame size.
pub const BLOCK_SIZE: usize = 128 * 1024;

const FRAME_MAGIC: [u8; 2] = *b"HA";
const FRAME_VERSION: u8 = 1;
const FLAG_VERSION_MASK: u8 = 0x0F;
const FLAG_HAS_DICT: u8 = 0x10;
const FLAG_RESERVED_MASK: u8 = 0xE0;

const WINDOW_SIZE: usize = 65_535;
const MIN_MATCH: usize = 4;
const MAX_MATCH: usize = 512;
const HASH_BITS: usize = 16;
const HASH_SIZE: usize = 1 << HASH_BITS;
const MAX_CHAIN: usize = 96;

const BLOCK_RAW: u8 = 0;
const BLOCK_FAST: u8 = 1;
const BLOCK_COMPACT: u8 = 2;

/// Encoding profile for the asymmetric WORM codec.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AsymmetricMode {
    /// Split-stream optimal-parse LZ77 without entropy coding (very fast decode,
    /// moderate compression ratio).
    Fast,
    /// Entropy-aware optimal-parse LZ77 + split offsets + 4-way L1 Huffman
    /// (high compression ratio, fast L1-resident decode). Uses shared dictionary
    /// Huffman tables when an [`AsymmetricDictionary`] is supplied and smaller.
    Compact,
}

/// Parsed metadata prefix of a compressed asymmetric frame.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct AsymmetricFrameHeader {
    pub version: u8,
    pub dict_id: Option<u32>,
    pub uncompressed_len: u64,
    pub header_bytes: usize,
}

/// Parses the frame header in O(1) without allocating, allowing callers to
/// verify `dict_id` and enforce memory admission against `uncompressed_len`
/// before allocating a decode buffer.
pub fn parse_frame_header(compressed: &[u8]) -> io::Result<AsymmetricFrameHeader> {
    if compressed.len() < 3 || compressed[0..2] != FRAME_MAGIC {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "invalid asymmetric frame magic",
        ));
    }
    let flags = compressed[2];
    if flags & FLAG_RESERVED_MASK != 0 {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "asymmetric frame sets reserved header flags",
        ));
    }
    let version = flags & FLAG_VERSION_MASK;
    if version != FRAME_VERSION {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!("unsupported asymmetric frame version {version}"),
        ));
    }
    let mut pos = 3usize;
    let dict_id = if flags & FLAG_HAS_DICT != 0 {
        if compressed.len() < pos + 4 {
            return Err(io::Error::new(
                io::ErrorKind::UnexpectedEof,
                "truncated asymmetric frame dictionary id",
            ));
        }
        let id = u32::from_le_bytes(compressed[pos..pos + 4].try_into().expect("4 bytes"));
        pos += 4;
        Some(id)
    } else {
        None
    };
    let uncompressed_len = read_varint_u64(compressed, &mut pos)?;
    Ok(AsymmetricFrameHeader {
        version,
        dict_id,
        uncompressed_len,
        header_bytes: pos,
    })
}

/// Reusable fixed-capacity decoder workspace (`~260 KiB`) that performs zero
/// heap allocations across [`Self::decode_into`] / [`Self::decode_with_dict_into`] calls.
pub struct AsymmetricDecoder {
    lut: Box<[u16; huffman::LUT_SIZE]>,
    tokens: Vec<u8>,
    offsets_lo: Vec<u8>,
    offsets_hi: Vec<u8>,
    extra: Vec<u8>,
    literals: Vec<u8>,
}

impl fmt::Debug for AsymmetricDecoder {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("AsymmetricDecoder")
            .field("scratch_bytes", &self.scratch_bytes())
            .finish()
    }
}

impl Default for AsymmetricDecoder {
    fn default() -> Self {
        Self::new()
    }
}

impl AsymmetricDecoder {
    pub fn new() -> Self {
        let max_seqs = BLOCK_SIZE / MIN_MATCH;
        Self {
            lut: huffman::make_lut(),
            tokens: Vec::with_capacity(max_seqs),
            offsets_lo: Vec::with_capacity(max_seqs),
            offsets_hi: Vec::with_capacity(max_seqs),
            extra: Vec::with_capacity(max_seqs),
            literals: Vec::with_capacity(BLOCK_SIZE),
        }
    }

    /// Total heap capacity retained by this reusable decoder workspace.
    pub fn scratch_bytes(&self) -> usize {
        size_of::<[u16; huffman::LUT_SIZE]>()
            + self.tokens.capacity()
            + self.offsets_lo.capacity()
            + self.offsets_hi.capacity()
            + self.extra.capacity()
            + self.literals.capacity()
    }

    /// Decodes a standalone frame into `out` with zero heap allocations.
    pub fn decode_into(&mut self, compressed: &[u8], out: &mut [u8]) -> io::Result<usize> {
        self.decode_with_dict_into(compressed, None, out)
    }

    /// Decodes a frame into `out` with zero heap allocations, validating any
    /// dictionary ID binding in the frame header before decoding.
    pub fn decode_with_dict_into(
        &mut self,
        compressed: &[u8],
        dict: Option<&AsymmetricDictionary>,
        out: &mut [u8],
    ) -> io::Result<usize> {
        let header = parse_frame_header(compressed)?;
        let expected_dict_id = dict.map(AsymmetricDictionary::id);
        if header.dict_id != expected_dict_id {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "asymmetric frame dictionary id mismatch",
            ));
        }
        let total_len = usize::try_from(header.uncompressed_len).map_err(|_| {
            io::Error::new(
                io::ErrorKind::InvalidData,
                "asymmetric frame length exceeds target address space",
            )
        })?;
        if total_len > out.len() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "output buffer smaller than uncompressed frame length",
            ));
        }

        let prefix: &[u8] = dict.map_or(&[], |d| d.content.as_slice());
        let mut pos = header.header_bytes;
        let mut out_pos = 0usize;

        while out_pos < total_len {
            let mode = *compressed.get(pos).ok_or_else(|| {
                io::Error::new(io::ErrorKind::UnexpectedEof, "truncated block header")
            })?;
            pos += 1;
            let block_len = read_varint_usize(compressed, &mut pos)?;
            let next_out_pos = out_pos.checked_add(block_len).ok_or_else(|| {
                io::Error::new(io::ErrorKind::InvalidData, "block output length overflow")
            })?;
            if block_len == 0 || block_len > BLOCK_SIZE || next_out_pos > total_len {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "invalid asymmetric block length",
                ));
            }
            let block_out = &mut out[out_pos..next_out_pos];

            match mode {
                BLOCK_RAW => {
                    let end = pos.checked_add(block_len).ok_or_else(|| {
                        io::Error::new(io::ErrorKind::InvalidData, "raw block offset overflow")
                    })?;
                    if end > compressed.len() {
                        return Err(io::Error::new(
                            io::ErrorKind::UnexpectedEof,
                            "truncated raw block",
                        ));
                    }
                    block_out.copy_from_slice(&compressed[pos..end]);
                    pos = end;
                }
                BLOCK_FAST => {
                    let seq_count = read_varint_usize(compressed, &mut pos)?;
                    let extra_len = read_varint_usize(compressed, &mut pos)?;
                    let lit_len = read_varint_usize(compressed, &mut pos)?;
                    let max_seqs = block_len / MIN_MATCH;
                    if seq_count > max_seqs || extra_len > max_seqs || lit_len > block_len {
                        return Err(io::Error::new(
                            io::ErrorKind::InvalidData,
                            "fast block substream exceeds block bound",
                        ));
                    }
                    let off_bytes = seq_count.checked_mul(2).ok_or_else(|| {
                        io::Error::new(io::ErrorKind::InvalidData, "offset length overflow")
                    })?;
                    let total_sub = seq_count
                        .checked_add(off_bytes)
                        .and_then(|v| v.checked_add(extra_len))
                        .and_then(|v| v.checked_add(lit_len))
                        .ok_or_else(|| {
                            io::Error::new(io::ErrorKind::InvalidData, "substream length overflow")
                        })?;
                    let end = pos.checked_add(total_sub).ok_or_else(|| {
                        io::Error::new(io::ErrorKind::InvalidData, "fast block offset overflow")
                    })?;
                    if end > compressed.len() {
                        return Err(io::Error::new(
                            io::ErrorKind::UnexpectedEof,
                            "truncated fast block",
                        ));
                    }
                    let tokens = &compressed[pos..pos + seq_count];
                    pos += seq_count;
                    let offsets = &compressed[pos..pos + off_bytes];
                    pos += off_bytes;
                    let extra = &compressed[pos..pos + extra_len];
                    pos += extra_len;
                    let literals = &compressed[pos..pos + lit_len];
                    pos += lit_len;

                    replay_split_streams(
                        prefix,
                        tokens,
                        Some(offsets),
                        None,
                        extra,
                        literals,
                        block_out,
                    )?;
                }
                BLOCK_COMPACT => {
                    let seq_count = read_varint_usize(compressed, &mut pos)?;
                    let extra_len = read_varint_usize(compressed, &mut pos)?;
                    let lit_len = read_varint_usize(compressed, &mut pos)?;
                    let max_seqs = block_len / MIN_MATCH;
                    if seq_count > max_seqs || extra_len > max_seqs || lit_len > block_len {
                        return Err(io::Error::new(
                            io::ErrorKind::InvalidData,
                            "compact block substream exceeds block bound",
                        ));
                    }
                    let mut clens = [0usize; 5];
                    for c in &mut clens {
                        *c = read_varint_usize(compressed, &mut pos)?;
                    }
                    let total_comp: usize = clens
                        .iter()
                        .try_fold(0usize, |a, &b| a.checked_add(b))
                        .ok_or_else(|| {
                            io::Error::new(io::ErrorKind::InvalidData, "compressed length overflow")
                        })?;
                    let end = pos.checked_add(total_comp).ok_or_else(|| {
                        io::Error::new(io::ErrorKind::InvalidData, "compact block offset overflow")
                    })?;
                    if end > compressed.len() {
                        return Err(io::Error::new(
                            io::ErrorKind::UnexpectedEof,
                            "truncated compact block",
                        ));
                    }
                    let c_tok = &compressed[pos..pos + clens[0]];
                    pos += clens[0];
                    let c_off_lo = &compressed[pos..pos + clens[1]];
                    pos += clens[1];
                    let c_off_hi = &compressed[pos..pos + clens[2]];
                    pos += clens[2];
                    let c_ext = &compressed[pos..pos + clens[3]];
                    pos += clens[3];
                    let c_lit = &compressed[pos..pos + clens[4]];
                    pos += clens[4];

                    self.tokens.resize(seq_count, 0);
                    self.offsets_lo.resize(seq_count, 0);
                    self.offsets_hi.resize(seq_count, 0);
                    self.extra.resize(extra_len, 0);
                    self.literals.resize(lit_len, 0);

                    huffman::decompress_stream(
                        c_tok,
                        &mut self.tokens,
                        dict.map(|d| &d.tok_table),
                        &mut self.lut,
                    )?;
                    huffman::decompress_stream(
                        c_off_lo,
                        &mut self.offsets_lo,
                        dict.map(|d| &d.off_lo_table),
                        &mut self.lut,
                    )?;
                    huffman::decompress_stream(
                        c_off_hi,
                        &mut self.offsets_hi,
                        dict.map(|d| &d.off_hi_table),
                        &mut self.lut,
                    )?;
                    huffman::decompress_stream(c_ext, &mut self.extra, None, &mut self.lut)?;
                    huffman::decompress_stream(
                        c_lit,
                        &mut self.literals,
                        dict.map(|d| &d.lit_table),
                        &mut self.lut,
                    )?;

                    replay_split_streams(
                        prefix,
                        &self.tokens,
                        None,
                        Some((&self.offsets_lo, &self.offsets_hi)),
                        &self.extra,
                        &self.literals,
                        block_out,
                    )?;
                }
                _ => {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidData,
                        "unknown asymmetric block mode",
                    ));
                }
            }
            out_pos = next_out_pos;
        }

        if pos != compressed.len() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "trailing bytes after asymmetric frame",
            ));
        }
        Ok(total_len)
    }

    /// Decodes a standalone frame into a newly allocated buffer, refusing any
    /// frame whose declared length exceeds `max_decoded_bytes` before allocating.
    pub fn decode_bounded(
        &mut self,
        compressed: &[u8],
        max_decoded_bytes: usize,
    ) -> io::Result<Vec<u8>> {
        self.decode_with_dict_bounded(compressed, None, max_decoded_bytes)
    }

    /// Decodes a frame (with optional dictionary) into a newly allocated buffer,
    /// enforcing `max_decoded_bytes` before allocation.
    pub fn decode_with_dict_bounded(
        &mut self,
        compressed: &[u8],
        dict: Option<&AsymmetricDictionary>,
        max_decoded_bytes: usize,
    ) -> io::Result<Vec<u8>> {
        let header = parse_frame_header(compressed)?;
        let expected_dict_id = dict.map(AsymmetricDictionary::id);
        if header.dict_id != expected_dict_id {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "asymmetric frame dictionary id mismatch",
            ));
        }
        let total_len = usize::try_from(header.uncompressed_len).map_err(|_| {
            io::Error::new(
                io::ErrorKind::InvalidData,
                "asymmetric frame length exceeds target address space",
            )
        })?;
        if total_len > max_decoded_bytes {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                format!(
                    "asymmetric frame declares {total_len} bytes, exceeding limit {max_decoded_bytes}"
                ),
            ));
        }
        let mut out = vec![0u8; total_len];
        let written = self.decode_with_dict_into(compressed, dict, &mut out)?;
        debug_assert_eq!(written, total_len);
        Ok(out)
    }
}

/// Compresses `input` into a standalone asymmetric frame.
pub fn encode(input: &[u8], mode: AsymmetricMode) -> Vec<u8> {
    encode_with_dict(input, mode, None)
}

/// Compresses `input` into an asymmetric frame, optionally binding and seeding
/// with `dict` (prefix matches + shared pre-trained Huffman tables).
pub fn encode_with_dict(
    input: &[u8],
    mode: AsymmetricMode,
    dict: Option<&AsymmetricDictionary>,
) -> Vec<u8> {
    let mut out = Vec::with_capacity(input.len() / 2 + 32);
    out.extend_from_slice(&FRAME_MAGIC);
    let mut flags = FRAME_VERSION;
    if dict.is_some() {
        flags |= FLAG_HAS_DICT;
    }
    out.push(flags);
    if let Some(d) = dict {
        out.extend_from_slice(&d.id().to_le_bytes());
    }
    write_varint_u64(input.len() as u64, &mut out);
    for chunk in input.chunks(BLOCK_SIZE) {
        encode_block(chunk, mode, dict, &mut out);
    }
    out
}

/// Convenience one-shot bounded decoder for standalone frames.
pub fn decode_bounded(compressed: &[u8], max_decoded_bytes: usize) -> io::Result<Vec<u8>> {
    let mut decoder = AsymmetricDecoder::new();
    decoder.decode_bounded(compressed, max_decoded_bytes)
}

/// Convenience one-shot bounded decoder for frames compressed with an optional dictionary.
pub fn decode_with_dict_bounded(
    compressed: &[u8],
    dict: Option<&AsymmetricDictionary>,
    max_decoded_bytes: usize,
) -> io::Result<Vec<u8>> {
    let mut decoder = AsymmetricDecoder::new();
    decoder.decode_with_dict_bounded(compressed, dict, max_decoded_bytes)
}

#[derive(Clone, Copy)]
struct Match {
    offset: u16,
    len: u16,
}

#[derive(Clone, Copy)]
struct CostModel {
    lit_bits: [u16; 256],
    off_hi_bits: [u16; 256],
    off_lo_bits: [u16; 256],
    seq_base_bits: u32,
}

impl CostModel {
    fn fast_byte_model() -> Self {
        Self {
            lit_bits: [64; 256],
            off_hi_bits: [64; 256],
            off_lo_bits: [64; 256],
            seq_base_bits: 64 + 24,
        }
    }

    fn compact_initial() -> Self {
        Self {
            lit_bits: [48; 256],
            off_hi_bits: [40; 256],
            off_lo_bits: [64; 256],
            seq_base_bits: 56,
        }
    }

    fn from_dict(dict: &AsymmetricDictionary) -> Self {
        let to_bits = |t: &SharedHuffTable| -> [u16; 256] {
            let mut out = [88u16; 256];
            for (i, &l) in t.lengths.iter().enumerate() {
                out[i] = u16::from(l.max(1)) * 8;
            }
            out
        };
        Self {
            lit_bits: to_bits(&dict.lit_table),
            off_lo_bits: to_bits(&dict.off_lo_table),
            off_hi_bits: to_bits(&dict.off_hi_table),
            seq_base_bits: 44,
        }
    }

    fn from_histograms(
        lit_freq: &[u32; 256],
        off_lo_freq: &[u32; 256],
        off_hi_freq: &[u32; 256],
        tok_freq: &[u32; 256],
    ) -> Self {
        fn table_from_freq(freqs: &[u32; 256], default_bits: u16) -> [u16; 256] {
            let total: u64 = freqs.iter().map(|&f| u64::from(f)).sum();
            if total == 0 {
                return [default_bits; 256];
            }
            let total_f = total as f64;
            let mut out = [default_bits; 256];
            for (i, &f) in freqs.iter().enumerate() {
                if f > 0 {
                    let bits = (total_f / f64::from(f)).log2().clamp(1.0, 11.0);
                    out[i] = (bits * 8.0).round() as u16;
                } else {
                    out[i] = 11 * 8;
                }
            }
            out
        }

        let tok_total: u64 = tok_freq.iter().map(|&f| u64::from(f)).sum();
        let avg_tok_bits = if tok_total > 0 {
            let total_f = tok_total as f64;
            let entropy: f64 = tok_freq
                .iter()
                .filter(|&&f| f > 0)
                .map(|&f| {
                    let p = f64::from(f) / total_f;
                    -p * p.log2()
                })
                .sum();
            (entropy.clamp(2.0, 8.0) * 8.0).round() as u32
        } else {
            56
        };

        Self {
            lit_bits: table_from_freq(lit_freq, 56),
            off_lo_bits: table_from_freq(off_lo_freq, 64),
            off_hi_bits: table_from_freq(off_hi_freq, 48),
            seq_base_bits: avg_tok_bits + 4,
        }
    }

    #[inline(always)]
    fn extra_len_bits(extra: usize) -> u32 {
        if extra < 15 {
            0
        } else {
            let rem = extra - 15;
            ((rem / 255) + 1) as u32 * 56
        }
    }
}

#[inline(always)]
fn hash4(data: &[u8], pos: usize) -> usize {
    let v = u32::from_le_bytes(data[pos..pos + 4].try_into().expect("4 bytes"));
    ((v.wrapping_mul(2_654_435_761)) >> (32 - HASH_BITS)) as usize
}

/// Finds Pareto-best matches at every position of `block`, optionally seeded
/// with `prefix_dict` logically placed immediately before `block[0]`.
fn find_matches_with_prefix(prefix_dict: &[u8], block: &[u8]) -> (Vec<u32>, Vec<Match>) {
    let dlen = prefix_dict.len();
    let n = block.len();
    let total = dlen + n;

    let combined_owned: Vec<u8>;
    let buf: &[u8] = if dlen == 0 {
        block
    } else {
        combined_owned = [prefix_dict, block].concat();
        &combined_owned
    };

    let mut head = vec![u32::MAX; HASH_SIZE];
    let mut prev = vec![u32::MAX; total];

    if dlen >= MIN_MATCH {
        for (pos, prev_slot) in prev.iter_mut().enumerate().take(dlen - MIN_MATCH + 1) {
            let h = hash4(buf, pos);
            *prev_slot = head[h];
            head[h] = pos as u32;
        }
    }

    let mut match_starts = Vec::with_capacity(n + 1);
    let mut matches = Vec::with_capacity(n * 2);

    for rel in 0..n {
        let pos = dlen + rel;
        match_starts.push(matches.len() as u32);
        if pos + MIN_MATCH > total {
            continue;
        }
        let h = hash4(buf, pos);
        let mut cand = head[h];
        prev[pos] = cand;
        head[h] = pos as u32;

        let max_len = (total - pos).min(MAX_MATCH);
        let mut best_len = MIN_MATCH - 1;
        let mut steps = 0usize;
        let cur4 = u32::from_le_bytes(buf[pos..pos + 4].try_into().expect("4 bytes"));

        while cand != u32::MAX && steps < MAX_CHAIN {
            let c = cand as usize;
            let offset = pos - c;
            if offset > WINDOW_SIZE {
                break;
            }
            steps += 1;
            let cand4 = u32::from_le_bytes(buf[c..c + 4].try_into().expect("4 bytes"));
            if cand4 == cur4 && (best_len < MIN_MATCH || buf[c + best_len] == buf[pos + best_len]) {
                let mut len = 4;
                while len + 8 <= max_len {
                    let a =
                        u64::from_le_bytes(buf[c + len..c + len + 8].try_into().expect("8 bytes"));
                    let b = u64::from_le_bytes(
                        buf[pos + len..pos + len + 8].try_into().expect("8 bytes"),
                    );
                    let diff = a ^ b;
                    if diff != 0 {
                        len += (diff.trailing_zeros() / 8) as usize;
                        break;
                    }
                    len += 8;
                }
                while len < max_len && buf[c + len] == buf[pos + len] {
                    len += 1;
                }
                if len > best_len {
                    best_len = len;
                    matches.push(Match {
                        offset: offset as u16,
                        len: len as u16,
                    });
                    if best_len == max_len {
                        break;
                    }
                }
            }
            cand = prev[c];
        }
    }
    match_starts.push(matches.len() as u32);
    (match_starts, matches)
}

struct ParsedStreams {
    tokens: Vec<u8>,
    offsets: Vec<u16>,
    extra: Vec<u8>,
    literals: Vec<u8>,
}

fn optimal_parse(
    block: &[u8],
    match_starts: &[u32],
    matches: &[Match],
    model: &CostModel,
) -> ParsedStreams {
    let n = block.len();
    let mut dp_cost = vec![u32::MAX / 2; n + 1];
    let mut choice_len = vec![0u16; n];
    let mut choice_off = vec![0u16; n];

    dp_cost[n] = 0;

    for i in (0..n).rev() {
        let mut best = u32::from(model.lit_bits[usize::from(block[i])]) + dp_cost[i + 1];
        let mut best_len = 0u16;
        let mut best_off = 0u16;

        let start = match_starts[i] as usize;
        let end = match_starts[i + 1] as usize;
        for m in &matches[start..end] {
            let off = m.offset;
            let off_bits = u32::from(model.off_lo_bits[usize::from((off & 0xFF) as u8)])
                + u32::from(model.off_hi_bits[usize::from((off >> 8) as u8)]);
            let mlen = usize::from(m.len);

            let eval_max = mlen.min(20);
            for len in MIN_MATCH..=eval_max {
                let extra_bits = CostModel::extra_len_bits(len - MIN_MATCH);
                let c = model.seq_base_bits + off_bits + extra_bits + dp_cost[i + len];
                if c < best {
                    best = c;
                    best_len = len as u16;
                    best_off = off;
                }
            }
            if mlen > eval_max {
                let extra_bits = CostModel::extra_len_bits(mlen - MIN_MATCH);
                let c = model.seq_base_bits + off_bits + extra_bits + dp_cost[i + mlen];
                if c < best {
                    best = c;
                    best_len = mlen as u16;
                    best_off = off;
                }
            }
        }

        dp_cost[i] = best;
        choice_len[i] = best_len;
        choice_off[i] = best_off;
    }

    let mut tokens = Vec::with_capacity(n / 8);
    let mut offsets = Vec::with_capacity(n / 8);
    let mut extra = Vec::with_capacity(n / 16);
    let mut literals = Vec::with_capacity(n / 2);

    let mut pos = 0usize;
    let mut lit_start = 0usize;
    while pos < n {
        let mlen = usize::from(choice_len[pos]);
        if mlen == 0 {
            pos += 1;
            continue;
        }
        let lit_len = pos - lit_start;
        literals.extend_from_slice(&block[lit_start..pos]);

        let lit_code = lit_len.min(15) as u8;
        let match_extra = mlen - MIN_MATCH;
        let match_code = match_extra.min(15) as u8;
        tokens.push((lit_code << 4) | match_code);
        offsets.push(choice_off[pos]);

        if lit_len >= 15 {
            let mut rem = lit_len - 15;
            while rem >= 255 {
                extra.push(255);
                rem -= 255;
            }
            extra.push(rem as u8);
        }
        if match_extra >= 15 {
            let mut rem = match_extra - 15;
            while rem >= 255 {
                extra.push(255);
                rem -= 255;
            }
            extra.push(rem as u8);
        }

        pos += mlen;
        lit_start = pos;
    }

    if lit_start < n {
        literals.extend_from_slice(&block[lit_start..n]);
    }

    ParsedStreams {
        tokens,
        offsets,
        extra,
        literals,
    }
}

/// Collects real sub-stream byte histograms across training samples for
/// [`AsymmetricDictionary::train`].
pub(crate) fn collect_dict_histograms(
    samples: &[&[u8]],
    prefix_content: &[u8],
) -> ([u32; 256], [u32; 256], [u32; 256], [u32; 256]) {
    let mut tok_f = [0u32; 256];
    let mut off_lo_f = [0u32; 256];
    let mut off_hi_f = [0u32; 256];
    let mut lit_f = [0u32; 256];
    let stride = (samples.len() / 256).max(1);
    let model = CostModel::compact_initial();

    for &sample in samples.iter().step_by(stride) {
        for chunk in sample.chunks(BLOCK_SIZE) {
            let (ms, matches) = find_matches_with_prefix(prefix_content, chunk);
            let parsed = optimal_parse(chunk, &ms, &matches, &model);
            for &t in &parsed.tokens {
                tok_f[usize::from(t)] += 1;
            }
            for &o in &parsed.offsets {
                off_lo_f[usize::from((o & 0xFF) as u8)] += 1;
                off_hi_f[usize::from((o >> 8) as u8)] += 1;
            }
            for &b in &parsed.literals {
                lit_f[usize::from(b)] += 1;
            }
        }
    }
    (tok_f, off_lo_f, off_hi_f, lit_f)
}

#[inline(always)]
fn write_varint_u64(mut v: u64, out: &mut Vec<u8>) {
    while v >= 0x80 {
        out.push(((v as u8) & 0x7F) | 0x80);
        v >>= 7;
    }
    out.push(v as u8);
}

#[inline(always)]
fn write_varint_usize(v: usize, out: &mut Vec<u8>) {
    write_varint_u64(v as u64, out);
}

#[inline(always)]
fn read_varint_u64(slice: &[u8], pos: &mut usize) -> io::Result<u64> {
    let mut result = 0u64;
    let mut shift = 0u32;
    loop {
        let &b = slice
            .get(*pos)
            .ok_or_else(|| io::Error::new(io::ErrorKind::UnexpectedEof, "truncated varint"))?;
        *pos += 1;
        if shift > 0 && b == 0 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "non-canonical varint encoding",
            ));
        }
        if shift >= 63 && b > 1 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "varint overflows u64",
            ));
        }
        result |= u64::from(b & 0x7F) << shift;
        if (b & 0x80) == 0 {
            return Ok(result);
        }
        shift += 7;
    }
}

#[inline(always)]
fn read_varint_usize(slice: &[u8], pos: &mut usize) -> io::Result<usize> {
    let value = read_varint_u64(slice, pos)?;
    usize::try_from(value)
        .map_err(|_| io::Error::new(io::ErrorKind::InvalidData, "varint exceeds usize"))
}

fn encode_block(
    block: &[u8],
    mode: AsymmetricMode,
    dict: Option<&AsymmetricDictionary>,
    out: &mut Vec<u8>,
) {
    let block_start = out.len();
    if block.len() < 16 {
        out.push(BLOCK_RAW);
        write_varint_usize(block.len(), out);
        out.extend_from_slice(block);
        return;
    }

    let prefix: &[u8] = dict.map_or(&[], |d| d.content.as_slice());
    let (match_starts, matches) = find_matches_with_prefix(prefix, block);
    let parsed = match mode {
        AsymmetricMode::Fast => optimal_parse(
            block,
            &match_starts,
            &matches,
            &CostModel::fast_byte_model(),
        ),
        AsymmetricMode::Compact => {
            if let Some(d) = dict {
                let model = CostModel::from_dict(d);
                optimal_parse(block, &match_starts, &matches, &model)
            } else {
                let pass1 = optimal_parse(
                    block,
                    &match_starts,
                    &matches,
                    &CostModel::compact_initial(),
                );
                let mut lit_freq = [0u32; 256];
                let mut off_lo_freq = [0u32; 256];
                let mut off_hi_freq = [0u32; 256];
                let mut tok_freq = [0u32; 256];
                for &b in &pass1.literals {
                    lit_freq[usize::from(b)] += 1;
                }
                for &o in &pass1.offsets {
                    off_lo_freq[usize::from((o & 0xFF) as u8)] += 1;
                    off_hi_freq[usize::from((o >> 8) as u8)] += 1;
                }
                for &t in &pass1.tokens {
                    tok_freq[usize::from(t)] += 1;
                }
                let model2 =
                    CostModel::from_histograms(&lit_freq, &off_lo_freq, &off_hi_freq, &tok_freq);
                optimal_parse(block, &match_starts, &matches, &model2)
            }
        }
    };

    match mode {
        AsymmetricMode::Fast => {
            out.push(BLOCK_FAST);
            write_varint_usize(block.len(), out);
            write_varint_usize(parsed.tokens.len(), out);
            write_varint_usize(parsed.extra.len(), out);
            write_varint_usize(parsed.literals.len(), out);
            out.extend_from_slice(&parsed.tokens);
            for &off in &parsed.offsets {
                out.extend_from_slice(&off.to_le_bytes());
            }
            out.extend_from_slice(&parsed.extra);
            out.extend_from_slice(&parsed.literals);
        }
        AsymmetricMode::Compact => {
            let mut off_lo = Vec::with_capacity(parsed.offsets.len());
            let mut off_hi = Vec::with_capacity(parsed.offsets.len());
            for &off in &parsed.offsets {
                off_lo.push((off & 0xFF) as u8);
                off_hi.push((off >> 8) as u8);
            }

            let mut c_subs: [Vec<u8>; 5] = Default::default();
            huffman::compress_stream(&parsed.tokens, dict.map(|d| &d.tok_table), &mut c_subs[0]);
            huffman::compress_stream(&off_lo, dict.map(|d| &d.off_lo_table), &mut c_subs[1]);
            huffman::compress_stream(&off_hi, dict.map(|d| &d.off_hi_table), &mut c_subs[2]);
            huffman::compress_stream(&parsed.extra, None, &mut c_subs[3]);
            huffman::compress_stream(&parsed.literals, dict.map(|d| &d.lit_table), &mut c_subs[4]);

            out.push(BLOCK_COMPACT);
            write_varint_usize(block.len(), out);
            write_varint_usize(parsed.tokens.len(), out);
            write_varint_usize(parsed.extra.len(), out);
            write_varint_usize(parsed.literals.len(), out);
            for c in &c_subs {
                write_varint_usize(c.len(), out);
            }
            for c in &c_subs {
                out.extend_from_slice(c);
            }
        }
    }

    let raw_overhead = 1 + if block.len() < 128 {
        1
    } else if block.len() < 16_384 {
        2
    } else {
        3
    };
    if out.len() - block_start >= raw_overhead + block.len() {
        out.truncate(block_start);
        out.push(BLOCK_RAW);
        write_varint_usize(block.len(), out);
        out.extend_from_slice(block);
    }
}

/// Safe, zero-allocation split-stream LZ77 replay with optional zero-copy
/// prefix dictionary lookups and wide copies.
#[inline]
fn replay_split_streams(
    prefix_dict: &[u8],
    tokens: &[u8],
    offsets_u16_le: Option<&[u8]>,
    offsets_split: Option<(&[u8], &[u8])>,
    extra: &[u8],
    literals: &[u8],
    out: &mut [u8],
) -> io::Result<()> {
    let mut out_pos = 0usize;
    let mut lit_pos = 0usize;
    let mut ext_pos = 0usize;
    let dict_len = prefix_dict.len();

    for (seq_idx, &tok) in tokens.iter().enumerate() {
        let mut lit_len = usize::from(tok >> 4);
        if lit_len == 15 {
            loop {
                let b = *extra.get(ext_pos).ok_or_else(|| {
                    io::Error::new(io::ErrorKind::InvalidData, "truncated lit extra len")
                })?;
                ext_pos += 1;
                lit_len = lit_len.checked_add(usize::from(b)).ok_or_else(|| {
                    io::Error::new(io::ErrorKind::InvalidData, "literal length overflow")
                })?;
                if b != 255 {
                    break;
                }
            }
        }
        let mut match_len = usize::from(tok & 0x0F) + MIN_MATCH;
        if (tok & 0x0F) == 15 {
            loop {
                let b = *extra.get(ext_pos).ok_or_else(|| {
                    io::Error::new(io::ErrorKind::InvalidData, "truncated match extra len")
                })?;
                ext_pos += 1;
                match_len = match_len.checked_add(usize::from(b)).ok_or_else(|| {
                    io::Error::new(io::ErrorKind::InvalidData, "match length overflow")
                })?;
                if b != 255 {
                    break;
                }
            }
        }

        if lit_len > 0 {
            let lit_end = lit_pos
                .checked_add(lit_len)
                .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidData, "literal overflow"))?;
            let dst_end = out_pos
                .checked_add(lit_len)
                .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidData, "output overflow"))?;
            if lit_end > literals.len() || dst_end > out.len() {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "literal copy out of bounds",
                ));
            }
            if lit_len <= 8 && lit_pos + 8 <= literals.len() && out_pos + 8 <= out.len() {
                let word: [u8; 8] = literals[lit_pos..lit_pos + 8].try_into().expect("8 bytes");
                out[out_pos..out_pos + 8].copy_from_slice(&word);
            } else if lit_len <= 16 && lit_pos + 16 <= literals.len() && out_pos + 16 <= out.len() {
                let w0: [u8; 8] = literals[lit_pos..lit_pos + 8].try_into().expect("8 bytes");
                let w1: [u8; 8] = literals[lit_pos + 8..lit_pos + 16]
                    .try_into()
                    .expect("8 bytes");
                out[out_pos..out_pos + 8].copy_from_slice(&w0);
                out[out_pos + 8..out_pos + 16].copy_from_slice(&w1);
            } else {
                out[out_pos..dst_end].copy_from_slice(&literals[lit_pos..lit_end]);
            }
            lit_pos = lit_end;
            out_pos = dst_end;
        }

        let offset = if let Some(raw_off) = offsets_u16_le {
            let o = seq_idx * 2;
            usize::from(u16::from_le_bytes([raw_off[o], raw_off[o + 1]]))
        } else if let Some((lo, hi)) = offsets_split {
            usize::from(lo[seq_idx]) | (usize::from(hi[seq_idx]) << 8)
        } else {
            unreachable!("either raw or split offsets are always supplied")
        };

        let dst_end = out_pos
            .checked_add(match_len)
            .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidData, "match len overflow"))?;
        if offset == 0 || dst_end > out.len() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "match copy out of bounds",
            ));
        }

        if offset <= out_pos {
            let src_start = out_pos - offset;
            if offset >= 8 && match_len <= 8 && out_pos + 8 <= out.len() {
                let word: [u8; 8] = out[src_start..src_start + 8].try_into().expect("8 bytes");
                out[out_pos..out_pos + 8].copy_from_slice(&word);
            } else if offset >= 8 && match_len <= 16 && out_pos + 16 <= out.len() {
                let w0: [u8; 8] = out[src_start..src_start + 8].try_into().expect("8 bytes");
                out[out_pos..out_pos + 8].copy_from_slice(&w0);
                let w1: [u8; 8] = out[src_start + 8..src_start + 16]
                    .try_into()
                    .expect("8 bytes");
                out[out_pos + 8..out_pos + 16].copy_from_slice(&w1);
            } else if offset >= match_len {
                out.copy_within(src_start..src_start + match_len, out_pos);
            } else if offset == 1 {
                let fill_byte = out[src_start];
                out[out_pos..dst_end].fill(fill_byte);
            } else {
                let mut written = 0usize;
                while written < match_len {
                    if written == 0 {
                        let first = offset.min(match_len);
                        out.copy_within(src_start..src_start + first, out_pos);
                        written = first;
                    } else {
                        let step = written.min(match_len - written);
                        out.copy_within(out_pos..out_pos + step, out_pos + written);
                        written += step;
                    }
                }
            }
        } else {
            let back_in_dict = offset - out_pos;
            if back_in_dict > dict_len {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "match offset precedes dictionary start",
                ));
            }
            let dict_start = dict_len - back_in_dict;
            let from_dict = back_in_dict.min(match_len);
            out[out_pos..out_pos + from_dict]
                .copy_from_slice(&prefix_dict[dict_start..dict_start + from_dict]);
            if from_dict < match_len {
                let mut written = from_dict;
                let mut src = 0usize;
                while written < match_len {
                    let b = out[src];
                    out[out_pos + written] = b;
                    src += 1;
                    written += 1;
                }
            }
        }
        out_pos = dst_end;
    }

    if ext_pos != extra.len() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "trailing unused extra-length bytes",
        ));
    }
    let rem_lits = literals.len().saturating_sub(lit_pos);
    if out_pos.checked_add(rem_lits) != Some(out.len()) {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "trailing literal size mismatch",
        ));
    }
    if rem_lits > 0 {
        out[out_pos..].copy_from_slice(&literals[lit_pos..]);
    }
    Ok(())
}
