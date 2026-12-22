// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

//! Pure-Rust canonical 11-bit Huffman codec:
//! - 4-way interleaved decoding for larger sub-streams (high IPC, L1-resident 4 KiB LUT)
//! - 1-way compact decoding for small sub-streams (`< 192` bytes, minimal framing)
//! - Pre-trained shared dictionary tables (`SharedHuffTable`) for small immutable records
//!   (zero table header bytes and zero LUT rebuild on decode)
//! - Zero heap allocations during decode and fail-closed bounds/padding validation.

use std::cmp::Reverse;
use std::collections::BinaryHeap;
use std::io;

pub(crate) const MAX_CODE_BITS: usize = 11;
pub(crate) const LUT_SIZE: usize = 1 << MAX_CODE_BITS;
const LUT_MASK: usize = LUT_SIZE - 1;

const MODE_RAW: u8 = 0;
const MODE_RLE_SINGLE: u8 = 1;
const MODE_HUFF4: u8 = 2;
const MODE_HUFF1_SHARED: u8 = 3;
const MODE_HUFF4_SHARED: u8 = 4;

/// Pre-compiled canonical Huffman table (encode table + 4 KiB L1 decode LUT)
/// bundled inside an [`super::AsymmetricDictionary`].
#[derive(Clone)]
pub(crate) struct SharedHuffTable {
    pub(crate) lengths: [u8; 256],
    pub(crate) enc: [(u16, u8); 256],
    pub(crate) lut: Box<[u16; LUT_SIZE]>,
}

impl SharedHuffTable {
    /// Builds a complete shared table covering all 256 byte symbols (assigning
    /// minimum frequency 1 to unseen symbols so any future byte is encodable).
    pub(crate) fn from_frequencies(freqs: &[u32; 256]) -> Self {
        let mut smoothed = [1u32; 256];
        for (i, &f) in freqs.iter().enumerate() {
            smoothed[i] = f.saturating_mul(8).saturating_add(1);
        }
        let lengths = compute_code_lengths(&smoothed);
        let enc = build_encode_table(&lengths);
        let mut lut = make_lut();
        build_decode_lut(&lengths, &mut lut).expect("smoothed canonical Huffman table is valid");
        Self { lengths, enc, lut }
    }

    /// Rebuilds a shared table from serialized lengths, validating that every
    /// byte symbol `0..=255` has a non-zero valid code length.
    pub(crate) fn from_lengths(lengths: [u8; 256]) -> io::Result<Self> {
        if lengths.contains(&0) {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "shared huffman table must cover all 256 symbols",
            ));
        }
        let mut lut = make_lut();
        build_decode_lut(&lengths, &mut lut)?;
        let enc = build_encode_table(&lengths);
        Ok(Self { lengths, enc, lut })
    }
}

/// Computes length-limited canonical Huffman bit lengths (`<= MAX_CODE_BITS`).
pub(crate) fn compute_code_lengths(freqs: &[u32; 256]) -> [u8; 256] {
    let mut lengths = [0u8; 256];
    let mut symbols: Vec<(u32, u8)> = freqs
        .iter()
        .enumerate()
        .filter_map(|(sym, &f)| (f > 0).then_some((f, sym as u8)))
        .collect();
    if symbols.is_empty() {
        return lengths;
    }
    if symbols.len() == 1 {
        lengths[usize::from(symbols[0].1)] = 1;
        return lengths;
    }

    struct Node {
        left: Option<usize>,
        right: Option<usize>,
        sym: Option<u8>,
    }
    let mut nodes: Vec<Node> = Vec::with_capacity(symbols.len() * 2);
    let mut heap: BinaryHeap<Reverse<(u64, usize)>> = BinaryHeap::with_capacity(symbols.len());
    for &(freq, sym) in &symbols {
        let idx = nodes.len();
        nodes.push(Node {
            left: None,
            right: None,
            sym: Some(sym),
        });
        heap.push(Reverse((u64::from(freq), idx)));
    }
    while heap.len() > 1 {
        let Reverse((f1, n1)) = heap.pop().expect("heap has >= 2 items");
        let Reverse((f2, n2)) = heap.pop().expect("heap has >= 1 item");
        let idx = nodes.len();
        nodes.push(Node {
            left: Some(n1),
            right: Some(n2),
            sym: None,
        });
        heap.push(Reverse((f1.saturating_add(f2), idx)));
    }
    let root = heap.pop().expect("heap is non-empty").0 .1;

    let mut stack = vec![(root, 0u8)];
    let mut overflow = false;
    while let Some((idx, depth)) = stack.pop() {
        let node = &nodes[idx];
        if let Some(sym) = node.sym {
            let clamped = depth.min(MAX_CODE_BITS as u8);
            if depth > MAX_CODE_BITS as u8 {
                overflow = true;
            }
            lengths[usize::from(sym)] = clamped;
        } else {
            if let Some(l) = node.left {
                stack.push((l, depth.saturating_add(1)));
            }
            if let Some(r) = node.right {
                stack.push((r, depth.saturating_add(1)));
            }
        }
    }

    if overflow {
        symbols.sort_by(|a, b| b.0.cmp(&a.0).then_with(|| a.1.cmp(&b.1)));
        let target: u32 = 1 << MAX_CODE_BITS;
        let kraft = |lens: &[u8; 256]| -> u32 {
            lens.iter()
                .filter(|&&l| l > 0)
                .map(|&l| 1u32 << (MAX_CODE_BITS - usize::from(l)))
                .sum()
        };
        while kraft(&lengths) > target {
            for &(_, sym) in symbols.iter().rev() {
                let l = &mut lengths[usize::from(sym)];
                if *l < MAX_CODE_BITS as u8 {
                    *l += 1;
                    break;
                }
            }
        }
        for &(_, sym) in &symbols {
            loop {
                let l = lengths[usize::from(sym)];
                if l <= 1 {
                    break;
                }
                let gain = 1u32 << (MAX_CODE_BITS - usize::from(l));
                if kraft(&lengths) + gain <= target {
                    lengths[usize::from(sym)] = l - 1;
                } else {
                    break;
                }
            }
        }
    }

    lengths
}

fn build_encode_table(lengths: &[u8; 256]) -> [(u16, u8); 256] {
    let mut bl_count = [0u16; MAX_CODE_BITS + 1];
    for &l in lengths {
        if l > 0 {
            bl_count[usize::from(l)] += 1;
        }
    }
    let mut next_code = [0u16; MAX_CODE_BITS + 1];
    let mut code = 0u16;
    for bits in 1..=MAX_CODE_BITS {
        code = (code + bl_count[bits - 1]) << 1;
        next_code[bits] = code;
    }
    let mut table = [(0u16, 0u8); 256];
    for (sym, &len) in lengths.iter().enumerate() {
        if len > 0 {
            let c = next_code[usize::from(len)];
            next_code[usize::from(len)] = c + 1;
            let rev = c.reverse_bits() >> (16 - u32::from(len));
            table[sym] = (rev, len);
        }
    }
    table
}

fn build_decode_lut(lengths: &[u8; 256], lut: &mut [u16; LUT_SIZE]) -> io::Result<()> {
    let mut bl_count = [0u32; MAX_CODE_BITS + 1];
    let mut kraft: u32 = 0;
    for &l in lengths {
        if usize::from(l) > MAX_CODE_BITS {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "huffman code length exceeds limit",
            ));
        }
        if l > 0 {
            bl_count[usize::from(l)] += 1;
            kraft += 1u32 << (MAX_CODE_BITS - usize::from(l));
        }
    }
    if kraft == 0 || kraft > (LUT_SIZE as u32) {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "invalid huffman Kraft sum",
        ));
    }
    let mut next_code = [0u16; MAX_CODE_BITS + 1];
    let mut code = 0u16;
    for bits in 1..=MAX_CODE_BITS {
        code = (code + bl_count[bits - 1] as u16) << 1;
        next_code[bits] = code;
    }
    lut.fill(0);
    for (sym, &len) in lengths.iter().enumerate() {
        if len == 0 {
            continue;
        }
        let c = next_code[usize::from(len)];
        next_code[usize::from(len)] = c + 1;
        let rev = usize::from(c.reverse_bits() >> (16 - u32::from(len)));
        let step = 1usize << usize::from(len);
        let entry = ((sym as u16) << 8) | u16::from(len);
        let mut idx = rev;
        while idx < LUT_SIZE {
            lut[idx] = entry;
            idx += step;
        }
    }
    Ok(())
}

fn encode_bits_single(slice: &[u8], table: &[(u16, u8); 256], out: &mut Vec<u8>) {
    let mut bitbuf: u64 = 0;
    let mut bits: u32 = 0;
    for &b in slice {
        let (code, len) = table[usize::from(b)];
        debug_assert!(len > 0);
        bitbuf |= u64::from(code) << bits;
        bits += u32::from(len);
        if bits >= 32 {
            out.extend_from_slice(&(bitbuf as u32).to_le_bytes());
            bitbuf >>= 32;
            bits -= 32;
        }
    }
    while bits > 0 {
        out.push((bitbuf & 0xFF) as u8);
        bitbuf >>= 8;
        bits = bits.saturating_sub(8);
    }
}

fn encode_4way_body(input: &[u8], table: &[(u16, u8); 256], out: &mut Vec<u8>) {
    let n = input.len();
    let q0 = n / 4;
    let q1 = (n * 2) / 4;
    let q2 = (n * 3) / 4;
    let slices = [&input[..q0], &input[q0..q1], &input[q1..q2], &input[q2..]];

    let lens_pos = out.len();
    out.resize(lens_pos + 16, 0);
    let mut stream_lens = [0u32; 4];
    for (s_idx, slice) in slices.iter().enumerate() {
        let stream_start = out.len();
        encode_bits_single(slice, table, out);
        stream_lens[s_idx] =
            u32::try_from(out.len() - stream_start).expect("sub-stream fits within u32");
    }
    for (i, &slen) in stream_lens.iter().enumerate() {
        out[lens_pos + i * 4..lens_pos + (i + 1) * 4].copy_from_slice(&slen.to_le_bytes());
    }
}

/// Encodes `input` using a pre-trained shared dictionary table (when supplied
/// and smaller), an adaptive per-stream canonical Huffman table, single-symbol
/// RLE, or raw fallback — whichever is smallest.
pub(crate) fn compress_stream(input: &[u8], shared: Option<&SharedHuffTable>, out: &mut Vec<u8>) {
    if input.is_empty() {
        out.push(MODE_RAW);
        return;
    }
    let mut freqs = [0u32; 256];
    for &b in input {
        freqs[usize::from(b)] += 1;
    }
    let distinct = freqs.iter().filter(|&&f| f > 0).count();
    if distinct == 1 && input.len() >= 2 {
        out.push(MODE_RLE_SINGLE);
        out.push(input[0]);
        return;
    }

    let mut shared_buf = Vec::new();
    let shared_len = if let Some(st) = shared {
        if input.len() < 192 {
            shared_buf.push(MODE_HUFF1_SHARED);
            encode_bits_single(input, &st.enc, &mut shared_buf);
        } else {
            shared_buf.push(MODE_HUFF4_SHARED);
            encode_4way_body(input, &st.enc, &mut shared_buf);
        }
        shared_buf.len()
    } else {
        usize::MAX
    };

    let mut adaptive_buf = Vec::new();
    let adaptive_len = if input.len() >= 64 {
        let lengths = compute_code_lengths(&freqs);
        let table = build_encode_table(&lengths);
        adaptive_buf.push(MODE_HUFF4);
        if distinct <= 48 {
            adaptive_buf.push(distinct as u8);
            for (sym, &len) in lengths.iter().enumerate() {
                if len > 0 {
                    adaptive_buf.push(sym as u8);
                    adaptive_buf.push(len);
                }
            }
        } else {
            adaptive_buf.push(0);
            for &[a, b] in lengths.as_chunks::<2>().0 {
                adaptive_buf.push((a & 0x0F) | ((b & 0x0F) << 4));
            }
        }
        encode_4way_body(input, &table, &mut adaptive_buf);
        adaptive_buf.len()
    } else {
        usize::MAX
    };

    let raw_len = 1 + input.len();
    if shared_len < raw_len && shared_len <= adaptive_len {
        out.extend_from_slice(&shared_buf);
    } else if adaptive_len < raw_len {
        out.extend_from_slice(&adaptive_buf);
    } else {
        out.push(MODE_RAW);
        out.extend_from_slice(input);
    }
}

/// Zero-allocation decoder into caller-provided `out` slice.
pub(crate) fn decompress_stream(
    compressed: &[u8],
    out: &mut [u8],
    shared: Option<&SharedHuffTable>,
    lut: &mut [u16; LUT_SIZE],
) -> io::Result<()> {
    let (&mode, mut rest) = compressed
        .split_first()
        .ok_or_else(|| io::Error::new(io::ErrorKind::UnexpectedEof, "empty huffman stream"))?;
    match mode {
        MODE_RAW => {
            if rest.len() != out.len() {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "raw stream length mismatch",
                ));
            }
            out.copy_from_slice(rest);
            Ok(())
        }
        MODE_RLE_SINGLE => {
            if rest.len() != 1 || out.is_empty() {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "invalid single-symbol stream",
                ));
            }
            out.fill(rest[0]);
            Ok(())
        }
        MODE_HUFF1_SHARED => {
            let st = shared.ok_or_else(|| {
                io::Error::new(
                    io::ErrorKind::InvalidData,
                    "shared huffman stream requires dictionary",
                )
            })?;
            decode_1way(rest, out, &st.lut)
        }
        MODE_HUFF4_SHARED => {
            let st = shared.ok_or_else(|| {
                io::Error::new(
                    io::ErrorKind::InvalidData,
                    "shared huffman stream requires dictionary",
                )
            })?;
            decode_4way_framed(rest, out, &st.lut)
        }
        MODE_HUFF4 => {
            let (&hdr, after_hdr) = rest.split_first().ok_or_else(|| {
                io::Error::new(io::ErrorKind::UnexpectedEof, "truncated huffman header")
            })?;
            rest = after_hdr;
            let mut lengths = [0u8; 256];
            if hdr == 0 {
                if rest.len() < 128 {
                    return Err(io::Error::new(
                        io::ErrorKind::UnexpectedEof,
                        "truncated nibble huffman table",
                    ));
                }
                for (i, &packed) in rest[..128].iter().enumerate() {
                    lengths[i * 2] = packed & 0x0F;
                    lengths[i * 2 + 1] = packed >> 4;
                }
                rest = &rest[128..];
            } else {
                let count = usize::from(hdr);
                let table_bytes = count * 2;
                if rest.len() < table_bytes {
                    return Err(io::Error::new(
                        io::ErrorKind::UnexpectedEof,
                        "truncated sparse huffman table",
                    ));
                }
                for &[sym, len] in rest[..table_bytes].as_chunks::<2>().0 {
                    if len == 0 || lengths[usize::from(sym)] != 0 {
                        return Err(io::Error::new(
                            io::ErrorKind::InvalidData,
                            "invalid or duplicate symbol in sparse huffman table",
                        ));
                    }
                    lengths[usize::from(sym)] = len;
                }
                rest = &rest[table_bytes..];
            }
            build_decode_lut(&lengths, lut)?;
            decode_4way_framed(rest, out, lut)
        }
        _ => Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "unknown huffman stream mode",
        )),
    }
}

fn decode_4way_framed(rest: &[u8], out: &mut [u8], lut: &[u16; LUT_SIZE]) -> io::Result<()> {
    if rest.len() < 16 {
        return Err(io::Error::new(
            io::ErrorKind::UnexpectedEof,
            "truncated huffman stream lengths",
        ));
    }
    let mut slens = [0usize; 4];
    for (i, slot) in slens.iter_mut().enumerate() {
        let raw = u32::from_le_bytes(rest[i * 4..(i + 1) * 4].try_into().expect("4 bytes"));
        *slot = usize::try_from(raw)
            .map_err(|_| io::Error::new(io::ErrorKind::InvalidData, "stream length overflow"))?;
    }
    let rest = &rest[16..];
    let total_stream_bytes: usize = slens
        .iter()
        .try_fold(0usize, |acc, &x| acc.checked_add(x))
        .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidData, "stream length overflow"))?;
    if rest.len() != total_stream_bytes {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "huffman stream length mismatch",
        ));
    }

    let s0 = &rest[..slens[0]];
    let s1 = &rest[slens[0]..slens[0] + slens[1]];
    let s2 = &rest[slens[0] + slens[1]..slens[0] + slens[1] + slens[2]];
    let s3 = &rest[slens[0] + slens[1] + slens[2]..];

    let n = out.len();
    let q0 = n / 4;
    let q1 = (n * 2) / 4;
    let q2 = (n * 3) / 4;
    let (out0, rem) = out.split_at_mut(q0);
    let (out1, rem) = rem.split_at_mut(q1 - q0);
    let (out2, out3) = rem.split_at_mut(q2 - q1);

    decode_4way([s0, s1, s2, s3], [out0, out1, out2, out3], lut)
}

struct BitReader<'a> {
    data: &'a [u8],
    pos: usize,
    buf: u64,
    bits: u32,
}

impl<'a> BitReader<'a> {
    #[inline(always)]
    fn new(data: &'a [u8]) -> Self {
        let mut r = Self {
            data,
            pos: 0,
            buf: 0,
            bits: 0,
        };
        r.refill();
        r
    }

    /// Loads bytes into `buf` while preserving the invariant that all bits at
    /// positions `>= self.bits` are strictly zero.
    #[inline(always)]
    fn refill(&mut self) {
        if self.pos + 8 <= self.data.len() {
            let consumed = (63 - self.bits) >> 3;
            if consumed > 0 {
                let word = u64::from_le_bytes(
                    self.data[self.pos..self.pos + 8]
                        .try_into()
                        .expect("8 bytes"),
                );
                let mask = (1u64 << (consumed * 8)) - 1;
                self.buf |= (word & mask) << self.bits;
                self.pos += consumed as usize;
                self.bits += consumed * 8;
            }
        } else {
            while self.bits <= 56 && self.pos < self.data.len() {
                self.buf |= u64::from(self.data[self.pos]) << self.bits;
                self.pos += 1;
                self.bits += 8;
            }
        }
    }

    #[inline(always)]
    fn decode_one(&mut self, lut: &[u16; LUT_SIZE]) -> io::Result<u8> {
        let entry = lut[(self.buf as usize) & LUT_MASK];
        let len = (entry & 0xFF) as u32;
        if len == 0 || len > self.bits {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "invalid or truncated huffman code",
            ));
        }
        self.buf >>= len;
        self.bits -= len;
        Ok((entry >> 8) as u8)
    }

    /// Verifies that the entire bitstream was consumed and any trailing padding
    /// bits (`< 8` bits in the final byte) are zero.
    #[inline(always)]
    fn finish(&self) -> io::Result<()> {
        if self.pos != self.data.len() || self.bits >= 8 || self.buf != 0 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "trailing bytes or non-zero padding bits in huffman stream",
            ));
        }
        Ok(())
    }
}

fn decode_1way(stream: &[u8], out: &mut [u8], lut: &[u16; LUT_SIZE]) -> io::Result<()> {
    let mut r = BitReader::new(stream);
    let mut i = 0;
    while i + 4 <= out.len() {
        r.refill();
        out[i] = r.decode_one(lut)?;
        out[i + 1] = r.decode_one(lut)?;
        out[i + 2] = r.decode_one(lut)?;
        out[i + 3] = r.decode_one(lut)?;
        i += 4;
    }
    for slot in &mut out[i..] {
        if r.bits < MAX_CODE_BITS as u32 {
            r.refill();
        }
        *slot = r.decode_one(lut)?;
    }
    r.finish()
}

fn decode_4way(
    streams: [&[u8]; 4],
    mut outputs: [&mut [u8]; 4],
    lut: &[u16; LUT_SIZE],
) -> io::Result<()> {
    let mut readers = [
        BitReader::new(streams[0]),
        BitReader::new(streams[1]),
        BitReader::new(streams[2]),
        BitReader::new(streams[3]),
    ];

    let common = outputs.iter().map(|o| o.len()).min().unwrap_or(0);
    let mut i = 0;
    while i + 4 <= common {
        readers[0].refill();
        readers[1].refill();
        readers[2].refill();
        readers[3].refill();
        for k in 0..4 {
            outputs[0][i + k] = readers[0].decode_one(lut)?;
            outputs[1][i + k] = readers[1].decode_one(lut)?;
            outputs[2][i + k] = readers[2].decode_one(lut)?;
            outputs[3][i + k] = readers[3].decode_one(lut)?;
        }
        i += 4;
    }

    for (reader, out) in readers.iter_mut().zip(outputs.iter_mut()) {
        for slot in &mut out[i..] {
            if reader.bits < MAX_CODE_BITS as u32 {
                reader.refill();
            }
            *slot = reader.decode_one(lut)?;
        }
        reader.finish()?;
    }
    Ok(())
}

pub(crate) fn make_lut() -> Box<[u16; LUT_SIZE]> {
    vec![0u16; LUT_SIZE]
        .into_boxed_slice()
        .try_into()
        .expect("LUT size matches")
}
