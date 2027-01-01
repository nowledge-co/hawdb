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

#![forbid(unsafe_code)]

use bitpacking::{BitPacker, BitPacker4x};

pub(super) const BLOCK_LEN: usize = 128;
const HEADER_LEN: usize = 32;
pub(super) const MAX_BLOCK_BYTES: usize = HEADER_LEN + BLOCK_LEN * 15;
type Result<T> = std::result::Result<T, &'static str>;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) struct Posting {
    pub(super) ordinal: u64,
    pub(super) tf: u32,
}

fn put_varint(mut value: u64, output: &mut Vec<u8>) {
    while value >= 128 {
        output.push((value as u8 & 127) | 128);
        value >>= 7;
    }
    output.push(value as u8);
}

fn get_varint(input: &[u8], position: &mut usize) -> Result<u64> {
    let mut value = 0u64;
    for group in 0..10 {
        let byte = *input.get(*position).ok_or("truncated varint")?;
        *position += 1;
        if group == 9 && byte > 1 {
            return Err("varint overflows u64");
        }
        value |= u64::from(byte & 127) << (group * 7);
        if byte & 128 == 0 {
            if group != 0 && byte == 0 {
                return Err("noncanonical varint");
            }
            return Ok(value);
        }
    }
    Err("unterminated varint")
}

fn pack(values: &[u32; BLOCK_LEN], output: &mut Vec<u8>) -> u8 {
    let packer = BitPacker4x::new();
    let width = packer.num_bits(values);
    #[cfg(target_endian = "little")]
    {
        let start = output.len();
        let compressed_len = usize::from(width) * 16;
        output.resize(start + compressed_len, 0);
        let size = packer.compress(values, &mut output[start..], width);
        debug_assert_eq!(size, compressed_len);
        width
    }
    #[cfg(not(target_endian = "little"))]
    {
        let mut bytes = [0u8; BLOCK_LEN * 4];
        let size = packer.compress(values, &mut bytes, width);
        for word in bytes[..size].as_chunks::<4>().0.iter() {
            output.extend_from_slice(&u32::from_ne_bytes(*word).to_le_bytes());
        }
        width
    }
}

fn unpack(input: &[u8], width: u8, output: &mut [u32; BLOCK_LEN]) -> Result<()> {
    if width > 32 || input.len() != usize::from(width) * 16 {
        return Err("invalid bitpack extent");
    }
    #[cfg(target_endian = "little")]
    {
        BitPacker4x::new().decompress(input, output, width);
        Ok(())
    }
    #[cfg(not(target_endian = "little"))]
    {
        let mut native = [0u8; BLOCK_LEN * 4];
        for (source, target) in input
            .as_chunks::<4>()
            .0
            .iter()
            .zip(native.as_chunks_mut::<4>().0.iter_mut())
        {
            target.copy_from_slice(&u32::from_le_bytes(*source).to_ne_bytes());
        }
        BitPacker4x::new().decompress(&native[..input.len()], output, width);
        Ok(())
    }
}

#[cfg(test)]
pub(super) fn encode(postings: &[Posting]) -> Result<Vec<u8>> {
    encode_by(postings.len(), |index| postings[index])
}

pub(super) fn encode_by(count: usize, posting: impl Fn(usize) -> Posting) -> Result<Vec<u8>> {
    if count == 0 || count > BLOCK_LEN {
        return Err("invalid posting count");
    }
    let mut deltas = [0u32; BLOCK_LEN];
    let mut frequencies = [0u32; BLOCK_LEN];
    let mut wide = false;
    let first = posting(0);
    let mut previous = first.ordinal;
    let mut max_tf = 0u32;
    for index in 0..count {
        let posting = posting(index);
        if posting.tf == 0 || (index > 0 && posting.ordinal <= previous) {
            return Err("invalid posting order or frequency");
        }
        let delta = posting.ordinal - previous;
        match u32::try_from(delta) {
            Ok(value) => deltas[index] = value,
            Err(_) => wide = true,
        }
        frequencies[index] = posting.tf;
        previous = posting.ordinal;
        max_tf = max_tf.max(posting.tf);
    }
    let mode = if count < BLOCK_LEN {
        1
    } else if wide {
        2
    } else {
        0
    };
    let mut bytes = vec![0u8; HEADER_LEN];
    bytes[..4].copy_from_slice(b"LXP1");
    bytes[4..6].copy_from_slice(&(count as u16).to_le_bytes());
    bytes[6..8].copy_from_slice(&(max_tf.min(u16::MAX as u32) as u16).to_le_bytes());
    bytes[8] = mode;
    bytes[12..20].copy_from_slice(&first.ordinal.to_le_bytes());
    bytes[20..28].copy_from_slice(&previous.to_le_bytes());
    if mode == 0 {
        let doc_bits = pack(&deltas, &mut bytes);
        let tf_bits = pack(&frequencies, &mut bytes);
        bytes[9] = doc_bits;
        bytes[10] = tf_bits;
    } else {
        previous = first.ordinal;
        for index in 0..count {
            let posting = posting(index);
            put_varint(posting.ordinal - previous, &mut bytes);
            put_varint(u64::from(posting.tf), &mut bytes);
            previous = posting.ordinal;
        }
    }
    let size = (bytes.len() - HEADER_LEN) as u32;
    bytes[28..32].copy_from_slice(&size.to_le_bytes());
    Ok(bytes)
}

#[cfg(test)]
pub(super) fn decode(bytes: &[u8]) -> Result<Vec<Posting>> {
    let (postings, length) = decode_prefix(bytes)?;
    if length != bytes.len() {
        return Err("trailing frame bytes");
    }
    Ok(postings)
}

#[cfg(test)]
pub(super) fn decode_prefix(bytes: &[u8]) -> Result<(Vec<Posting>, usize)> {
    let mut output = Vec::new();
    let length = decode_prefix_into(bytes, &mut output)?;
    Ok((output, length))
}

/// Append a validated frame without discarding the caller's reusable capacity.
#[cfg(test)]
pub(super) fn decode_prefix_into(bytes: &[u8], output: &mut Vec<Posting>) -> Result<usize> {
    let header = parse_header(bytes)?;
    decode_with_header_into(bytes, header, output)
}

/// Append a validated frame whose 32-byte header was already parsed.
pub(super) fn decode_with_header_into(
    bytes: &[u8],
    header: FrameHeader,
    output: &mut Vec<Posting>,
) -> Result<usize> {
    let start = output.len();
    let result = decode_or_validate_frame::<true>(bytes, header, Some(output));
    if result.is_err() {
        output.truncate(start);
    }
    result
}

/// Structurally validate a frame payload whose 32-byte header was already parsed
/// without allocating or appending decoded postings to a `Vec`.
pub(super) fn validate_with_header(bytes: &[u8], header: FrameHeader) -> Result<usize> {
    decode_or_validate_frame::<false>(bytes, header, None)
}

#[inline(always)]
fn decode_or_validate_frame<const EMIT: bool>(
    bytes: &[u8],
    header: FrameHeader,
    mut output: Option<&mut Vec<Posting>>,
) -> Result<usize> {
    let count = header.count;
    let mode = header.mode;
    let doc_bits = header.doc_bits;
    let tf_bits = header.tf_bits;
    let length = header.length;
    let payload = &bytes[HEADER_LEN..length];
    if mode == 0 && count == BLOCK_LEN && doc_bits <= 32 && tf_bits <= 32 {
        let split = usize::from(doc_bits) * 16;
        if payload.len() != split + usize::from(tf_bits) * 16 {
            return Err("invalid bitpack payload length");
        }
        let mut deltas = [0u32; BLOCK_LEN];
        let mut frequencies = [0u32; BLOCK_LEN];
        unpack(&payload[..split], doc_bits, &mut deltas)?;
        unpack(&payload[split..], tf_bits, &mut frequencies)?;

        // Branchless validation of the full 128-element packed block so LLVM
        // can auto-vectorize min/max checks across `deltas` and `frequencies`.
        if deltas[0] != 0 {
            return Err("invalid decoded posting");
        }
        let mut min_delta_tail = u32::MAX;
        let mut delta_sum = 0u64;
        for &delta in &deltas[1..] {
            min_delta_tail = min_delta_tail.min(delta);
            delta_sum += u64::from(delta);
        }
        let mut min_tf = u32::MAX;
        let mut actual_max_tf = 0u32;
        for &tf in &frequencies {
            min_tf = min_tf.min(tf);
            actual_max_tf = actual_max_tf.max(tf);
        }
        if min_delta_tail == 0 || min_tf == 0 {
            return Err("invalid decoded posting");
        }
        let final_ordinal = header
            .base
            .checked_add(delta_sum)
            .ok_or("ordinal overflow")?;
        if final_ordinal != header.last
            || actual_max_tf.min(u32::from(u16::MAX)) != header.max_tf.min(u32::from(u16::MAX))
        {
            return Err("inconsistent posting summary");
        }
        if EMIT && let Some(output) = output.as_deref_mut() {
            let mut block = [Posting { ordinal: 0, tf: 0 }; BLOCK_LEN];
            let mut ordinal = header.base;
            for index in 0..BLOCK_LEN {
                ordinal += u64::from(deltas[index]);
                block[index] = Posting {
                    ordinal,
                    tf: frequencies[index],
                };
            }
            output.extend_from_slice(&block);
        }
        return Ok(length);
    }

    match mode {
        1 if count < BLOCK_LEN && doc_bits == 0 && tf_bits == 0 => {}
        2 if count == BLOCK_LEN && doc_bits == 0 && tf_bits == 0 => {}
        _ => return Err("invalid posting encoding"),
    }
    if EMIT && let Some(output) = output.as_deref_mut() {
        output.reserve(count);
    }
    let mut position = 0;
    let mut ordinal = header.base;
    let mut actual_max_tf = 0u32;
    let mut wide = false;
    for index in 0..count {
        let delta = get_varint(payload, &mut position)?;
        let tf = u32::try_from(get_varint(payload, &mut position)?).map_err(|_| "tf overflow")?;
        if tf == 0 || (index == 0 && delta != 0) || (index > 0 && delta == 0) {
            return Err("invalid decoded posting");
        }
        wide |= delta > u64::from(u32::MAX);
        ordinal = ordinal.checked_add(delta).ok_or("ordinal overflow")?;
        actual_max_tf = actual_max_tf.max(tf);
        if EMIT && let Some(output) = output.as_deref_mut() {
            output.push(Posting { ordinal, tf });
        }
    }
    if ordinal != header.last
        || position != payload.len()
        || (mode == 2 && !wide)
        || actual_max_tf.min(u32::from(u16::MAX)) != header.max_tf.min(u32::from(u16::MAX))
    {
        return Err("inconsistent posting summary");
    }
    Ok(length)
}

/// Frame metadata that does not require decoding the packed postings.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) struct FrameHeader {
    pub(super) count: usize,
    pub(super) max_tf: u32,
    pub(super) base: u64,
    pub(super) last: u64,
    pub(super) length: usize,
    mode: u8,
    doc_bits: u8,
    tf_bits: u8,
}

/// Parses and validates one posting frame header without touching its payload.
pub(super) fn parse_header(bytes: &[u8]) -> Result<FrameHeader> {
    if bytes.len() < HEADER_LEN || &bytes[..4] != b"LXP1" {
        return Err("invalid block envelope");
    }
    let count = usize::from(u16::from_le_bytes(bytes[4..6].try_into().unwrap()));
    let max_tf = u16::from_le_bytes(bytes[6..8].try_into().unwrap());
    let mode = bytes[8];
    let doc_bits = bytes[9];
    let tf_bits = bytes[10];
    let base = u64::from_le_bytes(bytes[12..20].try_into().unwrap());
    let last = u64::from_le_bytes(bytes[20..28].try_into().unwrap());
    let size = u32::from_le_bytes(bytes[28..32].try_into().unwrap()) as usize;
    let length = HEADER_LEN
        .checked_add(size)
        .ok_or("frame length overflows")?;
    if !(HEADER_LEN..=MAX_BLOCK_BYTES).contains(&length)
        || bytes.len() < length
        || !(1..=BLOCK_LEN).contains(&count)
        || bytes[11] != 0
        || last < base
        || max_tf == 0
    {
        return Err("invalid block header");
    }
    Ok(FrameHeader {
        count,
        max_tf: u32::from(max_tf),
        base,
        last,
        length,
        mode,
        doc_bits,
        tf_bits,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn reused_decoder_preserves_prefix_and_recovers_after_invalid_frames() {
        let prefix = Posting { ordinal: 1, tf: 1 };
        let mut output = Vec::with_capacity(BLOCK_LEN + 1);
        for count in [1, 127, 128] {
            for stride in [1, u64::from(u32::MAX) + 1] {
                let postings = (0..count)
                    .map(|index| Posting {
                        ordinal: 8 + index as u64 * stride,
                        tf: if index % 2 == 0 {
                            u32::from(u16::MAX) + 1
                        } else {
                            1
                        },
                    })
                    .collect::<Vec<_>>();
                let encoded = encode(&postings).unwrap();
                output.clear();
                output.push(prefix);
                let mut invalid = encoded.clone();
                let last = postings.last().unwrap().ordinal + 1;
                invalid[20..28].copy_from_slice(&last.to_le_bytes());
                assert!(decode_prefix_into(&invalid, &mut output).is_err());
                assert_eq!(output, [prefix]);
                assert_eq!(
                    decode_prefix_into(&encoded, &mut output).unwrap(),
                    encoded.len()
                );
                assert_eq!(output[0], prefix);
                assert_eq!(output[1..], postings);
            }
        }
    }

    fn next(seed: &mut u64) -> u64 {
        *seed ^= *seed << 13;
        *seed ^= *seed >> 7;
        *seed ^= *seed << 17;
        *seed
    }

    fn scalar_wire(values: &[u32; BLOCK_LEN], width: u8) -> Vec<u8> {
        let mut bytes = vec![0u8; usize::from(width) * 16];
        for (index, value) in values.iter().enumerate() {
            for bit in 0..usize::from(width) {
                let lane_bit = (index / 4) * usize::from(width) + bit;
                let word = (lane_bit / 32) * 4 + index % 4;
                let byte = word * 4 + (lane_bit % 32) / 8;
                bytes[byte] |= (((value >> bit) & 1) as u8) << (lane_bit % 8);
            }
        }
        bytes
    }

    #[test]
    fn native_bitpacking_matches_independent_scalar_wire_for_every_width() {
        let mut seed = 206;
        for width in 0..=32 {
            let mask = if width == 32 {
                u32::MAX
            } else {
                (1u32 << width) - 1
            };
            for _ in 0..32 {
                let mut values = std::array::from_fn(|_| next(&mut seed) as u32 & mask);
                values[0] = mask;
                let expected = scalar_wire(&values, width);
                let mut actual = Vec::new();
                assert_eq!(pack(&values, &mut actual), width);
                assert_eq!(actual, expected);
                let mut output = [0u32; BLOCK_LEN];
                unpack(&expected, width, &mut output).unwrap();
                assert_eq!(output, values);
            }
        }
    }

    #[test]
    fn every_tail_size_and_full_block_roundtrip_with_u64_identity() {
        let mut seed = 206;
        for count in 1..=BLOCK_LEN {
            for _ in 0..64 {
                let mut ordinal = u64::from(u32::MAX) * 2 + next(&mut seed) % 10000;
                let input: Vec<_> = (0..count)
                    .map(|_| {
                        ordinal += 1 + next(&mut seed) % 4096;
                        Posting {
                            ordinal,
                            tf: 1 + (next(&mut seed) % 100000) as u32,
                        }
                    })
                    .collect();
                let bytes = encode(&input).unwrap();
                assert!(bytes.len() <= MAX_BLOCK_BYTES);
                assert_eq!(decode(&bytes).unwrap(), input);
            }
        }
    }

    #[test]
    fn wide_gaps_and_maximum_ordinals_are_not_truncated() {
        let input: Vec<_> = (0..128)
            .map(|index| Posting {
                ordinal: index * (u64::from(u32::MAX) + 9),
                tf: u32::MAX,
            })
            .collect();
        let bytes = encode(&input).unwrap();
        assert_eq!(bytes[8], 2);
        assert_eq!(decode(&bytes).unwrap(), input);
        let top: Vec<_> = (0..128)
            .map(|index| Posting {
                ordinal: u64::MAX - 127 + index,
                tf: 1,
            })
            .collect();
        let bytes = encode(&top).unwrap();
        assert_eq!(bytes[8], 0);
        assert_eq!(decode(&bytes).unwrap(), top);
    }

    #[test]
    fn max_tf_header_never_underestimates_and_zero_tf_is_rejected() {
        for tf in [1, 65534, 65535, 65536, u32::MAX] {
            let input = [Posting { ordinal: 0, tf }];
            let bytes = encode(&input).unwrap();
            let bound = u16::from_le_bytes(bytes[6..8].try_into().unwrap());
            assert!(bound == u16::MAX || u32::from(bound) >= tf);
            assert_eq!(decode(&bytes).unwrap(), input);
        }
        assert!(encode(&[Posting { ordinal: 0, tf: 0 }]).is_err());
        assert!(encode(&[Posting { ordinal: 3, tf: 1 }, Posting { ordinal: 3, tf: 2 },]).is_err());
    }

    #[test]
    fn malformed_inputs_are_bounded_and_never_panic() {
        let input: Vec<_> = (0..128).map(|ordinal| Posting { ordinal, tf: 1 }).collect();
        let bytes = encode(&input).unwrap();
        for length in 0..bytes.len() {
            assert!(decode(&bytes[..length]).is_err());
        }
        for index in 0..bytes.len() {
            for mask in [1, 16, 128, 255] {
                let mut mutant = bytes.clone();
                mutant[index] ^= mask;
                let _ = decode(&mutant);
            }
        }
        let mut seed = 206;
        for iteration in 0..20000 {
            let length = iteration % (MAX_BLOCK_BYTES + 32);
            let input: Vec<_> = (0..length).map(|_| next(&mut seed) as u8).collect();
            let _ = decode(&input);
        }
        let mut overflow = encode(&[
            Posting {
                ordinal: u64::MAX - 1,
                tf: 1,
            },
            Posting {
                ordinal: u64::MAX,
                tf: 1,
            },
        ])
        .unwrap();
        overflow[HEADER_LEN + 2] = 2;
        assert_eq!(decode(&overflow), Err("ordinal overflow"));
        for input in [&[128, 0][..], &[255; 10][..], &[128; 11][..]] {
            assert!(get_varint(input, &mut 0).is_err());
        }
    }

    #[test]
    fn validate_with_header_matches_decode_across_valid_and_corrupt_frames() {
        let mode0: Vec<_> = (0..BLOCK_LEN)
            .map(|i| Posting {
                ordinal: (i as u64) * 3,
                tf: (i as u32 % 7) + 1,
            })
            .collect();
        let mode1: Vec<_> = (0..17)
            .map(|i| Posting {
                ordinal: (i as u64) * 5,
                tf: (i as u32) + 1,
            })
            .collect();
        let mode2: Vec<_> = (0..BLOCK_LEN)
            .map(|i| Posting {
                ordinal: if i == 0 {
                    0
                } else {
                    (u64::from(u32::MAX) + 10) + (i as u64)
                },
                tf: 2,
            })
            .collect();
        for postings in [mode0, mode1, mode2] {
            let bytes = encode(&postings).unwrap();
            let header = parse_header(&bytes).unwrap();
            assert_eq!(validate_with_header(&bytes, header), Ok(bytes.len()));

            // Flipping payload bytes must produce identical Ok/Err decisions as decode_with_header_into.
            for idx in HEADER_LEN..bytes.len().min(HEADER_LEN + 48) {
                let mut mutated = bytes.clone();
                mutated[idx] ^= 0xff;
                let mut decoded = Vec::new();
                let decode_res = decode_with_header_into(&mutated, header, &mut decoded);
                let validate_res = validate_with_header(&mutated, header);
                assert_eq!(
                    validate_res, decode_res,
                    "validation/decode mismatch at payload byte {idx}"
                );
            }
        }
    }
}
