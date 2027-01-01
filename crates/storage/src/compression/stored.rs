// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

//! Uncompressed persistence for hosts without a codec library. Mandatory
//! frames use RFC 8878 raw blocks only. A full decoder can also read them.
//! This deliberately narrow reader rejects foreign frame profiles.
use super::*;
use std::mem::size_of;

// Unknown content size, no dictionary or checksum, 1 KiB window.
const HEADER: &[u8] = &[0x28, 0xb5, 0x2f, 0xfd, 0, 0];
const BLOCK: usize = 1024;

#[derive(Debug)]
pub(super) struct Stored;

impl CompressionBackend for Stored {
    fn encoder(&self, _: i32, work: Option<&CheckpointWorkContext>) -> io::Result<EncoderState> {
        EncoderState::new(Writer::default(), work)
    }
    fn decoder(&self, work: Option<&CheckpointWorkContext>) -> io::Result<DecoderState> {
        DecoderState::new(Reader::default(), work)
    }
    fn encoder_workspace_bytes(&self, _: i32) -> io::Result<usize> {
        Ok(size_of::<Writer>())
    }
    fn decoder_context_bytes(&self) -> io::Result<usize> {
        Ok(size_of::<Reader>())
    }
    fn decoder_buffer_bytes(&self, _: &FrameHeader) -> io::Result<usize> {
        Ok(0)
    }
    fn compress_bound(&self, n: usize) -> io::Result<usize> {
        n.checked_add(n / BLOCK * 3 + HEADER.len() + 3)
            .ok_or_else(|| io::Error::other("stored frame size overflow"))
    }
}

struct Writer {
    bytes: [u8; BLOCK],
    used: usize,
    started: bool,
    pledged: Option<u64>,
}
impl Default for Writer {
    fn default() -> Self {
        Self {
            bytes: [0; BLOCK],
            used: 0,
            started: false,
            pledged: None,
        }
    }
}
impl CompressionEncoder for Writer {
    fn set_pledged_src_size(&mut self, bytes: u64) -> io::Result<()> {
        self.pledged = Some(bytes);
        Ok(())
    }
    fn step(
        &mut self,
        input: &[u8],
        out: &mut [u8],
        op: EncodeOperation,
    ) -> io::Result<CodecProgress> {
        // Both streaming and checkpoint writers supply at least 2 KiB.
        if out.len() < BLOCK + HEADER.len() + 3 {
            return Err(io::Error::other("stored frame staging too small"));
        }
        let consumed = input.len().min(BLOCK - self.used);
        if let Some(left) = &mut self.pledged {
            *left = left
                .checked_sub(consumed as u64)
                .ok_or_else(|| io::Error::other("stored frame exceeds pledge"))?;
        }
        self.bytes[self.used..self.used + consumed].copy_from_slice(&input[..consumed]);
        self.used += consumed;
        let last = matches!(op, EncodeOperation::Finish) && consumed == input.len();
        if last && self.pledged.is_some_and(|left| left != 0) {
            return Err(io::Error::other("incomplete stored frame"));
        }
        let mut produced = 0;
        if last || self.used == BLOCK || matches!(op, EncodeOperation::Flush) && self.used != 0 {
            if !self.started {
                out[..HEADER.len()].copy_from_slice(HEADER);
                produced = HEADER.len();
            }
            let tag = ((self.used as u32) << 3) | u32::from(last);
            out[produced..produced + 3].copy_from_slice(&tag.to_le_bytes()[..3]);
            produced += 3;
            out[produced..produced + self.used].copy_from_slice(&self.bytes[..self.used]);
            produced += self.used;
            self.used = 0;
            self.started = !last;
            if last {
                self.pledged = None;
            }
        }
        Ok(CodecProgress {
            consumed,
            produced,
            remaining: input.len() - consumed,
        })
    }
    fn close(self: Box<Self>) -> io::Result<()> {
        Ok(())
    }
}

#[derive(Default)]
struct Reader {
    prefix: usize,
    tag: [u8; 3],
    used: usize,
    left: usize,
    last: bool,
}
impl CompressionDecoder for Reader {
    fn reset(&mut self) -> io::Result<()> {
        *self = Self::default();
        Ok(())
    }
    fn retained_bytes(&self) -> usize {
        0
    }
    fn step(&mut self, input: &[u8], out: &mut [u8]) -> io::Result<CodecProgress> {
        let mut consumed = 0;
        while self.prefix < HEADER.len() && consumed < input.len() {
            if input[consumed] != HEADER[self.prefix] {
                return Err(io::Error::new(
                    io::ErrorKind::Unsupported,
                    "stored mode requires uncompressed frames",
                ));
            }
            self.prefix += 1;
            consumed += 1;
        }
        while self.left == 0 && !self.last && consumed < input.len() {
            self.tag[self.used] = input[consumed];
            self.used += 1;
            consumed += 1;
            if self.used == 3 {
                let tag = u32::from_le_bytes([self.tag[0], self.tag[1], self.tag[2], 0]);
                self.used = 0;
                self.left = (tag >> 3) as usize;
                self.last = tag & 1 != 0;
                if tag & 6 != 0 || self.left > BLOCK {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidData,
                        "invalid or compressed block in stored frame",
                    ));
                }
            }
        }
        let produced = self.left.min(input.len() - consumed).min(out.len());
        out[..produced].copy_from_slice(&input[consumed..consumed + produced]);
        self.left -= produced;
        Ok(CodecProgress {
            consumed: consumed + produced,
            produced,
            remaining: usize::from(!self.last || self.left != 0),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn stored_frames_interoperate_and_survive_fragmented_io() {
        for n in [0, 1, BLOCK - 1, BLOCK, BLOCK + 1, 128 * BLOCK + 13] {
            let input: Vec<_> = (0..n).map(|i| i as u8).collect();
            let mut writer = Writer::default();
            writer.set_pledged_src_size(n as u64).unwrap();
            let mut encoded = Vec::new();
            let mut out = [0; 2048];
            for mut part in input.chunks(89) {
                while !part.is_empty() {
                    let p = writer
                        .step(part, &mut out, EncodeOperation::Continue)
                        .unwrap();
                    part = &part[p.consumed..];
                    encoded.extend_from_slice(&out[..p.produced]);
                }
            }
            let p = writer.step(&[], &mut out, EncodeOperation::Finish).unwrap();
            encoded.extend_from_slice(&out[..p.produced]);
            assert!(encoded.len() <= Stored.compress_bound(n).unwrap());
            assert_eq!(zstd::stream::decode_all(encoded.as_slice()).unwrap(), input);
            let mut reader = Reader::default();
            let mut decoded = Vec::new();
            for (i, b) in encoded.iter().enumerate() {
                let p = reader.step(std::slice::from_ref(b), &mut out).unwrap();
                assert_eq!(p.consumed, 1);
                assert_eq!(p.remaining == 0, i + 1 == encoded.len());
                decoded.extend_from_slice(&out[..p.produced]);
            }
            assert_eq!(decoded, input);
        }
    }

    #[test]
    fn rejects_compressed_and_oversized_blocks() {
        for tag in [[5, 0, 0], [9, 32, 0]] {
            let mut reader = Reader::default();
            reader.step(HEADER, &mut [0; 1]).unwrap();
            assert!(reader.step(&tag, &mut [0; 1]).is_err());
        }
    }
}
