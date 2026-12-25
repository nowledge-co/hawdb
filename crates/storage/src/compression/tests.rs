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

use super::*;
use std::cell::Cell;
use std::ptr;

#[cfg(not(target_arch = "wasm32"))]
mod checkpoint_memory;

#[derive(Clone, Copy, Default, Debug)]
struct Activity {
    allocations: usize,
    frees: usize,
    allocated_bytes: usize,
    freed_bytes: usize,
    peak_bytes: usize,
    fail_after: Option<usize>,
}

thread_local! {
    static ACTIVITY: Cell<Option<Activity>> = const { Cell::new(None) };
}

pub(super) fn reject_allocation() -> bool {
    ACTIVITY
        .try_with(|cell| {
            let Some(mut activity) = cell.get() else {
                return false;
            };
            let Some(remaining) = activity.fail_after else {
                return false;
            };
            if remaining == 0 {
                return true;
            }
            activity.fail_after = Some(remaining - 1);
            cell.set(Some(activity));
            false
        })
        .unwrap_or(false)
}

pub(super) fn record_allocation(bytes: usize, allocate: bool) {
    let _ = ACTIVITY.try_with(|cell| {
        if let Some(mut activity) = cell.get() {
            if allocate {
                activity.allocations = activity.allocations.saturating_add(1);
                activity.allocated_bytes = activity.allocated_bytes.saturating_add(bytes);
                activity.peak_bytes = activity
                    .peak_bytes
                    .max(activity.allocated_bytes - activity.freed_bytes);
            } else {
                activity.frees = activity.frees.saturating_add(1);
                activity.freed_bytes = activity.freed_bytes.saturating_add(bytes);
            }
            cell.set(Some(activity));
        }
    });
}

fn observe<T>(fail_after: Option<usize>, run: impl FnOnce() -> T) -> (T, Activity) {
    struct Reset;
    impl Drop for Reset {
        fn drop(&mut self) {
            ACTIVITY.set(None);
        }
    }
    assert!(ACTIVITY
        .replace(Some(Activity {
            fail_after,
            ..Activity::default()
        }))
        .is_none());
    let reset = Reset;
    let result = run();
    let activity = ACTIVITY.get().unwrap();
    drop(reset);
    assert_eq!(activity.allocations, activity.frees, "{activity:?}");
    assert_eq!(
        activity.allocated_bytes, activity.freed_bytes,
        "{activity:?}"
    );
    (result, activity)
}

#[test]
fn allocation_prefix_preserves_alignment_and_handles_null_and_overflow() {
    let (_, activity) = observe(None, || {
        // SAFETY: each successful allocation is freed once with its original pointer.
        unsafe {
            context::free(ptr::null_mut(), ptr::null_mut());
            assert!(context::allocate(ptr::null_mut(), usize::MAX).is_null());
            assert!(context::allocate(ptr::null_mut(), isize::MAX as usize).is_null());
            for size in [0, 1, 15, 16, 17, 4096] {
                let allocation = context::allocate(ptr::null_mut(), size);
                assert!(!allocation.is_null());
                assert_eq!(allocation as usize % 16, 0);
                ptr::write_bytes(allocation.cast::<u8>(), 0xa5, size);
                context::free(ptr::null_mut(), allocation);
            }
        }
    });
    assert_eq!(activity.allocations, 6);
}

#[test]
fn streams_match_the_existing_codec_and_release_all_native_allocations() {
    let input: Vec<_> = (0..300_000).map(|i| (i * 37) as u8).collect();
    for level in [-1, 0, 3, 9] {
        let oracle = zstd::stream::encode_all(input.as_slice(), level).unwrap();
        let (encoded, activity) = observe(None, || encode_all(input.as_slice(), level).unwrap());
        assert_eq!(encoded, oracle);
        assert!(activity.allocations >= 2);
        let (decoded, activity) = observe(None, || {
            let mut decoder = Decoder::new(encoded.as_slice()).unwrap();
            let mut decoded = Vec::new();
            decoder.read_to_end(&mut decoded).unwrap();
            decoded
        });
        assert_eq!(decoded, input);
        assert!(activity.allocations >= 2);
    }
    let empty = encode_all(&[][..], 3).unwrap();
    assert_eq!(empty, zstd::stream::encode_all(&[][..], 3).unwrap());
}

#[test]
fn level_three_native_allocations_fit_search_workspace_admission() {
    // Include callback headers and simultaneous context/workspace ownership.
    // Search separately admits its 32-KiB Rust writer buffer. Exercise both
    // unknown-size streams and pledged slices beyond the default window size.
    let mut state = 42u64;
    let input: Vec<u8> = (0..5 * 1024 * 1024)
        .map(|_| {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            state as u8
        })
        .collect();
    for bytes in [0, 1, 1024, 128 * 1024, input.len()] {
        for pledged in [false, true] {
            let (encoded, activity) = observe(None, || {
                if pledged {
                    encode_slice(&input[..bytes], 3).unwrap()
                } else {
                    encode_all(&input[..bytes], 3).unwrap()
                }
            });
            assert!(activity.peak_bytes <= 8 * 1024 * 1024, "{activity:?}");
            assert_eq!(
                zstd::stream::decode_all(encoded.as_slice()).unwrap(),
                input[..bytes]
            );
        }
    }
}

#[test]
fn qualified_levels_native_allocations_fit_workspace_admission() {
    assert_eq!(
        encoder_workspace_bytes(DEFAULT_COMPRESSION_LEVEL).unwrap(),
        8 * 1024 * 1024
    );
    assert_eq!(
        encoder_workspace_bytes(ARCHIVE_COMPRESSION_LEVEL).unwrap(),
        52 * 1024 * 1024
    );
    for invalid in [i32::MIN, -1, 0, 20, 22, i32::MAX] {
        let err = encoder_workspace_bytes(invalid).unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::Unsupported, "level={invalid}");
    }

    let mut state = 42u64;
    let payload: Vec<u8> = (0..128 * 1024)
        .map(|_| {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            state as u8
        })
        .collect();
    let structured = br#"{"kind":"memory","tenant":"acme","tags":["rust","zstd"],"body":"Structured archive payload for qualified compression level verification."}"#.repeat(16);

    for level in MIN_QUALIFIED_COMPRESSION_LEVEL..=MAX_QUALIFIED_COMPRESSION_LEVEL {
        let bound = encoder_workspace_bytes(level).unwrap();
        // Unknown-size (unpledged) streams always allocate the full worst-case
        // native CCtx workspace for the level's largest window/table row.
        for &(slice, pledged) in &[
            (&[][..], false),
            (&payload[..1024], false),
            (structured.as_slice(), false),
            (structured.as_slice(), true),
            (payload.as_slice(), true),
        ] {
            let (encoded, activity) = observe(None, || {
                if pledged {
                    encode_slice(slice, level).unwrap()
                } else {
                    encode_all(slice, level).unwrap()
                }
            });
            assert!(
                activity.peak_bytes <= bound,
                "level={level} pledged={pledged} len={} peak={} bound={bound}",
                slice.len(),
                activity.peak_bytes
            );
            assert_eq!(zstd::stream::decode_all(encoded.as_slice()).unwrap(), slice);
        }

        // Verify FrameEncoder workspace growth/reuse stays within the same bound.
        let (_, reuse) = observe(None, || {
            let mut encoder = FrameEncoder::new(level).unwrap();
            for &(slice, pledged) in &[
                (&structured[..64], true),
                (structured.as_slice(), true),
                (&payload[..1024], false),
            ] {
                let mut frame = encoder
                    .frame(pledged.then_some(slice.len() as u64), Vec::new())
                    .unwrap();
                frame.write_all(slice).unwrap();
                let encoded = frame.finish().unwrap();
                assert_eq!(zstd::stream::decode_all(encoded.as_slice()).unwrap(), slice);
            }
            encoder.close().unwrap();
        });
        assert!(
            reuse.peak_bytes <= bound,
            "level={level} reuse peak={} bound={bound}",
            reuse.peak_bytes
        );
    }
}

#[test]
fn tiny_io_buffers_support_flush_concatenation_and_skippable_frames() {
    let mut encoder = Encoder::new(Vec::new(), 3).unwrap();
    encoder.write_all(b"first").unwrap();
    encoder.flush().unwrap();
    encoder.write_all(b"second").unwrap();
    let mut frames = encoder.finish().unwrap();
    frames.extend(0x184d2a50u32.to_le_bytes());
    frames.extend(3u32.to_le_bytes());
    frames.extend(b"xyz");
    frames.extend(zstd::stream::encode_all(&b"third"[..], 3).unwrap());
    let (decoded, _) = observe(None, || {
        let mut decoder =
            Decoder::with_buffer(BufReader::with_capacity(1, frames.as_slice())).unwrap();
        let mut decoded = Vec::new();
        let mut byte = [0];
        while decoder.read(&mut byte).unwrap() != 0 {
            decoded.push(byte[0]);
        }
        decoded
    });
    assert_eq!(decoded, b"firstsecondthird");
}

#[test]
fn context_and_workspace_failures_release_previous_allocations() {
    let input = vec![7; 300_000];
    let encoded = zstd::stream::encode_all(input.as_slice(), 3).unwrap();
    for fail_after in [0, 1] {
        let (result, _) = observe(Some(fail_after), || encode_all(input.as_slice(), 3));
        assert!(result.is_err());
        let (result, _) = observe(Some(fail_after), || {
            let mut decoder = Decoder::new(encoded.as_slice())?;
            decoder.read_to_end(&mut Vec::new())
        });
        assert!(result.is_err());
    }
}

#[test]
fn malformed_truncated_and_failed_sink_paths_release_workspaces() {
    let encoded = encode_all(&b"test payload"[..], 3).unwrap();
    for input in [&b"invalid frame"[..], &encoded[..encoded.len() - 1]] {
        let (result, _) = observe(None, || {
            let mut decoder = Decoder::new(input)?;
            decoder.read_to_end(&mut Vec::new())
        });
        assert!(result.is_err());
    }
    struct FailedSink;
    impl Write for FailedSink {
        fn write(&mut self, _: &[u8]) -> io::Result<usize> {
            Err(io::Error::other("injected sink failure"))
        }
        fn flush(&mut self) -> io::Result<()> {
            Ok(())
        }
    }
    let (result, _) = observe(None, || {
        let mut encoder = Encoder::new(FailedSink, 3)?;
        encoder.write_all(b"test payload")?;
        encoder.finish()
    });
    assert!(result.is_err());
}

#[test]
fn short_magic_prefixes_report_incomplete_frame_and_release_context() {
    let magic = 0xfd2fb528u32.to_le_bytes();
    for length in 0..magic.len() {
        let (_, activity) = observe(None, || {
            let input = BufReader::with_capacity(1, &magic[..length]);
            let mut decoder = Decoder::with_buffer(input).unwrap();
            let mut decoded = Vec::new();
            let error = decoder.read_to_end(&mut decoded).unwrap_err();
            assert_eq!(error.kind(), io::ErrorKind::UnexpectedEof);
            assert_eq!(error.to_string(), "incomplete frame");
            assert!(decoded.is_empty());
        });
        assert_eq!(activity.allocations, 1);
    }
}

#[test]
fn native_error_requires_reset_before_context_reuse() {
    let mut context = DecompressionContext::new().unwrap();
    let mut bytes = [0; 64];
    assert!(context.step(b"invalid frame", &mut bytes).is_err());
    assert!(context.step(&[], &mut bytes).is_err());
    context.reset().unwrap();
    let encoded = encode_all(&b"valid"[..], 3).unwrap();
    let (mut consumed, mut written) = (0, 0);
    loop {
        let progress = context
            .step(&encoded[consumed..], &mut bytes[written..])
            .unwrap();
        consumed += progress.consumed;
        written += progress.produced;
        if progress.remaining == 0 {
            break;
        }
    }
    assert_eq!(&bytes[..written], b"valid");
}

#[test]
fn legacy_magic_is_rejected_before_creating_a_libc_owned_decoder() {
    let (_, activity) = observe(None, || {
        let mut decoder = Decoder::with_buffer(&[0x27, 0xb5, 0x2f, 0xfd][..]).unwrap();
        let error = decoder.read(&mut [0; 8]).unwrap_err();
        assert_eq!(error.kind(), io::ErrorKind::InvalidData);
    });
    assert_eq!(activity.allocations, 1);
}

#[test]
fn partially_used_context_can_move_to_another_host_thread() {
    let encoded = encode_all(&b"cross-thread ownership"[..], 3).unwrap();
    let mut decoder = Decoder::new(encoded.as_slice()).unwrap();
    let mut first = [0];
    decoder.read_exact(&mut first).unwrap();
    std::thread::scope(|scope| {
        scope
            .spawn(move || {
                let mut remaining = Vec::new();
                decoder.read_to_end(&mut remaining).unwrap();
                assert_eq!(remaining, b"ross-thread ownership");
            })
            .join()
            .unwrap();
    });
    assert_eq!(first, [b'c']);
}

#[test]
fn known_slice_frames_bound_decoder_workspace_and_keep_payloads_identical() {
    let input = "界🙂".repeat(800).into_bytes();
    let unknown_size = encode_all(input.as_slice(), 3).unwrap();
    let known_size = encode_slice(&input, 3).unwrap();
    assert_eq!(
        zstd::zstd_safe::get_frame_content_size(&known_size).unwrap(),
        Some(input.len() as u64)
    );
    let decode = |encoded: &[u8]| {
        observe(None, || {
            let mut decoder = Decoder::with_buffer(encoded).unwrap();
            let mut decoded = Vec::new();
            decoder.read_to_end(&mut decoded).unwrap();
            decoded
        })
    };
    let (old_value, old_memory) = decode(&unknown_size);
    let (new_value, new_memory) = decode(&known_size);
    assert_eq!(old_value, input);
    assert_eq!(new_value, input);
    assert!(new_memory.allocated_bytes < old_memory.allocated_bytes);
    assert!(new_memory.allocated_bytes < 2 * 1024 * 1024);
}

#[test]
fn pledged_frame_size_mismatch_is_rejected_at_completion() {
    let mut encoder = Encoder::new(Vec::new(), 3).unwrap();
    encoder.set_pledged_src_size(20).unwrap();
    encoder.write_all(b"short").unwrap();
    assert!(encoder.finish().is_err());
}

#[test]
fn abandoned_or_failed_frame_writer_cannot_publish_another_frame() {
    let mut encoder = FrameEncoder::new(3).unwrap();
    drop(encoder.frame(Some(1), Vec::new()).unwrap());
    assert!(encoder.frame(None, Vec::new()).is_err());

    struct BrokenSink;
    impl Write for BrokenSink {
        fn write(&mut self, _: &[u8]) -> io::Result<usize> {
            Err(io::Error::other("sink failure"))
        }
        fn flush(&mut self) -> io::Result<()> {
            Err(io::Error::other("sink failure"))
        }
    }
    let mut encoder = FrameEncoder::new(3).unwrap();
    let mut frame = encoder.frame(None, BrokenSink).unwrap();
    assert!(frame.flush().is_err());
    assert!(frame.write(b"later").is_err());
    assert!(frame.finish().is_err());
    assert!(encoder.frame(None, Vec::new()).is_err());
}

const TEST_NATIVE_BYTES: usize = 4 * 1024;
const TEST_MAGIC: [u8; 4] = 0xfd2fb528u32.to_le_bytes();
const TEST_HEADER: [u8; 6] = [0x28, 0xb5, 0x2f, 0xfd, 0x20, 0x01];
// Last raw block with the one-byte payload B.
const TEST_BLOCK: [u8; 4] = [9, 0, 0, 0x42];

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum TestDecoderMode {
    PrematureZero,
    PrematureAfterMagic,
    PrematureAfterHeader,
    Normal,
    InclusiveAccounting,
}

struct TestDecoder {
    mode: TestDecoderMode,
    header_seen: bool,
}

impl CompressionDecoder for TestDecoder {
    fn reset(&mut self) -> io::Result<()> {
        self.mode = TestDecoderMode::Normal;
        self.header_seen = false;
        Ok(())
    }

    fn retained_bytes(&self) -> usize {
        match self.mode {
            TestDecoderMode::InclusiveAccounting => TEST_NATIVE_BYTES + size_of::<Self>(),
            TestDecoderMode::PrematureZero
            | TestDecoderMode::PrematureAfterMagic
            | TestDecoderMode::PrematureAfterHeader
            | TestDecoderMode::Normal => TEST_NATIVE_BYTES,
        }
    }

    fn step(&mut self, input: &[u8], output: &mut [u8]) -> io::Result<CodecProgress> {
        match self.mode {
            TestDecoderMode::PrematureZero => Ok(CodecProgress {
                consumed: 0,
                produced: 0,
                remaining: 0,
            }),
            TestDecoderMode::PrematureAfterMagic => Ok(CodecProgress {
                consumed: input.len().min(4),
                produced: 0,
                remaining: 0,
            }),
            TestDecoderMode::PrematureAfterHeader => Ok(CodecProgress {
                consumed: input.len(),
                produced: 0,
                remaining: 0,
            }),
            TestDecoderMode::Normal | TestDecoderMode::InclusiveAccounting => {
                if !self.header_seen {
                    assert!(input.starts_with(&TEST_MAGIC));
                    self.header_seen = true;
                    return Ok(CodecProgress {
                        consumed: input.len(),
                        produced: 0,
                        remaining: TEST_BLOCK.len(),
                    });
                }
                assert_eq!(input, TEST_BLOCK);
                output[0] = 0x42;
                Ok(CodecProgress {
                    consumed: input.len(),
                    produced: 1,
                    remaining: 0,
                })
            }
        }
    }
}

#[test]
fn decoder_rejects_premature_completion_before_the_buffered_magic_is_consumed() {
    let mut context = DecompressionContext::with_test_decoder(TestDecoder {
        mode: TestDecoderMode::PrematureZero,
        header_seen: false,
    });
    let mut output = [0u8; 8];

    assert_eq!(
        context.step(&TEST_HEADER[..2], &mut output).unwrap(),
        CodecProgress {
            consumed: 2,
            produced: 0,
            remaining: 2,
        }
    );
    let error = context.step(&TEST_HEADER[2..], &mut output).unwrap_err();
    assert_eq!(error.kind(), io::ErrorKind::InvalidData);
    assert_eq!(
        error.to_string(),
        "compression decoder completed before consuming the complete frame header"
    );
    // A failed context stays fenced until an explicit reset.
    assert!(context.step(&TEST_HEADER, &mut output).is_err());

    context.reset().unwrap();
    assert_eq!(
        context.step(&TEST_HEADER, &mut output).unwrap(),
        CodecProgress {
            consumed: 6,
            produced: 0,
            remaining: 4,
        }
    );
    assert_eq!(context.step(&TEST_BLOCK, &mut output).unwrap().remaining, 0);
    assert_eq!(&output[..1], &[0x42]);
}

#[test]
fn decoder_rejects_completion_after_magic_but_before_the_header_is_consumed() {
    let mut context = DecompressionContext::with_test_decoder(TestDecoder {
        mode: TestDecoderMode::PrematureAfterMagic,
        header_seen: false,
    });
    let mut output = [0u8; 8];
    let error = context.step(&TEST_HEADER, &mut output).unwrap_err();
    assert_eq!(
        error.to_string(),
        "compression decoder completed before consuming the complete frame header"
    );
    context.reset().unwrap();
    assert_eq!(
        context.step(&TEST_HEADER, &mut output).unwrap().remaining,
        4
    );
    assert_eq!(context.step(&TEST_BLOCK, &mut output).unwrap().remaining, 0);
}

#[test]
fn decoder_rejects_completion_after_header_before_a_block() {
    for split in [false, true] {
        let mut context = DecompressionContext::with_test_decoder(TestDecoder {
            mode: TestDecoderMode::PrematureAfterHeader,
            header_seen: false,
        });
        let mut output = [0; 8];
        if split {
            context.step(&TEST_HEADER[..2], &mut output).unwrap();
        }
        let header = if split {
            &TEST_HEADER[2..]
        } else {
            &TEST_HEADER[..]
        };
        let error = context.step(header, &mut output).unwrap_err();
        assert_eq!(error.kind(), io::ErrorKind::InvalidData);
        assert_eq!(
            error.to_string(),
            "compression decoder completed before the minimum frame length"
        );
        assert!(context.step(&TEST_HEADER, &mut output).is_err());
        context.reset().unwrap();
        assert_eq!(
            context.step(&TEST_HEADER, &mut output).unwrap().remaining,
            4
        );
        assert_eq!(context.step(&TEST_BLOCK, &mut output).unwrap().remaining, 0);
    }
}

#[test]
fn decoder_rejects_skippable_frame_before_declared_payload() {
    let mut context = DecompressionContext::with_test_decoder(TestDecoder {
        mode: TestDecoderMode::PrematureAfterHeader,
        header_seen: false,
    });
    let mut output = [0; 8];
    let header = [0x50, 0x2a, 0x4d, 0x18, 4, 0, 0, 0];
    let error = context.step(&header, &mut output).unwrap_err();
    assert_eq!(error.kind(), io::ErrorKind::InvalidData);
    assert_eq!(
        error.to_string(),
        "compression decoder completed before the minimum frame length"
    );
}

#[test]
fn decoder_accepts_empty_skippable_frame_at_header_boundary() {
    let mut context = DecompressionContext::with_test_decoder(TestDecoder {
        mode: TestDecoderMode::PrematureAfterHeader,
        header_seen: false,
    });
    let mut output = [0; 8];
    let header = [0x50, 0x2a, 0x4d, 0x18, 0, 0, 0, 0];
    assert_eq!(
        context.step(&header, &mut output).unwrap(),
        CodecProgress {
            consumed: header.len(),
            produced: 0,
            remaining: 0,
        }
    );
}

#[test]
fn decoder_rejects_completion_before_declared_checksum() {
    let mut context = DecompressionContext::with_test_decoder(TestDecoder {
        mode: TestDecoderMode::Normal,
        header_seen: false,
    });
    let mut output = [0; 8];
    let mut header = TEST_HEADER;
    header[4] |= 0x04;
    assert_eq!(context.step(&header, &mut output).unwrap().remaining, 4);
    let error = context.step(&TEST_BLOCK, &mut output).unwrap_err();
    assert_eq!(error.kind(), io::ErrorKind::InvalidData);
    assert_eq!(
        error.to_string(),
        "compression decoder completed before the minimum frame length"
    );
}

#[test]
fn magic_only_input_remains_incomplete() {
    let mut context = DecompressionContext::with_test_decoder(TestDecoder {
        mode: TestDecoderMode::Normal,
        header_seen: false,
    });
    let mut output = [0u8; 8];
    assert_eq!(
        context.step(&TEST_MAGIC, &mut output).unwrap(),
        CodecProgress {
            consumed: 4,
            produced: 0,
            remaining: 1,
        }
    );
}

#[test]
fn decoder_sizeof_matches_an_exact_context_bound_without_double_counting() {
    let bound = TEST_NATIVE_BYTES + size_of::<TestDecoder>();
    let exclusive = DecompressionContext::with_test_decoder(TestDecoder {
        mode: TestDecoderMode::Normal,
        header_seen: false,
    });
    assert_eq!(exclusive.sizeof(), bound);

    // A provider that folds its boxed Rust state into retained_bytes exceeds
    // the bound because DecoderState accounts that state separately.
    let inclusive = DecompressionContext::with_test_decoder(TestDecoder {
        mode: TestDecoderMode::InclusiveAccounting,
        header_seen: false,
    });
    assert_eq!(inclusive.sizeof(), bound + size_of::<TestDecoder>());
}
