// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

use super::*;
use hawdb_storage::compression as codec;
use std::io::Read;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

#[derive(Debug)]
struct Ledger {
    live: Arc<AtomicUsize>,
    limit: usize,
    panic_release: Arc<AtomicBool>,
}

#[derive(Debug)]
struct Permit {
    live: Arc<AtomicUsize>,
    bytes: usize,
    panic_release: Arc<AtomicBool>,
}

impl RuntimeMemoryPermit for Permit {
    fn bytes(&self) -> u64 {
        self.bytes as u64
    }
}

impl Drop for Permit {
    fn drop(&mut self) {
        self.live.fetch_sub(self.bytes, Ordering::SeqCst);
        assert!(
            !self.panic_release.swap(false, Ordering::SeqCst),
            "host refund panic"
        );
    }
}

impl hawdb::RuntimeMemoryController for Ledger {
    fn reserve(
        &self,
        bytes: u64,
        _: u64,
    ) -> Result<Box<dyn RuntimeMemoryPermit>, hawdb::RuntimeMemoryError> {
        let bytes = bytes as usize;
        let available = self.limit - self.live.load(Ordering::SeqCst);
        if bytes > available {
            return Err(hawdb::RuntimeMemoryError::ReservationExceeded {
                requested_bytes: bytes as u64,
                available_bytes: available as u64,
            });
        }
        self.live.fetch_add(bytes, Ordering::SeqCst);
        Ok(Box::new(Permit {
            live: self.live.clone(),
            bytes,
            panic_release: self.panic_release.clone(),
        }))
    }
}

#[test]
fn binding_admission_precedes_growth_and_cleanup_preserves_failure() {
    let ledger = Arc::new(Ledger {
        live: Arc::new(AtomicUsize::new(0)),
        limit: 2 * MIB,
        panic_release: Arc::new(AtomicBool::new(false)),
    });
    let work = CheckpointWorkContext::new(
        hawdb::RuntimeTaskContext::default().with_memory_controller(ledger.clone()),
    );
    let mut decoder = Decoder::new(Some(&work)).unwrap();
    let small = zstd::stream::encode_all(&b"small"[..], 3).unwrap();
    assert_eq!(decoder.step(&small, &mut [0; 100]).unwrap().remaining, 0);
    assert_eq!(
        ledger.live.load(Ordering::SeqCst),
        DECODER_NATIVE_BYTES + MIB
    );
    decoder.reset().unwrap();
    let before = decoder.retained_bytes();
    // Unknown-size frame with a 128 MiB window, followed by an empty last block.
    let large = [0x28, 0xb5, 0x2f, 0xfd, 0, 17 << 3, 1, 0, 0];
    assert!(decoder.step(&large, &mut [0; 100]).is_err());
    assert_eq!(decoder.retained_bytes(), before);
    drop(decoder);
    assert_eq!(ledger.live.load(Ordering::SeqCst), 0);
    assert!(ZstdBackend.encoder(3, Some(&work)).is_err());
    assert_eq!(ledger.live.load(Ordering::SeqCst), 0);
    let failure = work.classify(|scoped| -> io::Result<()> {
        let decoder = Decoder::new(Some(scoped))?;
        ledger.panic_release.store(true, Ordering::SeqCst);
        drop(decoder);
        Ok(())
    });
    assert!(failure.is_err());
    assert_eq!(ledger.live.load(Ordering::SeqCst), 0);
}

#[test]
fn binding_codec_streaming_and_reuse() {
    install();
    install();
    let mut decoder = codec::DecompressionContext::new().unwrap();
    for len in [0, 1, 100, 300_000, 2_000_000, 10] {
        let payload: Vec<_> = (0..len).map(|i| ((i * 31 + i / 123) % 251) as u8).collect();
        let encoded = codec::encode_all(payload.as_slice(), 3).unwrap();
        assert_eq!(
            zstd::stream::decode_all(encoded.as_slice()).unwrap(),
            payload
        );
        let reference = zstd::stream::encode_all(payload.as_slice(), 3).unwrap();
        decoder.reset().unwrap();
        let mut position = 0;
        let mut decoded = Vec::new();
        loop {
            let end = (position + 1).min(reference.len());
            let mut output = [0; 79];
            let progress = decoder
                .step(&reference[position..end], &mut output)
                .unwrap();
            position += progress.consumed;
            decoded.extend_from_slice(&output[..progress.produced]);
            if progress.remaining == 0 {
                break;
            }
            assert!(progress.consumed != 0 || progress.produced != 0);
        }
        assert_eq!(position, reference.len());
        assert_eq!(decoded, payload);
        assert!(decoder.sizeof() < 4 * MIB);
    }
    let mut frames = codec::encode_all(&b"first"[..], 3).unwrap();
    frames.extend_from_slice(&[0x50, 0x2a, 0x4d, 0x18, 3, 0, 0, 0, 1, 2, 3]);
    frames.extend(codec::encode_all(&b"second"[..], 3).unwrap());
    let mut output = Vec::new();
    codec::Decoder::new(frames.as_slice())
        .unwrap()
        .read_to_end(&mut output)
        .unwrap();
    assert_eq!(output, b"firstsecond");
    frames.pop();
    assert!(codec::Decoder::new(frames.as_slice())
        .unwrap()
        .read_to_end(&mut Vec::new())
        .is_err());
    assert!(ZstdBackend.encoder(22, None).is_err());
    assert!(ZstdBackend
        .decoder_buffer_bytes(&FrameHeader {
            window_bytes: MAX_WINDOW + 1,
            content_bytes: None,
            block_bytes: 128 * 1024,
            skippable: false,
        })
        .is_err());
    assert!(
        size_of::<Decoder>() + DECODER_NATIVE_BYTES < ZstdBackend.decoder_context_bytes().unwrap()
    );
}

#[test]
fn binding_qualified_levels_fit_bounds_and_admit_checkpoint_memory() {
    install();
    assert_eq!(
        ZstdBackend
            .encoder_workspace_bytes(DEFAULT_COMPRESSION_LEVEL)
            .unwrap(),
        8 * MIB
    );
    assert_eq!(
        ZstdBackend
            .encoder_workspace_bytes(ARCHIVE_COMPRESSION_LEVEL)
            .unwrap(),
        52 * MIB
    );
    for invalid in [-1, 0, 20, 22] {
        let err = ZstdBackend
            .encoder(invalid, None)
            .err()
            .expect("unqualified level must fail");
        assert_eq!(err.kind(), io::ErrorKind::Unsupported, "level={invalid}");
        let err = ZstdBackend.encoder_workspace_bytes(invalid).unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::Unsupported, "level={invalid}");
    }

    let sample = br#"{"id":42,"kind":"archive","payload":"Structured text for high-level Zstd binding qualification."}"#.repeat(256);
    for level in MIN_QUALIFIED_COMPRESSION_LEVEL..=MAX_QUALIFIED_COMPRESSION_LEVEL {
        let native_bound = encoder_native_bytes(level).unwrap();
        let workspace_bound = ZstdBackend.encoder_workspace_bytes(level).unwrap();
        assert!(
            native_bound + size_of::<Encoder>() <= workspace_bound,
            "level={level}"
        );

        // Verify live CCtx native footprint on an unpledged stream fits inside
        // the admitted native bound for every qualified level.
        let mut context = safe::CCtx::try_create().unwrap();
        native(context.set_parameter(safe::CParameter::CompressionLevel(level))).unwrap();
        let mut encoded = vec![0u8; safe::compress_bound(sample.len()) + 64];
        let mut input = InBuffer::around(&sample);
        let mut output = OutBuffer::around(&mut encoded);
        let remaining = native(context.compress_stream2(
            &mut output,
            &mut input,
            safe::zstd_sys::ZSTD_EndDirective::ZSTD_e_end,
        ))
        .unwrap();
        assert_eq!(remaining, 0);
        assert!(
            context.sizeof() <= native_bound,
            "level={level} sizeof={} native_bound={native_bound}",
            context.sizeof()
        );
        let written = output.pos();
        encoded.truncate(written);
        assert_eq!(
            zstd::stream::decode_all(encoded.as_slice()).unwrap(),
            sample
        );
    }

    // Verify high-level streaming interoperability and strict checkpoint
    // reservation (including one-byte-short refusal and full refund).
    let encoded_default = codec::encode_all(sample.as_slice(), DEFAULT_COMPRESSION_LEVEL).unwrap();
    let encoded_archive = codec::encode_all(sample.as_slice(), ARCHIVE_COMPRESSION_LEVEL).unwrap();
    assert!(encoded_archive.len() <= encoded_default.len());
    let mut decoded = Vec::new();
    codec::Decoder::new(encoded_archive.as_slice())
        .unwrap()
        .read_to_end(&mut decoded)
        .unwrap();
    assert_eq!(decoded, sample);

    let archive_native = encoder_native_bytes(ARCHIVE_COMPRESSION_LEVEL).unwrap();
    let short_ledger = Arc::new(Ledger {
        live: Arc::new(AtomicUsize::new(0)),
        limit: archive_native - 1,
        panic_release: Arc::new(AtomicBool::new(false)),
    });
    let short_work = CheckpointWorkContext::new(
        hawdb::RuntimeTaskContext::default().with_memory_controller(short_ledger.clone()),
    );
    assert!(ZstdBackend
        .encoder(ARCHIVE_COMPRESSION_LEVEL, Some(&short_work))
        .is_err());
    assert_eq!(short_ledger.live.load(Ordering::SeqCst), 0);

    let exact_ledger = Arc::new(Ledger {
        live: Arc::new(AtomicUsize::new(0)),
        limit: archive_native + size_of::<Encoder>(),
        panic_release: Arc::new(AtomicBool::new(false)),
    });
    let exact_work = CheckpointWorkContext::new(
        hawdb::RuntimeTaskContext::default().with_memory_controller(exact_ledger.clone()),
    );
    let state = ZstdBackend
        .encoder(ARCHIVE_COMPRESSION_LEVEL, Some(&exact_work))
        .expect("exact budget must admit archive encoder");
    assert_eq!(
        exact_ledger.live.load(Ordering::SeqCst),
        archive_native + size_of::<Encoder>()
    );
    drop(state);
    assert_eq!(exact_ledger.live.load(Ordering::SeqCst), 0);
}
