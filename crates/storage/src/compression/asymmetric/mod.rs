// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

//! Pure-Rust, zero-C-dependency asymmetric WORM (Write-Once, Read-Many) codec
//! for immutable storage payloads.
//!
//! Combines a misa77-inspired split-stream optimal-parse LZ77 parser with 4-way
//! interleaved L1-resident canonical 11-bit Huffman coding and optional portable
//! trained prefix dictionaries + pre-compiled shared Huffman tables.
//!
//! Design properties:
//! - **Portable & WASM-native**: zero C dependencies and zero `unsafe`, running
//!   identically on native hosts and `wasm32-unknown-unknown` (`--no-default-features`).
//! - **Bounded, zero-allocation decode**: [`AsymmetricDecoder`] retains a fixed
//!   `~260 KiB` workspace and decodes into caller buffers with zero heap allocations.
//! - **Fail-closed framing**: [`parse_frame_header`] exposes `uncompressed_len` and
//!   `dict_id` before allocation; dictionary ID mismatches, corrupt checksums,
//!   truncated/padded bitstreams, zero-length blocks, and amplification beyond
//!   `max_decoded_bytes` are rejected as `io::ErrorKind::InvalidData`/`UnexpectedEof`.

mod codec;
mod dict;
mod huffman;

pub use codec::{
    decode_bounded, decode_with_dict_bounded, encode, encode_with_dict, parse_frame_header,
    AsymmetricDecoder, AsymmetricFrameHeader, AsymmetricMode, BLOCK_SIZE,
};
pub use dict::{AsymmetricDictionary, MAX_DICTIONARY_BYTES};

#[cfg(test)]
mod tests {
    use super::*;
    use std::io;

    fn sample_json_records(count: usize) -> Vec<Vec<u8>> {
        let types = ["memory", "insight", "thread", "entity", "note", "task"];
        let tags = ["rust", "storage", "graph", "vector", "wasm", "codec"];
        (0..count)
            .map(|i| {
                format!(
                    "{{\"id\":\"mem_{i:06}\",\"kind\":\"{}\",\"workspace\":\"default\",\
                     \"title\":\"Knowledge item {i} about {} compression\",\
                     \"tags\":[\"{}\",\"{}\"],\"created_at\":\"2026-12-22T{:02}:{:02}:00Z\",\
                     \"score\":0.{:04},\"summary\":\"Immutable archival record for topic {}\"}}",
                    types[i % types.len()],
                    tags[i % tags.len()],
                    tags[i % tags.len()],
                    tags[(i + 2) % tags.len()],
                    (i / 60) % 24,
                    i % 60,
                    (i * 37) % 10_000,
                    tags[(i + 1) % tags.len()],
                )
                .into_bytes()
            })
            .collect()
    }

    #[test]
    fn round_trips_empty_tiny_repetitive_incompressible_and_multiblock() {
        let mut decoder = AsymmetricDecoder::new();
        assert!(decoder.scratch_bytes() <= 280 * 1024);

        let mut rng = 0x9e37_79b9_7f4a_7c15u64;
        let random_4k: Vec<u8> = (0..4096)
            .map(|_| {
                rng ^= rng << 13;
                rng ^= rng >> 7;
                rng ^= rng << 17;
                rng as u8
            })
            .collect();

        let multiblock_json: Vec<u8> = sample_json_records(1_600)
            .into_iter()
            .flat_map(|mut r| {
                r.push(b'\n');
                r
            })
            .collect();
        assert!(multiblock_json.len() > BLOCK_SIZE * 2);

        let rle_overlap: Vec<u8> = b"abc".iter().copied().cycle().take(10_000).collect();
        let single_byte = vec![0xABu8; 5_000];

        let cases: Vec<(&str, Vec<u8>)> = vec![
            ("empty", Vec::new()),
            ("1_byte", vec![42]),
            ("15_bytes", b"short-raw-slice".to_vec()),
            ("16_bytes", b"0123456789abcdef".to_vec()),
            ("single_byte_rle", single_byte),
            ("overlap_pattern", rle_overlap),
            ("random_4k", random_4k),
            ("multiblock_json", multiblock_json),
        ];

        for (name, input) in cases {
            for mode in [AsymmetricMode::Fast, AsymmetricMode::Compact] {
                let encoded = encode(&input, mode);
                let header = parse_frame_header(&encoded).unwrap();
                assert_eq!(header.version, 1, "{name} {mode:?}");
                assert_eq!(header.dict_id, None, "{name} {mode:?}");
                assert_eq!(header.uncompressed_len, input.len() as u64);

                let decoded = decoder.decode_bounded(&encoded, input.len()).unwrap();
                assert_eq!(decoded, input, "{name} {mode:?}");

                let mut out = vec![0u8; input.len()];
                let n = decoder.decode_into(&encoded, &mut out).unwrap();
                assert_eq!(n, input.len(), "{name} {mode:?}");
                assert_eq!(out, input, "{name} {mode:?}");
            }
        }
    }

    #[test]
    fn dictionary_training_is_deterministic_portable_and_shrinks_small_records() {
        let records = sample_json_records(300);
        let train_refs: Vec<&[u8]> = records[..200].iter().map(Vec::as_slice).collect();
        let test_records = &records[200..];

        let dict_a = AsymmetricDictionary::train(&train_refs, 16 * 1024);
        let dict_b = AsymmetricDictionary::train(&train_refs, 16 * 1024);
        assert_eq!(dict_a.id(), dict_b.id());
        assert_eq!(dict_a.to_bytes(), dict_b.to_bytes());
        assert!(dict_a.content_len() > 0 && dict_a.content_len() <= 16 * 1024);

        let serialized = dict_a.to_bytes();
        let reloaded = AsymmetricDictionary::from_bytes(&serialized).unwrap();
        assert_eq!(reloaded.id(), dict_a.id());
        assert_eq!(reloaded.content_len(), dict_a.content_len());

        let mut decoder = AsymmetricDecoder::new();
        let mut raw_total = 0usize;
        let mut standalone_total = 0usize;
        let mut dict_total = 0usize;

        for record in test_records {
            raw_total += record.len();
            let standalone = encode(record, AsymmetricMode::Compact);
            standalone_total += standalone.len();

            let with_dict = encode_with_dict(record, AsymmetricMode::Compact, Some(&reloaded));
            dict_total += with_dict.len();

            let header = parse_frame_header(&with_dict).unwrap();
            assert_eq!(header.dict_id, Some(reloaded.id()));
            assert_eq!(header.uncompressed_len, record.len() as u64);

            let decoded = decoder
                .decode_with_dict_bounded(&with_dict, Some(&reloaded), record.len())
                .unwrap();
            assert_eq!(decoded, *record);
        }

        // Dictionary compression must substantially beat standalone compression on small records.
        assert!(
            dict_total * 10 < standalone_total * 6,
            "expected dict ({dict_total}B) < 60% of standalone ({standalone_total}B), raw={raw_total}B"
        );
    }

    #[test]
    fn dictionary_id_mismatch_and_corrupt_dictionaries_fail_closed() {
        let records_a = sample_json_records(40);
        let refs_a: Vec<&[u8]> = records_a.iter().map(Vec::as_slice).collect();
        let dict_a = AsymmetricDictionary::train(&refs_a, 4096);

        let records_b: Vec<Vec<u8>> = (0..40)
            .map(|i| format!("completely-different-domain-record-{i:04}-payload").into_bytes())
            .collect();
        let refs_b: Vec<&[u8]> = records_b.iter().map(Vec::as_slice).collect();
        let dict_b = AsymmetricDictionary::train(&refs_b, 4096);
        assert_ne!(dict_a.id(), dict_b.id());

        let frame_with_dict =
            encode_with_dict(&records_a[0], AsymmetricMode::Compact, Some(&dict_a));
        let frame_standalone = encode(&records_a[0], AsymmetricMode::Compact);

        let mut decoder = AsymmetricDecoder::new();
        // Missing dictionary fails closed.
        assert_eq!(
            decoder
                .decode_with_dict_bounded(&frame_with_dict, None, 4096)
                .unwrap_err()
                .kind(),
            io::ErrorKind::InvalidData
        );
        // Wrong dictionary fails closed.
        assert_eq!(
            decoder
                .decode_with_dict_bounded(&frame_with_dict, Some(&dict_b), 4096)
                .unwrap_err()
                .kind(),
            io::ErrorKind::InvalidData
        );
        // Supplying a dictionary to a standalone frame fails closed.
        assert_eq!(
            decoder
                .decode_with_dict_bounded(&frame_standalone, Some(&dict_a), 4096)
                .unwrap_err()
                .kind(),
            io::ErrorKind::InvalidData
        );

        // Corrupting dictionary header, checksum, or length fails closed.
        let dict_bytes = dict_a.to_bytes();
        let mut bad_crc = dict_bytes.clone();
        let mid = bad_crc.len() / 2;
        bad_crc[mid] ^= 0x5A;
        assert!(AsymmetricDictionary::from_bytes(&bad_crc).is_err());

        let mut bad_magic = dict_bytes.clone();
        bad_magic[0] = b'X';
        assert!(AsymmetricDictionary::from_bytes(&bad_magic).is_err());

        assert!(AsymmetricDictionary::from_bytes(&dict_bytes[..dict_bytes.len() - 1]).is_err());
    }

    #[test]
    fn corrupt_truncated_padded_zero_block_and_amplified_frames_fail_closed() {
        let payload: Vec<u8> = sample_json_records(40)
            .into_iter()
            .flat_map(|mut r| {
                r.push(b'\n');
                r
            })
            .collect();

        for mode in [AsymmetricMode::Fast, AsymmetricMode::Compact] {
            let encoded = encode(&payload, mode);

            // Amplification bound is enforced before decoding.
            assert_eq!(
                decode_bounded(&encoded, payload.len() - 1)
                    .unwrap_err()
                    .kind(),
                io::ErrorKind::InvalidData
            );

            // Every truncation fails closed without panicking.
            for cut in [0, 1, 2, 3, 4, encoded.len() / 2, encoded.len() - 1] {
                assert!(
                    decode_bounded(&encoded[..cut], payload.len()).is_err(),
                    "{mode:?} cut={cut}"
                );
            }

            // Trailing garbage byte fails closed.
            let mut trailing = encoded.clone();
            trailing.push(0);
            assert!(decode_bounded(&trailing, payload.len()).is_err());

            // Reserved flag bits fail closed.
            let mut bad_flags = encoded.clone();
            bad_flags[2] |= 0x20;
            assert!(decode_bounded(&bad_flags, payload.len()).is_err());

            // Unsupported version fails closed.
            let mut bad_ver = encoded.clone();
            bad_ver[2] = (bad_ver[2] & !0x0F) | 2;
            assert!(decode_bounded(&bad_ver, payload.len()).is_err());
        }

        // Crafted zero-length block inside a non-empty frame must fail closed (never infinite-loop).
        let zero_block_frame = vec![b'H', b'A', 1, 10, 0, 0];
        assert_eq!(
            decode_bounded(&zero_block_frame, 64).unwrap_err().kind(),
            io::ErrorKind::InvalidData
        );

        // Non-canonical overlong varint in header fails closed.
        let non_canonical_varint = vec![b'H', b'A', 1, 0x80, 0x00];
        assert_eq!(
            parse_frame_header(&non_canonical_varint)
                .unwrap_err()
                .kind(),
            io::ErrorKind::InvalidData
        );
    }

    #[test]
    #[ignore = "manual release benchmark comparing asymmetric codec against zstd-3 and zstd-19"]
    fn asymmetric_codec_benchmark() {
        use std::hint::black_box;
        use std::time::Instant;

        let records = sample_json_records(2_000);
        let bulk: Vec<u8> = records
            .iter()
            .flat_map(|r| r.iter().copied().chain(std::iter::once(b'\n')))
            .collect();

        let measure = |label: &str, raw: &[u8], enc: &[u8], enc_us: u128, dec_us: u128| {
            let ratio = raw.len() as f64 / enc.len().max(1) as f64;
            let dec_mbps = if dec_us > 0 {
                (raw.len() as f64 / (1024.0 * 1024.0)) / (dec_us as f64 / 1e6)
            } else {
                0.0
            };
            println!(
                "{label:<22} raw={:>8}B enc={:>7}B ratio={:>5.2}x enc={:>6}us dec={:>5}us ({:>6.1} MB/s)",
                raw.len(),
                enc.len(),
                ratio,
                enc_us,
                dec_us,
                dec_mbps
            );
        };

        let mut decoder = AsymmetricDecoder::new();
        let mut out = vec![0u8; bulk.len()];

        for (label, mode) in [
            ("asymmetric_fast", AsymmetricMode::Fast),
            ("asymmetric_compact", AsymmetricMode::Compact),
        ] {
            let t0 = Instant::now();
            let enc = encode(black_box(&bulk), mode);
            let enc_us = t0.elapsed().as_micros();
            let iters = 10u128;
            let t1 = Instant::now();
            for _ in 0..iters {
                let n = decoder
                    .decode_into(black_box(&enc), black_box(&mut out))
                    .unwrap();
                black_box(n);
            }
            let dec_us = t1.elapsed().as_micros() / iters;
            assert_eq!(out, bulk);
            measure(label, &bulk, &enc, enc_us, dec_us);
        }

        for (label, level) in [("zstd_3", 3), ("zstd_19", 19)] {
            let t0 = Instant::now();
            let enc = zstd::bulk::compress(black_box(&bulk), level).unwrap();
            let enc_us = t0.elapsed().as_micros();
            let iters = 10u128;
            let t1 = Instant::now();
            for _ in 0..iters {
                let n = zstd::bulk::Decompressor::new()
                    .unwrap()
                    .decompress_to_buffer(black_box(&enc), black_box(out.as_mut_slice()))
                    .unwrap();
                black_box(n);
            }
            let dec_us = t1.elapsed().as_micros() / iters;
            assert_eq!(out, bulk);
            measure(label, &bulk, &enc, enc_us, dec_us);
        }

        // Small-record dictionary benchmark (1000 records of ~220 B each).
        let train_refs: Vec<&[u8]> = records[..500].iter().map(Vec::as_slice).collect();
        let eval_records = &records[500..1500];
        let dict = AsymmetricDictionary::train(&train_refs, 16 * 1024);
        let raw_small: usize = eval_records.iter().map(Vec::len).sum();

        let t0 = Instant::now();
        let enc_dict: Vec<Vec<u8>> = eval_records
            .iter()
            .map(|r| encode_with_dict(r, AsymmetricMode::Compact, Some(&dict)))
            .collect();
        let dict_enc_us = t0.elapsed().as_micros();
        let mut small_out = vec![0u8; 4096];
        let t1 = Instant::now();
        for (enc, orig) in enc_dict.iter().zip(eval_records) {
            let n = decoder
                .decode_with_dict_into(enc, Some(&dict), &mut small_out[..orig.len()])
                .unwrap();
            debug_assert_eq!(n, orig.len());
        }
        let dict_dec_us = t1.elapsed().as_micros();
        let dict_bytes: usize = enc_dict.iter().map(Vec::len).sum();

        let zstd_small_bytes: usize = eval_records
            .iter()
            .map(|r| zstd::bulk::compress(r, 3).unwrap().len())
            .sum();
        println!(
            "SMALL_1K_RECORDS raw={}B zstd3_nodict={}B ({:.2}x) asym_dict={}B ({:.2}x, enc={}us dec={}us, dict={}B)",
            raw_small,
            zstd_small_bytes,
            raw_small as f64 / zstd_small_bytes as f64,
            dict_bytes,
            raw_small as f64 / dict_bytes as f64,
            dict_enc_us,
            dict_dec_us,
            dict.to_bytes().len(),
        );
    }
}
