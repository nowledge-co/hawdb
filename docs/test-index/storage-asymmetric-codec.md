# Pure-Rust asymmetric WORM codec and portable dictionary

Owner: `hawdb_storage::compression::asymmetric::tests`
Lane: `//crates/storage:hawdb_storage_tests` (in `//:hawdb_presubmit_crate_tests`)
Replay: `cargo test --locked -p hawdb-storage --lib -- compression::asymmetric::`; `bazel test --//:compression_test_support=true //crates/storage:hawdb_storage_tests --test_filter=compression::asymmetric`

Protects the zero-C-dependency, `wasm32-unknown-unknown`-compatible asymmetric
WORM codec (`AsymmetricMode::Fast` and `AsymmetricMode::Compact`), reusable
zero-allocation `AsymmetricDecoder` scratch bounds, deterministic
`AsymmetricDictionary` training/serialization/checksum validation, frame header
parsing (`parse_frame_header`), dictionary ID binding, and fail-closed rejection
of truncation, trailing garbage, non-zero Huffman padding bits, zero-length
blocks, non-canonical varints, and decoded-size amplification.

Manual release benchmark (`asymmetric_codec_benchmark`, `#[ignore]`):
`cargo test --release --locked -p hawdb-storage --lib asymmetric_codec_benchmark -- --ignored --nocapture`.
