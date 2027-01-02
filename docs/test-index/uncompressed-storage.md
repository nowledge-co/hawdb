# Uncompressed frame and OLTP persistence controls

Owner: hawdb-storage compression unit tests and tools/oltp
Lane: native storage unit tests and manual independent OLTP workspace
Replay: `cargo test --locked -p hawdb-storage --lib -- compression::stored`; run `cargo test --locked --manifest-path tools/oltp/Cargo.toml` with and without `--features zstd`.

Checks byte-fragmented input, frame boundaries and independent native decoding.
The manual control exercises wide-row WAL reopen, checkpoint and readback.
