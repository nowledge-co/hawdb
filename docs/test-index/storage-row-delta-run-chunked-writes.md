# Relational row delta runs are written in bounded chunks (#2163)

Owner: `relational::row_page::delta::tests::run_writer_keeps_golden_bytes_for_a_many_entry_run`; `relational::row_page::delta::tests::run_chunk_writer_bounds_writes_and_preserves_bytes`
Lane: `//crates/storage:hawdb_storage_tests` (existing storage unit lane)
Replay: `cargo test --locked -p hawdb-storage --lib relational::row_page::delta::tests::run_`

`write_run` issued three small writes per entry (strace showed 9-22k writes
of 150-300 B per seal, [#2163](https://github.com/nowledge-co/hawdb/issues/2163)).
It now buffers the header placeholder, entry descriptors and payload and
writes them in chunks of at most 64 KiB (a larger field is one write), flushing
before the header rewrite and `sync_all`. The golden test writes a 5,000-entry
run across three tables with rows of 0-299 bytes and requires the encoded
length and SHA-256 captured from the per-entry writer before the change, plus
an artifact digest that matches the file. The chunk-writer test counts writes
on a test writer: 20,000 fields plus an oversized field produce the exact byte
sequence in at most one write per half chunk, the oversized field in one write,
and a failed flush reports the context of the field that triggered it. Power
loss and fault-injection cases keep their existing owners in the same lane. No
new lane, profile or timeout.
