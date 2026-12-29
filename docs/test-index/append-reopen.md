# Strict append segment verification on reopen

Owner: `//crates/storage:hawdb_storage_tests` (Rust storage library).
Lane: existing storage unit suite on crate presubmit. Manual startup comparisons, no CI timing assertions.
Replay: `cargo test --locked -p hawdb-storage --lib -- append_table::`

The streamed reader checks the manifest's artifact binding and the header's
body binding over the same file bytes. Cases cover empty inputs, boundaries
on both sides of a chunk and the parallel threshold, partial final chunks,
a truncated stream with work outstanding, simultaneous reads sharing one
helper permit, and a large valid segment followed
by corruption with both original and recomputed external metadata. The
existing tampered-generation test covers the small serial path. No persisted
encoding or checkpoint-worker budget changes are required.

For manual measurements use the
[paired reopen probe](https://github.com/nowledge-co/hawdb-benchmark/tree/048075ddce520a767e38d4402a8463f79b930fe6/results/startup).
Point the benchmark's HawDB dependencies at the source under test, preserving
the release profile. Compare the same small and large fixtures, including
open through first page, admission, first page and cached read. Use the same
process concurrency and report load separately. Opening a new handle does
not guarantee cold OS caches.
