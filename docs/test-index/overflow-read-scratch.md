# Operation-local overflow hydration

Owner: hawdb-storage relational overflow publication and row demand unit tests
Lane: existing native storage unit tests with the test Zstd provider
Replay: `cargo test --locked -p hawdb-storage --lib -- relational::overflow:: relational::row_page::demand::`

Covers repeated and distinct compressed values, logical admission on hits,
operation boundaries, independent root identity and corrupt extent detection.
The immutable alias fixture exercises physical read-ahead, per-slice corruption
and budget rollback, FIFO eviction, and exact transient memory limits.
A mismatched length under a cached digest must still fail validation.
Counting positioned reads also cover aligned and partially overlapping windows, short reads and failure invalidation.
