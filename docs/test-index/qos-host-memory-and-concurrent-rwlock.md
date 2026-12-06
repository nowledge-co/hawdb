# QoS Host Memory and Concurrent RwLock Read Views

Owner: `//crates/qos:hawdb_qos_tests`, `//crates/telemetry:hawdb_telemetry_tests`, `//:hawdb_unit_tests`
Lane: `unit`
Replay: `cargo test --locked -p hawdb-qos --lib host_memory && cargo test --locked -p hawdb-telemetry --all-features --lib && cargo test --locked --lib concurrent_embedded_parallel_sql_and_cypher_reads_share_published_rwlock && cargo test --locked --lib concurrent_sql_reads_reuse_cached_view_and_interleave_with_writes`

## Purpose and Failure Modes

- Verifies native host memory detection in `hawdb-qos` without the `sysinfo` dependency (Linux/Android `/proc/meminfo` parsing and `MemAvailable` fallback, Apple `sysctl` + `host_statistics64`, FreeBSD `sysctlbyname`, Windows `GlobalMemoryStatusEx`, and fail-closed unsupported target handling for NetBSD/other Unix and WASM without referencing absent platform constants).
- Verifies shared `RwLock` read-view publication on `EmbeddedOwner` and `CommitSequencer` under multi-threaded SQL/Cypher reads and interleaved writes, including single-lookup SQL view reuse across prepare and execute.
- Verifies `OpenTelemetryMetrics` static label resolution preserves known SQL/Cypher operation names, query languages, and `retryable` flags without heap allocations on common paths while retaining fallback fidelity for custom labels.

## Scope

- Features: default (`hawdb-qos`, `hawdb`) and `--all-features` (`hawdb-telemetry` with `opentelemetry`).
- Fixtures: in-memory `HawDBConcurrentEmbedded`, in-memory `ConcurrentDatabase`, and synthetic `/proc/meminfo` snapshots plus live host memory probes.
