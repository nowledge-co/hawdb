# C FFI fresh-process compression backend initialization (#2530)

Owner: `bindings/ffi/src/maintenance_tests.rs` (`restore_installs_compression_backend_in_fresh_process`); `bindings/ffi/src/dump_tests.rs` (`import_installs_compression_backend_in_fresh_process`)
Lane: `//bindings/ffi:hawdb_ffi_tests` (existing Native Bindings lane)
Replay: `bazel test //bindings/ffi:hawdb_ffi_tests --test_arg=installs_compression_backend_in_fresh_process`; `cargo test --locked --manifest-path bindings/ffi/Cargo.toml -- installs_compression_backend_in_fresh_process --nocapture`

Protects handle-less C FFI entry points (`hawdb_restore` and `hawdb_import`, plus Node, Bun, and Android Kotlin callers) against failing with `compression backend is not installed` when invoked before any `hawdb_open` or `hawdb_open_in_memory` in a fresh process. Each test builds a persistent backup or logical dump in the parent, spawns an isolated child process of the test binary via `std::env::current_exe()` (`--exact`) that calls `hawdb_restore` or `hawdb_import` with no prior open or `install()`, then reopens the result in the parent and verifies the persisted SQL rows and graph data. Runs without `test-zstd` under the standard repository profile.
