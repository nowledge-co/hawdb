# Host-provided compression backend and Zstd 1.5.7/1.6.0 qualification (#1988)

Owner: `crates/storage/src/compression::`; `crates/storage/tests/compression_host_backend.rs`; `crates/search/src/build_memory::`; `crates/search/src/out_of_core/generation_writer/artifacts::encoding::tests`; `crates/search/src/cjk_dictionary::tests`; `tests/zstd-consumer/`; `tests/compression-consumer/`; `bindings/compression-zstd/`
Lane: `.github/workflows/zstd-compatibility.yml` jobs `Zstd 1.6 consumer and allocator` and `Injectable compression consumer`; `//crates/storage:hawdb_compression_host_backend_tests` (runs without `test-zstd`); existing storage/search unit lanes with `--features test-zstd`; `--//:compression_test_support=true` for ordinary Bazel core tests
Replay: `cargo test --locked -p hawdb-storage --lib compression::`; `cargo test --locked -p hawdb-storage --test compression_host_backend`; `cargo test --locked -p hawdb-search --lib build_memory::`; `cargo test --locked -p hawdb-search --lib artifacts::encoding::tests`; `cargo generate-lockfile --manifest-path tests/zstd-consumer/Cargo.toml && cargo test --locked --manifest-path tests/zstd-consumer/Cargo.toml && cargo test --locked --manifest-path tests/zstd-consumer/Cargo.toml --no-default-features`; `cargo generate-lockfile --manifest-path tests/compression-consumer/Cargo.toml && cargo test --locked --manifest-path tests/compression-consumer/Cargo.toml --features default-facade && cargo test --locked --manifest-path tests/compression-consumer/Cargo.toml --features host-zstd`; `cargo generate-lockfile --manifest-path bindings/compression-zstd/Cargo.toml && cargo test --locked --manifest-path bindings/compression-zstd/Cargo.toml`

The default facade dependency graph contains no `zstd`, `zstd-safe` or
`zstd-sys` crates and no binding adapter. Hosts install one immutable
process-wide `CompressionBackend`; absent-provider operations fail explicitly,
concurrent installation is safe, and a host provider installed first is
preserved. The `test-zstd` fixture is non-default and never a production
fallback. Ordinary Bazel core test commands select
`--//:compression_test_support=true` explicitly; `.bazelrc` is unchanged.
Binding-only tests omit the flag and exercise the independent adapter.

The Zstd 1.6 consumer resolves `zstd 0.14.5` / `zstd-safe 8.4.0` /
`zstd-sys 2.2.0+zstd.1.6.0` fresh, checks the native custom-memory ABI for
native and `wasm32-unknown-unknown`, and qualifies header parsing, empty and
truncated input rejection, abandoned frames, poisoned stream reuse, exact and
one-byte-short decoder admission, and boxed-state memory callback failures.
Storage's level-three peak-allocation case counts simultaneous native
allocations including Rust callback headers against the 8-MiB native
allowance; `qualified_levels_native_allocations_fit_workspace_admission`
extends that qualification across standard levels `1..=19` (including
`ARCHIVE_COMPRESSION_LEVEL = 12` at 52 MiB) while rejecting non-positive and
ultra (`>= 20`) levels. Search separately reserves its 32-KiB writer buffer and
checks retained decoder memory. Storage unit regressions also reject a provider
that reports frame completion before consuming the complete buffered frame
header (split and unsplit prefixes, followed by a valid reset) and pin exact
decoder-context accounting: `retained_bytes` excludes the boxed Rust decoder
state, and a provider that folds `size_of::<Self>()` into it is shown to exceed
the bound. Both versions remain pinned; other Zstd versions are rejected until
requalified. See
[allocator qualification](../ALLOCATORS.md#zstd-160-qualification-1988).

The injectable consumer covers absent-provider SQL refusal, concurrent
installation, native host encode/decode interoperability, invalid progress and
failure fencing, fallible CJK dictionary initialization with retry, and
three-process checkpoint interoperability for both an independent host and
the production binding adapter. The binding adapter also covers byte-split
streaming, concatenated/skippable/truncated frames, live `CCtx::sizeof()` and
exact/one-byte-short checkpoint reservation across qualified levels `1..=19`,
unqualified-level refusal, pre-growth resource refusal, retained permit release
and cleanup panic classification. These fixtures are unpublished independent
workspaces excluded from library archives. Ordinary locked CI retains Zstd
1.5.7 coverage; the workflow's ephemeral 1.6.0 lock is evidence only and must
not replace fresh resolution.
See [compression backends](../ALLOCATORS.md#host-provided-compression).
