# Experimental browser runtime

HawDB's Rust facade can run an in-memory database on
`wasm32-unknown-unknown` with default features disabled. This is the runtime
foundation for #732, implemented by #733. It is a toy/development capability,
not a production browser database.

The consumer's Rust WASM package depends on the ordinary facade:

```toml
hawdb = { path = "../hawdb", default-features = false }
```

Construct `Database::new()` or `Database::new_with_config(...)`, then use
`query`, `query_with_params`, and the existing transaction APIs. A new handle
starts empty. The database lasts only as long as the WASM instance.
`Database::open*` rejects persistent storage on this target.

The consumer also owns allocator selection in its final WASM `cdylib`.
HawDB does not register an allocator or pull a native allocator into this
target. A host may inject a WASM-compatible `GlobalAlloc` implementation with
`#[global_allocator]`; without one, Rust's target default applies. Native Mem's
`mimalloc` selection does not carry across into a separate WASM module. See
[the allocator contract](ALLOCATORS.md) for target-gated host configuration and
the portable host-allocator regression.

The browser target excludes the native Jieba analyzer and its bundled 2.1 MB
dictionary. Han n-gram tokens remain available, but Jieba word segmentation is
not; the analyzer format identity differs so a WASM-built projection cannot be
mistaken for a native one. Native builds, including Mem's default-features
disabled configuration, keep the full native analyzer.

The development example in `examples/wasm_playground.rs` supplies a thin
wasm-bindgen query bridge (#734). `examples/wasm-playground/` supplies the page
and a single **Dedicated Web Worker** (#735). It runs on the user's device,
not in Cloudflare Workers. Neither is a production browser SDK.

The deployed site and playground are [hawdb.ai](https://hawdb.ai), built from
[nowledge-co/hawdb-website](https://github.com/nowledge-co/hawdb-website).
That repository is the consuming frontend: it pins a HawDB revision and binds
`Database::new`, `query`, `query_sql`, and `Value`. The pages below describe
the in-tree development example, which is separate from that deployment.

## Query playground

Install the pinned Rust toolchain, `wasm32-unknown-unknown` target, LLVM tools,
Python 3, Clang with a WASM backend, and the wasm-bindgen CLI matching
`Cargo.lock` (currently `0.2.130`):

```sh
rustup target add wasm32-unknown-unknown
rustup component add llvm-tools
cargo install wasm-bindgen-cli --version 0.2.130 --locked
bash scripts/build-wasm-playground.sh
python3 -m http.server 8080 --bind 127.0.0.1 --directory examples/wasm-playground
```

Open `http://127.0.0.1:8080/`. The build script uses locked dependencies,
disables default features, links a real `cdylib` example, and generates the
JS/WASM files into the ignored `examples/wasm-playground/pkg/` directory. It
selects Rust's LLVM archiver to avoid Apple's incompatible archive layout;
target-specific `CC_wasm32_unknown_unknown` and `AR_wasm32_unknown_unknown`
overrides remain available. Generated files are local build output, not a
public deployment or a release artifact.

Use **Create graph**, then **Read nodes** or **Traverse**, and press **Run
query** after selecting each example. One `Database` remains in one Worker
across submissions. Initialization and queries share one serial queue; the page
disables Run while a request is pending. Default storage mode is **Memory
(ephemeral)** where reloading creates an empty database; optional **OPFS
(persistent on this origin)** mode persists checksummed snapshots across
reloads under a single-writer Web Lock. Invalid queries display a structured
error and allow another query. The page inserts result text through
`textContent`. The page and smoke use the same Worker client
(`examples/wasm-playground/client.js`), which attaches to browser `Worker`s via
`addEventListener` and also supports Node.js `worker_threads` for protocol
testing.

`examples/wasm-playground/wasm-loader.js` fetches `pkg/wasm_playground_bg.wasm`
and uses `WebAssembly.compileStreaming` only when the response `Content-Type`
is `application/wasm`, falling back to `arrayBuffer()` + `WebAssembly.compile`
for static servers that omit the WASM MIME type. The compiled
`WebAssembly.Module` is returned on the `ready` message and cached in the page
keyed by its resolved WASM URL.

A WASM trap or unexpected bridge exception permanently stops that Worker,
rejects pending requests, and disables Run. It never silently creates a
replacement database. Choosing **New instance** (or reloading the page)
explicitly discards the old Worker and opens a fresh in-memory database (or
reopens the persisted OPFS database in OPFS mode); **New instance** passes the
cached `WebAssembly.Module` to the new Worker so it instantiates without
redownloading or recompiling the `.wasm` binary. A query interrupted by a trap
still has an uncertain outcome. Ordinary structured parse, query, and limit
errors remain recoverable.

The Worker accepts `{id, type: "initialize", storage?, directory?, compiledModule?}`,
`{id, type: "execute", query: "..."}`, or `{id, type: "close"}`. Initialization
returns `{id, status: "ready", storage, restored, generation?, compiledModule?}`.
Execution returns either
`{id, status: "ok", columns: [...], rows: [[...]], persisted?: {generation, bytes}}`
or `{id, status: "error", error: {kind, message}}`. Closing returns
`{id, status: "closed"}` after flushing and closing any open OPFS sync access
handles. Rows retain the facade's column order and write outcomes. Every value
uses `{type, value}`:

- `int64` and `float64` carry decimal strings; integers never pass through a
  JavaScript Number. Non-finite floats retain their string representation.
- `decimal` carries exact decimal text, including its scale, without passing
  through a JavaScript Number.
- `null`, `bool`, and `string` retain their corresponding JSON values.
- `binary` carries an array of byte values; `uuid` carries its canonical string.
- `list` and `map` contain recursively tagged values, including returned graph
  values. Rust database handles remain internal.

The example limits query input to 64 KiB, read results to 256 rows and 1 MiB
of engine-accounted payload, and encoded display output to 8 MiB. These are
independent budgets: value tags, column names, JSON escaping and nested values
add display overhead absent from the engine payload estimate. Wide boolean/null
results can therefore pass engine admission and fail the display limit. A
`response_limit` error explicitly reports `engine_query_succeeded: true` and
`max_encoded_bytes`, with no partial rows; return fewer columns/rows or smaller
nested values. The response buffer never grows past its encoded limit. It supplies
a five-second cooperative query deadline through the existing runtime.
Limit failures return errors without partial rows. Successful writes remain
committed even if their response cannot fit the display limit. These controls
are not a whole-process heap bound or preemptive cancellation guarantee.

### Optional OPFS snapshot persistence

When the host selects `storage: "opfs"` (via `examples/wasm-playground/opfs-session.js`
and `examples/wasm-playground/opfs-storage.js`), the Dedicated Worker persists
the database into an isolated OPFS subdirectory (`hawdb-playground/`) using
synchronous `FileSystemSyncAccessHandle` I/O — without requiring `SharedArrayBuffer`
or COOP/COEP headers:

- **Portable snapshot format**: `Database::export_logical_dump_archive`,
  `verify_logical_dump_archive`, and `Database::import_logical_dump_archive_with_config`
  encode and restore HawDB's format-1 logical dump inside a single CRC32C-checksummed
  `HWDUMP01` buffer (`QueryBridge.exportSnapshot()` / `QueryBridge.fromSnapshot()`).
  Native `Database::open` still rejects disk paths on `wasm32-unknown-unknown`.
- **Dual-slot atomic publication**: `opfs-storage.js` maintains `slot-a.hawdb`,
  `slot-b.hawdb`, and a 64-byte dual-record `manifest.hawdb` (two alternating
  32-byte `HWOPFS01` records holding generation, active slot, payload length,
  payload CRC32, and header CRC32). Mutations only export and commit when
  `QueryBridge.commitEpoch()` advances; read-only queries write zero bytes.
  Each commit writes and flushes the inactive slot before flushing the next
  alternating manifest slot. On generation 1, `commit()` writes both 32-byte
  records into `manifest.hawdb`: a checksummed `HWOPFS01` generation-0 initial
  sentinel at offset 0 and generation 1 at offset 32. On reopen, a truly new
  empty store is accepted only when `manifest.hawdb`, `slot-a.hawdb`, and
  `slot-b.hawdb` are all absent or 0 bytes; if `manifest.hawdb` is missing or
  truncated to 0 bytes while either snapshot slot exists with data, open
  **fails closed** (`OPFS_MANIFEST_CORRUPT`) without creating or modifying any
  artifact. For non-empty manifests, recovery accepts only an exact 64-byte
  file where both alternating 32-byte `HWOPFS01` records pass header CRC32 and
  form a consecutive pair (`(gen 1, gen-0 sentinel)` or `(gen N, gen N-1)`).
  An all-zero 32-byte record never decodes as valid, so zeroing, flipping, or
  truncating any manifest record after acknowledgement **fails closed**
  (`OPFS_MANIFEST_RECORD_CORRUPT`) rather than silently rolling back to an
  older generation. Likewise, if a clean manifest's newest record points to a
  missing or corrupt slot, normal open **fails closed**
  (`OPFS_NEWEST_SLOT_CORRUPT`), and if the newest slot is intact while its peer
  slot file is missing, normal open **fails closed** (`OPFS_MISSING_SLOT_FILE`);
  in neither case does open recreate the missing file. In all corruption cases
  the existing directory entries and bytes are retained untouched, and any
  intact generation is exposed only via an explicit read-only salvage action
  (`recoverOlder: true` / **Recover snapshot**), which refuses mutations
  (`OPFS_SALVAGE_READ_ONLY`) so retained evidence is never overwritten. If a
  non-empty manifest has no valid published record at all, open fails closed
  (`OPFS_MANIFEST_CORRUPT`) without wiping data.
- **Single-writer Web Locks exclusion**: `opfs-session.js` acquires a
  non-blocking exclusive Web Lock (`navigator.locks.request("hawdb-wasm-opfs-playground", { ifAvailable: true })`)
  before starting an OPFS Worker or running cleanup. A second tab, window, or
  session on the same origin is refused immediately (`OPFS_LOCK_HELD`).
- **Independent Cleanup Worker and browser lock retries**: Chrome throws
  `NoModificationAllowedError` and Safari throws `InvalidStateError` while a
  closing Worker is still releasing `FileSystemSyncAccessHandle` locks. Opening
  and cleanup retry both errors with bounded deadlines (3 s on open, 15 s on
  cleanup, 100 ms interval) and preserve the browser error on timeout. Clean
  `close()` closes every sync handle inside the Worker before terminating and
  releasing the Web Lock while keeping OPFS data. Destructive `discard()`
  (**Clear OPFS**) terminates the main Worker **while keeping the Web Lock
  held**, spawns `examples/wasm-playground/storage-cleanup-worker.js` to probe
  every file under `hawdb-playground/` until unlocked, recursively deletes only
  that subdirectory, verifies `NotFoundError`, and only then releases the Web
  Lock so sibling OPFS root files remain untouched.
- **Durability boundary**: OPFS snapshot persistence survives browser reloads
  on the same origin for a single writer tab. It is an experimental browser
  playground capability, not a native power-loss-qualified storage engine.

### Static release packaging and preview

After running `bash scripts/build-wasm-playground.sh`, package the built
directory into a content-addressed static release with precompressed `.gz`
(level 6, deterministic mtime) and optional `.br` (quality 5, requires `brotli`
on `PATH`) representations and a SHA-256 `manifest.json`:

```sh
python3 scripts/package-wasm-playground.py package build-wasm-release \
  --build-dir examples/wasm-playground
python3 scripts/package-wasm-playground.py verify build-wasm-release
python3 scripts/package-wasm-playground.py serve build-wasm-release --port 0
```

The output directory must be new. Root `index.html` points its module entry at
`./releases/<build-hash>/app.js`, where `<build-hash>` hashes every packaged
input including HTML, JavaScript, and the compiled `.wasm`. The preview server
validates every SHA-256 and byte length in `manifest.json` before listening,
serves only listed assets, and negotiates `Accept-Encoding` (returning `406 Not
Acceptable` when all available codings are excluded), `HEAD`, and
encoding-specific `ETag` / `If-None-Match` (`304 Not Modified` without a
misleading `Content-Length: 0`).

For a static host or CDN:

| Response | Recommended headers |
| --- | --- |
| Root `index.html` | `Cache-Control: no-cache`, `Vary: Accept-Encoding` |
| `releases/<build-hash>/*` | `Cache-Control: public, max-age=31536000, immutable`, `Vary: Accept-Encoding` |
| Precompressed `.gz` / `.br` served at the asset URL | `Content-Encoding: gzip` or `br`, preserving original `Content-Type` (`application/wasm`, `text/javascript; charset=utf-8`, `text/html; charset=utf-8`) |

HawDB's browser build is single-threaded (`wasm32-unknown-unknown`) and does
not require `SharedArrayBuffer` or COOP/COEP headers.

### Repeatable playground smoke

After building and serving the page, run in the browser's developer console:

```js
await (await import("./smoke.js")).runSmoke()
await (await import("./smoke.js")).runOpfsSmoke()
```

`runSmoke()` creates a separate real Worker and in-memory database, submits
requests before initialization completes, and checks serial write/read ordering,
compiled `WebAssembly.Module` reuse and isolation across a fresh Worker,
relationship traversal, int64 precision, scalar/null/graph values,
parse/protocol error recovery, input admission, and result-limit failure with
subsequent recovery. `runOpfsSmoke()` exercises an isolated OPFS smoke
directory, verifying dual-slot snapshot persistence on writes, zero OPFS writes
on read-only queries, Web Locks single-writer exclusion on concurrent open and
cleanup, `close()` + reopen recovery of graph and `int64` precision,
`discard()` cleanup via `storage-cleanup-worker.js`, and preservation of
sibling OPFS root files.

On 2026-10-02, the initial playground (`d320f426`) was exercised in Chrome
155 on macOS ARM64: the Worker smoke returned `passed` for 267 requests. On
2026-12-06, the updated playground built with `scripts/build-wasm-playground.sh`
(`wasm-bindgen 0.2.130`) was exercised in headless Chrome `158.0.8127.108` on
macOS ARM64 across both the packaged preview server (`application/wasm` + `gzip`)
and a `no-store` `application/octet-stream` MIME-fallback server: first
initialization, create/read (`9223372036854775807`), explicit **New instance**
reset reusing the cached `WebAssembly.Module` with zero extra `.wasm` fetches
and empty post-reset reads, and `runSmoke()` (267 requests including cached
module reuse/isolation across a second Worker) all passed. On 2026-12-07, the
OPFS-enabled playground packaged with `package-wasm-playground.py` (12 assets)
was exercised in headless Chrome `158.0.8127.108` on macOS ARM64: `runSmoke()`
(267 requests), `runOpfsSmoke()`, real page UI OPFS write (`gen 1`, 1531 B) ->
second-tab Web Lock refusal (`already open in another tab`) -> full page reload
recovery (`9223372036854775807` intact, read-only query skipping OPFS write) ->
**Clear OPFS** via Cleanup Worker returning empty rows all passed with zero
console errors. JavaScript regressions (Node.js 22 or newer, owned by
`.github/workflows/wasm-playground.yml`) and packager regressions (owned by
`//:wasm_playground_package_script_test` in `//:hawdb_unit_tests`) are
available with:

```sh
cargo test --locked -p hawdb --no-default-features --features test-zstd --lib logical_dump::
cargo test --locked -p hawdb --no-default-features --features test-zstd --example wasm_playground
bazel test //:hawdb_wasm_playground_bridge_tests //:hawdb_in_memory_portable_tests //:wasm_playground_package_script_test
node --test examples/wasm-playground/worker.test.js
python3 scripts/package-wasm-playground.test.py -v
```

## SIMD enabled by default

Shared exact vector arithmetic selects the `simd128` kernel on `wasm32` by
default, including external consumer packages and minimal-feature builds.
The kernel enables SIMD on its functions, so consumers do not need global
`RUSTFLAGS`, `+simd128`, nightly Rust, or a Cargo feature. Vectors below 16
dimensions retain the existing scalar path. Native kernel selection is unchanged.

Generated modules that retain this kernel require an engine with standard
WebAssembly SIMD. An engine without SIMD rejects such a module during validation;
there is no runtime scalar fallback for those engines. The small-vector scalar
path does not remove that module requirement. Relaxed SIMD, WASM threads, shared
memory and cross-origin isolation are not required.

The kernel preserves finite-value validation, coordinate-order `f64` sums,
distance/score bits, unaligned encoded inputs and cooperative work boundaries.
This accelerates the existing shared scalar distance APIs and SQL/Cypher
distance expressions; it does not enable the excluded vector-search/index backend.

Run the kernel parity suite in actual WASM without global target-feature flags:

```sh
CARGO_TARGET_WASM32_UNKNOWN_UNKNOWN_RUNNER=wasm-bindgen-test-runner \
  cargo test --locked -p hawdb-core --target wasm32-unknown-unknown \
    --lib vector::kernel::tests::
```

This suite uses Node.js by default. It covers default dispatch, scalar/SIMD bit
parity, short/unaligned loads, extreme values, tails and cancellation/error
precedence. The `in_memory_portable` browser Worker suite separately covers
ordered scalar equality through SQL/Cypher at the dispatch and work boundaries.

For a manual, serialized same-kernel-workload comparison in the repository-wide
release profile:

```sh
CARGO_TARGET_WASM32_UNKNOWN_UNKNOWN_RUNNER=wasm-bindgen-test-runner \
  cargo test --locked --release -p hawdb-core --target wasm32-unknown-unknown \
    --lib vector::kernel::measurement::wasm_kernel_measurement \
    -- --include-ignored --nocapture
```

The probe rotates scalar/default arms after three warmups, records 11 samples
per arm and checks exact sum checksums. It covers 3/16/32/384/768/1536/8193
dimensions, four arithmetic modes and slice/unaligned encoded candidates.
Report compilation separately from execution, and do not infer other engines'
performance from one local runtime. This probe is manual and excluded from CI.

## Build

Use the repository's pinned Rust toolchain and lockfile:

```sh
rustup target add wasm32-unknown-unknown
cargo build --locked -p hawdb --lib --no-default-features --features test-zstd --target wasm32-unknown-unknown
```

This builds a Rust library for a consuming WASM package; the consumer owns its
`cdylib` and wasm-bindgen JS exports. The playground build script above is the
standalone example using this same library.

The existing compression dependency still builds C code. A Clang with a
`wasm32` backend and an LLVM archiver are required. On macOS, Apple's `ar` can
produce archives which subsequently fail WASM linking with undefined `ZSTD_*`
symbols. Use `llvm-ar`, for example the one shipped in Rust's LLVM tools:

```sh
rustup component add llvm-tools
rust_host=$(rustc -vV | sed -n 's/^host: //p')
export CC_wasm32_unknown_unknown=clang
export AR_wasm32_unknown_unknown="$(rustc --print sysroot)/lib/rustlib/$rust_host/bin/llvm-ar"
```

Set these before the build/test commands. They affect only cross-compilation,
not the database's production control plane. `cargo check` alone does not
validate the C archive or the final WASM link.

## Browser verification

`tests/in_memory_portable.rs` exercises the real facade in a dedicated browser
Worker using wasm-bindgen-test. It checks parameterized graph writes and
traversal, error recovery, transaction rollback/commit, SQL UUIDv7 generation,
deadline cancellation, result limits, and explicit persistence/spill rejection.

Install the CLI version matching wasm-bindgen in `Cargo.lock` (currently
`0.2.130`), plus Chrome and a compatible ChromeDriver on `PATH`:

```sh
cargo install wasm-bindgen-cli --version 0.2.130 --locked
CARGO_TARGET_WASM32_UNKNOWN_UNKNOWN_RUNNER=wasm-bindgen-test-runner \
  WASM_BINDGEN_USE_BROWSER=1 \
  cargo test --locked -p hawdb --no-default-features --features test-zstd \
    --target wasm32-unknown-unknown --test in_memory_portable
```

The runner launches headless Chrome. `CHROMEDRIVER` can name an explicit driver
path. This is a runtime smoke test, not a comprehensive cross-browser promise.
The common tests also run natively:

```sh
cargo test --locked -p hawdb --no-default-features --features test-zstd --test in_memory_portable
bazel test //:hawdb_in_memory_portable_tests
```

`tests/host_allocator.rs` is a separate consumer with an instrumented global
allocator. It checks graph/SQL allocation and database/result deallocation
through the public facade, plus Zstd context/workspace allocation and release,
on native and browser WASM builds. Keeping it separate
preserves the target-default allocator coverage in `in_memory_portable`.

```sh
CARGO_TARGET_WASM32_UNKNOWN_UNKNOWN_RUNNER=wasm-bindgen-test-runner \
  WASM_BINDGEN_USE_BROWSER=1 \
  cargo test --locked -p hawdb --no-default-features --features test-zstd \
    --target wasm32-unknown-unknown --test host_allocator
```

Run the affected native Bazel tests and the local fuzz checks required by
`AGENTS.md` when changing shared runtime code. Browser tests do not replace
native regression or recovery coverage.

## Supported boundary

- Query semantics come from the existing engine; no browser-specific parser or
  executor is introduced. Browser clocks back timing/deadlines and UUIDv7 uses
  browser cryptographic randomness. Hosts constructing deadlines can use
  `hawdb::time::Instant`; native builds re-export the standard-library types.
- Execution is serial. The executor's existing degraded/sequential path is
  used without trying to spawn native threads; segment-read waves also execute
  serially. Shared-memory WASM threads and cross-origin isolation are not needed.
- Memory/result limits remain enforced. Disk spill returns an explicit error,
  so queries that cannot complete within memory do not return partial success.
  In-memory mode does not promise every query will fit within the configured budget.
- Native disk `Database::open*` storage, IndexedDB, full-text/vector search,
  background maintenance, Tokio, and multi-tab writers are outside this target.
  The playground's optional OPFS mode persists portable `HWDUMP01` logical-dump
  snapshots across reloads for a single writer tab via Web Locks and is not a
  native power-loss durability guarantee. Use `--no-default-features --features test-zstd`
  for tests; production hosts install their own compression backend, and native
  defaults remain unchanged.
- Panic recovery, bundle-size targets, native performance parity, and production
  compatibility are not promised. This work does not authorize HawDB in stable
  Mem release artifacts.
