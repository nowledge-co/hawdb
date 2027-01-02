# WASM playground loader, OPFS persistence, Worker client, and static release packager (#2258, #2281)

Owner: `scripts/package-wasm-playground.test.py`; `examples/wasm-playground/worker.test.js`; `src/logical_dump/archive.rs`
Lane: `//:wasm_playground_package_script_test` and `//:hawdb_unit_fast_tests` (in `//:hawdb_unit_tests`); `.github/workflows/wasm-playground.yml`
Replay: `bazel test //:wasm_playground_package_script_test //:hawdb_wasm_playground_bridge_tests`; `cargo test --locked -p hawdb --no-default-features --lib logical_dump::`; `python3 scripts/package-wasm-playground.test.py -v`; `node --test examples/wasm-playground/worker.test.js`

Protects the browser playground's MIME-checked WASM compilation fallback
(`examples/wasm-playground/wasm-loader.js`), page-local `WebAssembly.Module`
caching and explicit **New instance** reset (`worker-runtime.js`, `worker.js`,
`app.js`, `smoke.js`), optional OPFS dual-slot snapshot persistence with Web
Locks single-writer exclusion and independent Cleanup Worker
(`opfs-storage.js`, `opfs-session.js`, `storage-cleanup-worker.js`), portable
single-buffer `HWDUMP01` logical dump archive codec (`src/logical_dump/archive.rs`,
`examples/wasm_playground.rs`), dual browser `Worker` / Node `worker_threads`
client (`client.js`), and the content-addressed static release packager and
preview server (`scripts/package-wasm-playground.py`).

`//:wasm_playground_package_script_test` runs in the required root
`//:hawdb_unit_tests` aggregate using hermetic `rules_python` with the real
`examples/wasm-playground/` sources registered as runfiles. It verifies
deterministic `releases/<build-hash>/` packaging, tampering and path-traversal
detection, fail-closed checks for missing `pkg/` artifacts or entry script tags,
and RFC 9110 preview server behavior across `identity`/`gzip`, `GET`/`HEAD`,
conditional `304` without `Content-Length`, and `406 Not Acceptable` for
`Accept-Encoding: identity;q=0, *;q=0`.

`examples/wasm-playground/worker.test.js` runs in
`.github/workflows/wasm-playground.yml` on Node 24 for changes to the
playground, packager, or `docs/WASM.md`. It covers queued initialization,
fail-closed traps, `application/wasm` streaming vs `arrayBuffer()` fallback,
cached `WebAssembly.Module` reuse, `EventTarget` Workers, a real Node
`worker_threads` round-trip, dual-slot OPFS commits, checksummed gen-0 initial
sentinel open, fail-closed reopen on truncated/deleted manifest with existing
slots, zeroed or flipped latest manifest record, deleted `slot-a`/`slot-b`
without recreating missing files, and corrupt newer slot (with exact directory
and byte-for-byte artifact retention and explicit read-only salvage),
Chrome `NoModificationAllowedError` / Safari `InvalidStateError` lock retries,
Cleanup Worker directory isolation, Web Locks single-writer exclusion across
`close()` and `discard()`, and `commitEpoch`-gated OPFS commits in
`worker-runtime.js`. `src/logical_dump/archive.rs` covers `HWDUMP01` round-trip,
corruption/traversal/version rejection, and exact `MAX_ARCHIVE_FILES` (65,536
vs 65,537) export/verify/import boundary enforcement. Full
`scripts/build-wasm-playground.sh` compilation and
real headless Chrome verification remain manual checks documented in
[WASM contract](../WASM.md). No compilation carrier, profile, or timeout
override is added.
