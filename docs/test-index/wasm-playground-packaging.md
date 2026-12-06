# WASM playground loader, Worker client, and static release packager (#2258)

Owner: `scripts/package-wasm-playground.test.py`; `examples/wasm-playground/worker.test.js`
Lane: `//:wasm_playground_package_script_test` (in `//:hawdb_unit_tests`); `.github/workflows/wasm-playground.yml`
Replay: `bazel test //:wasm_playground_package_script_test`; `python3 scripts/package-wasm-playground.test.py -v`; `node --test examples/wasm-playground/worker.test.js`

Protects the browser playground's MIME-checked WASM compilation fallback
(`examples/wasm-playground/wasm-loader.js`), page-local `WebAssembly.Module`
caching and explicit **New instance** reset (`worker-runtime.js`, `worker.js`,
`app.js`, `smoke.js`), dual browser `Worker` / Node `worker_threads` client
(`client.js`), and the content-addressed static release packager and preview
server (`scripts/package-wasm-playground.py`).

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
cached `WebAssembly.Module` reuse, `EventTarget` Workers, and a real Node
`worker_threads` round-trip. Full `scripts/build-wasm-playground.sh`
compilation and real headless Chrome verification remain manual checks
documented in [WASM contract](../WASM.md). No compilation carrier, profile, or
timeout override is added.
