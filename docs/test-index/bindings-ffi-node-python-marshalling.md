# Bindings Marshalling Hot-Path Family (FFI, Node-API, Python)

Owner: bindings/ffi/src/lib.rs, bindings/node/tests/database.test.mjs, bindings/python/tests/test_params.py
Lane: binding test lanes (`bindings/ffi`, `bindings/node`, `bindings/python`)
Replay: cargo test --locked --manifest-path bindings/ffi/Cargo.toml --lib && (cd bindings/node && npm test) && pytest bindings/python/tests/test_params.py bindings/python/tests/test_executemany.py

Purpose: Verify that C ABI streaming JSON result serialization (`output_to_json_bytes`), owned JSON parameter conversion (`json_into_value`), and `HashMap`-backed retained handle registration match prior wire and lifecycle contracts; that Node-API direct value/result marshalling (`NativeDatabase::query_direct`) and zero-copy `Buffer::js_string` preserve lossless `BigInt`, `Uint8Array`, tagged objects, dense-array/cycle/getter-reentrancy checks, and `QueryCounters`; and that Python built-in fast-path parameter conversion, `PyOnceLock`-cached `Decimal`, interned `QueryResult` column keys, dedicated `fetchone`/`tuples` paths, and chunked `executemany` preserve exact type, NumPy scalar, and rollback semantics.

Scope:
- `bindings/ffi`: `streaming_json_tests::streamed_output_json_matches_dom_serialization_for_all_value_types` plus all 76 existing C ABI unit tests (including retained handle registry tests).
- `bindings/node`: `tests/database.test.mjs` (including direct N-API tagged/nested/BigInt/Uint8Array/cycle/getter-reentrancy coverage).
- `bindings/python`: `tests/test_params.py`, `tests/test_executemany.py`, `tests/test_dbapi.py`, `tests/test_transactions.py`, `tests/test_smoke.py`, `tests/test_temporal.py`, `tests/test_counters.py`, `tests/test_error_codes.py`, `tests/test_read_controls.py` (including multi-chunk >256-row `executemany_sql` and interned `fetchone` key tests).

Benchmarks (manual release ABBA):
- `cargo bench --locked --manifest-path bindings/ffi/Cargo.toml --bench ffi_json_hotpaths`
