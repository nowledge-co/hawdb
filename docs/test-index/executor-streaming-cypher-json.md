# Streaming RFC 8259 JSON extraction in `borrowed/json.rs` (#2341/#1615/#2163)

Owner: `expression::value::borrowed::json::tests::streaming_json_select_matches_dom_semantics_without_dom_allocations` (hawdb-executor)
Lane: `//crates/executor:hawdb_executor_tests`
Replay: `cargo test --locked -p hawdb-executor --lib -- streaming_json_select`

## Covered invariants

- `json::select` validates the full RFC 8259 JSON document in a single streaming pass (`extract_streaming`) without allocating a `serde_json::Value` DOM tree or intermediate strings/maps for skipped branches.
- Preserves exact duplicate-key last-key-wins semantics (including nested prefix overwrite `{"a":{"b":1},"a":{"c":2}} -> NULL` and type changes `{"a":{"b":"ok"},"a":{"b":123}}`), escaped object keys (`\u0061`), repeated `$.` prefix trimming (`$.$.a`), empty path (`""`), trailing garbage rejection, UTF-16 surrogate pair and control-character checks, skipped exponent number range validation (`1e500`), recursion depth bound (`128`), `u64 > i64::MAX` overflow errors, `Selection::{Scalar, NullableScalar, String}`, `null_on_error` (`TRY_JSON_*`), and `#2012` memory admission reservation / `RuntimeTaskStopped` propagation.
