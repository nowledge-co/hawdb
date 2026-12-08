# Storage-neutral contracts extraction and explain isolation (#2262)

Owner: `crates/storage-contracts/src/object.rs`; `crates/explain/tests/storage_neutral_api_compat.rs`; `tests/explain_public_api_compat.rs`; `scripts/check-storage-neutral-deps.py`; `scripts/check-storage-neutral-deps.test.py`
Lane: `//crates/storage-contracts:hawdb_storage_contracts_tests`, `//crates/explain:hawdb_explain_tests`, `//crates/explain:hawdb_explain_api_compat_tests`, `//crates/plan-cypher:hawdb_plan_cypher_tests` in `//:hawdb_presubmit_crate_tests`, and `//:hawdb_explain_public_api_compat_tests`, `//:storage_neutral_deps_test`, `//:storage_neutral_deps_script_test` in root Bazel tests
Replay: `cargo test --locked -p hawdb-storage-contracts -p hawdb-explain -p hawdb-plan-cypher`; `cargo test --locked --test explain_public_api_compat`; `python3 scripts/check-storage-neutral-deps.py && python3 scripts/check-storage-neutral-deps.test.py`

Covers the zero-I/O `hawdb-storage-contracts` boundary extracted from
`hawdb-storage`, the storage-neutral execution report value types moved to
`hawdb-plan-cypher::execution_reports`, downstream compile-compatibility across
`hawdb`, `hawdb-explain`, `hawdb-storage`, and `hawdb-executor`, and automated
Cargo + Bazel transitive dependency-graph assertions ensuring `hawdb-explain`,
`hawdb-storage-contracts`, and `hawdb-plan-cypher` do not transitively pull in
`hawdb-storage` or `hawdb-executor`.
