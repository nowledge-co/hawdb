# Shared readiness contracts

Owner: `crates/readiness/src/contracts/`, `embedded_query_report`, and the HawDB facade re-export tests.
Lane: `//crates/readiness:hawdb_readiness_tests` and `//:hawdb_unit_general_tests` with their normal feature sets.
Replay: `cargo test --locked -p hawdb-readiness --lib` and `cargo test --locked -p hawdb --lib -- facade_reexports root_facade_preserves_workload_contract_type_identity`.

The readiness suite owns the snapshot, lifecycle, maintenance, retrieval and
workload protocol fixtures. The facade checks type identity across the report
and public API paths. No special timeout, data files or isolation are needed.
