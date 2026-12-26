# Batched SQL search and graph join

Owner: `api::tests::search_indexes` and the Shiro relational oracle.
Lane: `//:hawdb_unit_general_tests` and local-only `//tools/shiro:shiro_tests`.
Replay: `cargo test --locked -p hawdb --lib search_graph_join` and `cargo test --locked --manifest-path tools/shiro/Cargo.toml --lib search_graph_join`.

Check actual BM25 scores, fanout, missing nodes, pinned reads across writes,
empty schema, reserved parameters and shared row and byte refusals. Compare
12 generated joins with a host bag including repeated graph keys.
