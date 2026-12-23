# Temporal bounded traversal, list quantifiers, and projected-graph predicates (#2564)

Owner: `api::tests::temporal_traversal`; `api::tests::projected_graph_artifacts::projected_graph_temporal_open_end_predicates_persist_across_reopen`; `graph::path_quantifier::tests`; `graph::match_reads::tests::bounded_hop_predicate_prunes_dead_relationship_list_and_projects_edge_props`; `logical::pipeline::tests::inline_relationship_where_bounds_scoping_and_rejections`; `logical::pipeline::tests::list_quantifiers_and_opt_in_bounded_paths`; `tests::parses_inline_relationship_where_predicates`; `tests::parses_list_quantifier_expressions`
Lane: `//:hawdb_unit_general_tests`; `//crates/cypher:hawdb_cypher_tests`; `//crates/plan-cypher:hawdb_plan_cypher_tests`; `//crates/optimizer-graph:hawdb_optimizer_graph_tests`; `//crates/storage:hawdb_storage_tests` (existing checked owners)
Replay: `cargo test --locked -p hawdb --lib temporal_traversal`; `cargo test --locked -p hawdb --features acl --lib temporal_traversal`; `cargo test --locked -p hawdb --lib projected_graph_temporal_open_end_predicates_persist_across_reopen`; `cargo test --locked -p hawdb-cypher --lib parses_`; `cargo test --locked -p hawdb-plan-cypher --lib`; `cargo test --locked -p hawdb-optimizer-graph --lib path_quantifier`; `cargo test --locked -p hawdb-storage --lib projection`

Protects bounded temporal traversal and projected-graph temporal filtering
([#2564](https://github.com/nowledge-co/hawdb/issues/2564)): inline per-hop
`WHERE` predicates with `O(depth)` trail traversal, canonical `startNode(r)` /
`endNode(r)` evaluation with ACL visibility enforcement under `--features acl`,
dead relationship-list pruning and edge-property projection in `match_reads`,
opt-in bounded path materialization (`length(p)`, `nodes(p)`,
`relationships(p)`, `properties(nodes(p), 'id')`, zero-hop trails), openCypher
list quantifiers (`all`/`any`/`none`/`single`) with three-valued `NULL` logic
and short-circuiting, `PushPathQuantifierIntoExpand` pushdown and dead-path
demotion (including `direct_fallback` opt-out), a standalone DFS trail
differential oracle across directions/bounds/cutoffs/cycles/multi-edges/open-end
`NULL`s, and V3 projected-graph temporal predicate artifact persistence while
preserving V1/V2 reads. No lane, feature matrix, profile, or timeout changes.
