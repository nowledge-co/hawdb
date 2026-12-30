# Optimizer-relational join memo DP caching (#2341, #1615)

Owner: `crates/optimizer-relational/src/relational_join_hypergraph/memo/connected_tests.rs::plan_cache_isolates_root_required_and_default_slots_and_preserves_ties`
Lane: `//crates/optimizer-relational:hawdb_optimizer_relational_tests`
Replay: `cargo test --locked -p hawdb-optimizer-relational --lib -- relational_join_hypergraph::memo::connected_tests::plan_cache_isolates_root_required_and_default_slots_and_preserves_ties`

Protects flat choice-based DP caching (`PlanCache` / `CachedPlan` / `PlanChoice`)
and shared `JoinMemo` key storage in
`crates/optimizer-relational/src/relational_join_hypergraph/memo.rs`:

- Verifies `PlanCache` separates `is_root_req = true` from default
  `RequiredProperties` (`slot(1)` vs `slot(0)`), preserves exact required
  ordering on base selection, and keeps equal-cost tie-breaking deterministic
  via `write_choice_stable_key`.
- Existing `connected_tests::all_five_relation_graphs_match_exhaustive_subset_pairs`,
  `selected_plans_match_exhaustive_connected_permutations`, and
  `sixty_four_relation_chain_is_not_limited_by_a_subset_bitmask` protect full
  exhaustive parity across inner, rewrite, and CSG-CMP domains.
