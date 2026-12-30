# Optimizer-graph `match_reads` and `match_predicates` allocation cuts (#2341, #1615)

Owner: `crates/optimizer-graph/src/graph/lowering/match_predicates/tests.rs::large_import_list_spills_and_preserves_single_conjunct_placement`
Lane: `//crates/optimizer-graph:hawdb_optimizer_graph_tests`
Replay: `RUST_MIN_STACK=8388608 cargo test --locked -p hawdb-optimizer-graph --lib -- graph::lowering::match_predicates::tests::large_import_list_spills_and_preserves_single_conjunct_placement`

Protects single-pass conjunct dependency collection and `bound_after_steps`
import-set spilling in `crates/optimizer-graph/src/graph/lowering/match_predicates.rs`
alongside borrowed/in-place `Demand` handling in
`crates/optimizer-graph/src/graph/match_reads.rs`:

- Verifies programs with more than 8 imports spill cleanly into an exact
  imported-variable `BTreeSet` while single non-`And` predicates still place
  imported variables before step 0 and push relationship-only predicates onto
  their one-hop `Expand` edge.
- Existing `graph::match_reads::tests::*` and
  `graph::lowering::match_predicates::tests::*` cover projection narrowing,
  path demotion, `Demand` conflict promotion, and edge-predicate placement.
