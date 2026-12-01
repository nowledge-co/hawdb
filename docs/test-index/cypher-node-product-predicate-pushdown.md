# Node product WHERE conjuncts filter each input before the product (#2125)

Owner: `logical::pipeline::tests::node_product_` (hawdb-plan-cypher); `graph::lowering::join::tests::graph_product_filters_each_input_before_the_product` (hawdb-optimizer-graph); `api::tests::cartesian_predicate_pushdown` (hawdb)
Lane: `//crates/plan-cypher:hawdb_plan_cypher_tests`; `//crates/optimizer-graph:hawdb_optimizer_graph_tests`; `//:hawdb_unit_general_tests` (existing lanes)
Replay: `cargo test --locked -p hawdb-plan-cypher --lib node_product_`; `cargo test --locked -p hawdb-optimizer-graph --lib graph_product_filters`; `cargo test --locked -p hawdb --lib cartesian_predicate_pushdown`

`MATCH (a:L), (b:L) WHERE a.id < 32 AND b.id < 32` used to plan
`Filter(Cartesian(Scan a, Scan b))`, forming every N x N pair before the
filter; the nightly soak's background cartesian round (16,384 nodes) hit its
300 s task deadline. Normalization now moves each top-level conjunct that
reads exactly one node introduced by the product onto that node's scan, and
keeps cross-node, constant and earlier-clause conjuncts above the product in
their original order, where hash-join lowering still finds `a.key = b.key`.
Pushdown applies only when every conjunct cannot fail (stored property and id
comparisons with constants, equality between stored properties, relationship
existence, under AND/OR/NOT), so no evaluation error is introduced on an
input whose partner is empty, or masked by dropping a row early; otherwise the
whole predicate stays above the product.

The plan tests cover the soak query, a cross-side key, nested AND with
inline property maps, NOT, IS NULL and parameters, an OR across sides, three
inputs, an earlier MATCH's variable, and fallible conjuncts. The API test
over 2,000 nodes requires the product to emit exactly 32 x 32 rows (it
emitted 4,000,000 before) with identical results, and compares eight
predicate shapes plus a three-input product with a brute-force oracle. No
lane, profile or timeout changes.
