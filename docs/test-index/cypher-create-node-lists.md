# Atomic comma-separated CREATE node patterns (#2120)

Owner: `api::tests::mutation_returns::node_lists`; `parser::pipeline_tests::tests::create_node_lists_parse_without_return`; `logical::pipeline::tests::create_node_lists_bind_every_node_and_return_variable`; `mutation::tests::create_node_lists_execute_through_the_storage_neutral_batch_contract`
Lane: `//:hawdb_unit_general_tests`; `//crates/cypher:hawdb_cypher_tests`; `//crates/plan-cypher:hawdb_plan_cypher_tests`; `//crates/executor:hawdb_executor_unit_tests` (existing checked owners)
Replay: `cargo test --locked -p hawdb --lib --all-features create_node_lists`; `cargo test --locked -p hawdb-cypher -p hawdb-plan-cypher -p hawdb-executor --lib create_node_lists`

Protects standalone comma-separated node CREATE with/without RETURN
([#2120](https://github.com/nowledge-co/hawdb/issues/2120)): mixed labels,
parameters, anonymous/named bindings, defaults, NULL, whole nodes, one binding
row for count/projection/SKIP/LIMIT, later-pattern and constraint failures,
output/operation/affected-row limits, transaction savepoint restoration and
rollback, one commit epoch per batch, WAL replay and checkpoint reopen. It runs
in the same root general lane on Database, explicit transactions, concurrent
autocommit and optimistic/pessimistic concurrent transactions. The existing
cypher and plan-cypher crate owners also cover list parsing, property-map/string
commas, whitespace, malformed lists, variable-to-id binding and unsupported shapes.
No lane, feature matrix, profile or timeout changes.

Review regressions also cover bare CREATE with zero-row or one-byte output
budgets across autocommit and explicit/concurrent transactions, with no
published nodes after refusal. The executor staged-mutation owner checks that
a large property copy refused by the memory ledger leaves no vector allocation
or retained charge. Replay: `cargo test --locked -p hawdb-executor --lib
create_node_copy_refusal`.

Bare-output payload boundaries use the public schema-once accounting: two
node-id rows occupy 23 bytes and three occupy 31 bytes. Across Database,
explicit transactions, concurrent autocommit and optimistic/pessimistic
transactions, exact-fit requests succeed with matching `QueryRows::payload_bytes()`;
one-byte-under requests fail before publication and leave the node count
unchanged. Committing transactions preserves the accepted batches only.
Replay: `cargo test --locked -p hawdb --lib --all-features
create_node_lists_bare_output_payload_boundaries`.
