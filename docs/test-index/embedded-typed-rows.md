# Embedded typed row mapping

Owner: `typed_rows::tests`
Lane: `//:hawdb_unit_general_tests`
Replay: `cargo test --locked -p hawdb --lib typed_rows::tests::`

The scalar and shape tests use synthetic result sets. The prepared read
checks parameter rebinding and zero rows. The bounded SQL and Cypher
parity test requires the default nowledge-integration feature. A limit
violation must fail before returning a partial typed projection.
The transaction shortcut also checks preparation failure after a valid
batch. The enclosing transaction must remain uncommittable.
