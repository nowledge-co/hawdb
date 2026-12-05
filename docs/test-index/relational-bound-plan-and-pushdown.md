# Relational Bound Ordinals, Streaming Fast Paths, WHERE Pushdown, and Plan Cache Tests

Owner: `crates/relational/src/query/tests/bound_plan_and_pushdown.rs` (`hawdb-relational`)
Lane: default unit tests (`hawdb-relational --lib`)
Replay: `cargo test --locked -p hawdb-relational --lib -- query::tests::bound_plan_and_pushdown`

## Scope and failure modes

- Verifies single-table `WHERE` conjunct pushdown onto `RelationalPhysicalRelation` leaves for `INNER JOIN` (both sides) and `LEFT JOIN` (left side pushed, right null-supplying side preserved at root) (#2207).
- Verifies pre-bound `BoundStreamingProjection` + `QueryRowsBuilder` execution across `PrimaryKey`, `Index`, `OrderedIndexProjection`, `INNER JOIN`, and `LEFT JOIN` queries.
- Verifies `RelationalPlanTemplateCache` borrowed lookup + `BoundRelationalPlanSlot` caching across repeated parameterized OLTP statements and immediate invalidation when DDL (`ALTER TABLE ADD COLUMN`) bumps `RelationalState::schema_epoch()`.
