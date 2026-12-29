# Cypher Parser `projection_expression` Regression Tests

Owner: `crates/cypher/src/parser/frontend/projection.rs` (`parser::frontend::tests`)
Lane: `//crates/cypher:hawdb_cypher_tests`
Replay: `cargo test --locked -p hawdb-cypher --lib -- projection_expression_preserves_connective_precedence_chains_and_spans`

- `parser::frontend::tests::projection_expression_preserves_connective_precedence_chains_and_spans`
  Covers the connective-free fast path in `Transformer::projection_expression` (zero child `to_vec()` and zero `or_terms` `Vec<ReturnExpression>`), left-associative chained comparisons (`1 < n.a < 10`), mixed `OR`/`AND` precedence and left-associative `OR` folding with exact byte spans, and aggregate `IS NULL` (`ReturnExpressionKind::IsNull`) span preservation.
