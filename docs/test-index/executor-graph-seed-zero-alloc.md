# Zero-allocation `GraphSeedScan` scanning and candidate output (#2341, #1615, #2163)

Owner: `batch::graph_seed::tests::graph_seed_prepared_predicate_and_direct_scoring_preserve_order_and_ledger` (hawdb-executor)
Lane: `//crates/executor:hawdb_executor_tests`
Replay: `cargo test --locked -p hawdb-executor --lib -- batch::graph_seed::tests::`

Protects the per-row allocation reductions in `crates/executor/src/batch/graph_seed.rs`:
- Pre-interns `var_key: Arc<str>` once per `GraphSeedScan` and reuses it across
  predicate evaluation and candidate output via `GraphSlots::insert_inline_shared`
  (replacing `BTreeMap::from([(self.variable.to_string(), node)]).into()`).
- Compiles `PreparedPredicate::with_memory_account` once under `source_account`
  before scanning and explicitly drops it before sorting/emitting.
- Skips `Binding` / `GraphSlots` construction completely when
  `node_visibility_predicate` is `None`, scoring `node` directly.

Verifies:
- Exact candidate IDs, non-increasing score order, `top_k` truncation, and zero
  residual ledger bytes across 10-element `Predicate::PropertyIn` (compiling a
  `PreparedPredicate` hash set), scalar `PropertyEq`, and predicate-free
  direct scoring.
No lane, profile, or persistent format changes.
