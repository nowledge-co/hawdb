# Indexed host page contract probe

This manual native probe investigates the engine prerequisite for
[Mem daily stats](https://github.com/nowledge-co/mem/pull/11924) and
[HawDB host scan issue](https://github.com/nowledge-co/hawdb/issues/2119).
It is not a throughput benchmark or a completed Mem handler optimization.

The fixture has 100,026 Memory rows, unique String IDs, identical creation
timestamps and 33,342 crystals. The database retains its 100,025-row statement
ceiling and a 64 MiB result ceiling. The unpaged timestamp query must return
a typed Rows refusal. A pinned read then traverses exact ID cursor pages of
at most 1,024 rows, retaining the timestamp predicate in the native query.
All rows and crystal counts must be accounted for before reporting success.

Before the scalar alternative/projection repair, EXPLAIN selected
`TopNExec -> ProjectExec -> FilterExec -> SeqNodeScan` despite the ID range
index. The page probe refused that plan. After repair, the physical plan is
`LimitExec -> NodeProjectionScanExec(PropertyRange(id))`, with no Sort/TopN.
The arbitrary timestamp residual receives full candidate work for selection
(`ordered_cost=600160`, `unordered_cost=1480559` on this fixture); its presence
does not authorize a 1,024-input-work assumption.

Observed on macOS/Apple Silicon with the repository's checked dev profile:
98 nonempty pages, 100,026 exact rows, 33,342 crystals, and 400,009 charged
work units under one 1,000,000-unit context. Concurrent compilation was active;
observed elapsed times are deliberately not treated as speedup or throughput
qualification. The committed smaller native regression additionally exercises
reverse insertion, sparse residual matches, a later writer, statement refusal,
an inclusive initial empty ID, unrelated index prefixes/tails, and a
traversal-wide work limit that rejects repeated full-index restarts.

Replay from this checkout, using a temporary example name that does not already
exist, then remove only that temporary file:

```sh
cp docs/benchmarks/indexed_pages_2026_12_01/probe.rs examples/indexed_pages_probe.rs
cargo run --locked --example indexed_pages_probe
rm examples/indexed_pages_probe.rs
```

The source and result belong to this change's reviewed tree; the PR records its
final commit. No fixture, fuzz campaign, benchmark or new lane is added to CI.
