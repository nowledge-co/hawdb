# Scalar ordered read pages

Owner: `api::tests::ordered_range`; `graph::tests::row_goals`
Lane: Existing root general native unit partition and optimizer-graph unit tests.
Replay: `cargo test --locked -p hawdb --lib ordered_range`; `cargo test --locked -p hawdb-optimizer-graph --lib row_goals`

Keeps a scalar order-serving candidate through the parent Sort/TopN cost
comparison in memo and direct lowering. Exact projected property aliases retain
the ordering guarantee; missing ordered capabilities and duplicate aliases do
not acquire it. Unrelated residuals keep full candidate work for selection.

The native page regression reads 4,097 input rows through a pinned view with
128-row pages and an independent 1,000-row statement ceiling. Reverse insertion
order prevents a label-scan fallback from accidentally satisfying the oracle.
The whole traversal shares a `12 * input_rows` work-unit limit; restarting the
index from its beginning on each page cannot meet that limit. A one-unit query
must return a typed WorkUnits refusal. Nonmatching
timestamps are interleaved, exact ordered IDs are checked without duplicates or
omissions, and a later writer is excluded from every page. Existing ordered
range cases retain NULL/numeric differential, checkpoint/delta/reopen and
consumer-error controls, with ordinary and work-limited execution checked
against the same explicit-sort oracle across checkpoint/delta/reopen.
This is correctness, plan and admitted-work proof, not a wall-clock or I/O
throughput qualification. No new test lane, profile or timeout is added.
