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
The whole traversal shares a `5 * input_rows` work-unit limit, with unrelated
label indexes before and after the selected prefix (twice the Memory population
each). Repeated full-index restarts or scanning those unrelated prefixes/tails
cannot meet that limit. The first inclusive String page includes a valid empty
ID; subsequent pages use strict continuation. A one-unit query
must return a typed WorkUnits refusal. Nonmatching
timestamps are interleaved, exact ordered IDs are checked without duplicates or
omissions, and a later writer is excluded from every page. Existing ordered
range cases retain NULL/numeric differential, checkpoint/delta/reopen and
consumer-error controls, with ordinary and work-limited execution checked
against the same explicit-sort oracle across checkpoint/delta/reopen.
This is correctness, plan and admitted-work proof, not a wall-clock or I/O
throughput qualification. No new test lane, profile or timeout is added.
