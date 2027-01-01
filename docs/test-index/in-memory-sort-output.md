# In-memory sort and TopN output ownership

Owner: `blocking::sort::tests` and `pipeline::tests` in `hawdb-executor`
Lane: existing `//crates/executor:hawdb_executor_unit_tests`; no new lane or profile
Replay: `cargo test --locked -p hawdb-executor --lib blocking::sort::tests -- --test-threads=1`

Compare full sort and Top-N with the stable typed ordering contract for
integer extremes, mixed types, NaNs, NULLs, Unicode, multiple columns and
ties. Resident integer keys keep the historical admission charge. Verify
spills, cancellation and borrowed cutoff comparisons in the same suite.

Also replay `cargo test --locked -p hawdb-executor --lib pipeline::tests -- --test-threads=1`.

The single-batch elastic sort/TopN case holds a competing peer demand during
row transfer. It requires exact stable order, offset and limit, a positive
spill staging peak and full cleanup. The paired producer-handoff case uses the
[native portable facade](elastic-query-memory.md).

Resident sort/TopN output computes each binding's payload size once, then reuses
it for source-charge release and pipeline admission. The sized transfer accepts
an owned, unchanged binding; checked builds independently verify the supplied
size. No row-size cache or larger resident row layout is introduced.

The nested-row regression includes lists, maps, strings, binary data and NULL.
It compares exact output and tie order, tests TopN offset/limit, independently
checks emitted batch payload limits, and exercises completion, consumer stop,
consumer error and cancellation. Every path releases the ledger and spill
resources, and the resident fixture asserts no spill-staging allocation.
Existing scalar, NULL-ordering, pressure, spill, early-exit and parent-limit
coverage remains registered without weakened assertions or changed fixtures.

The 24-row fixture belongs in the ordinary unit lane. `top_n_precompare_preserves_null_nan_direction_and_tie_order_without_layout_growth` and `top_n_precompare_preserves_oversized_item_error_for_wide_losing_key` additionally verify that full-heap `TopNOperator::push` borrowed pre-comparison preserves ASC/DESC, NULL, NaN, stable ordinal tie-breaking, and exact `blocking_operator_bytes` oversized-item admission errors (accounting for borrowed sort-key payload bytes without cloning) without enlarging `TopNBinding` or leaking ledger bytes. Performance comparisons
use the manual [elastic-memory probe](../benchmarks/elastic-query-memory/README.md),
not timing assertions in CI. Retained output, ledger bytes, allocator heap and
RSS remain distinct contracts.
