# Live overlay occupancy and limits report

Owner: api::tests::live_overlay_report; embedded_store::tests::live_overlay_report_tests
Lane: `//:hawdb_unit_general_tests` (existing required native general lane)
Replay: `cargo test --locked -p hawdb --lib live_overlay_report`

`Database::live_overlay_report` (and `EmbeddedStoreHandle::live_overlay_report`)
reports the occupancy and limits of the in-memory write overlays: relational
row and index overlays, the out-of-core graph delta and the WAL. The tests pin
that an in-memory database reports no limits; that on an out-of-core durable
store relational row occupancy grows with inserts, is bounded by limits equal
to the public `DEFAULT_MAX_RELATIONAL_*` constants on a default configuration
(the index limits only while a relational index live view serves) and drains
on checkpoint; that the graph delta grows with node writes under a reported
limit and shrinks after a checkpoint; and that a resident store reports no
graph-delta limit. No new lane, profile or timeout.

The default `RelationalIndexMode::Materialized` keeps relational indexes
resident and reports no index overlay (asserted explicitly); with
`DemandPaged` the index overlay serves after a checkpoint publishes a
generation, its limits equal the public defaults, inserts occupy it and a
checkpoint drains it. `live_overlay_report_tests` pins that the handle call
returns the retryable `BranchBusy { resource: "live overlay report" }` at once
while a writer holds the store (a blocking read hangs that test).
