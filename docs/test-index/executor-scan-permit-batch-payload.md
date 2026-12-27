# Streaming full-node scan permits share the scan's batch payload

Owner: `batch::tests::scan_permits` (hawdb-executor)
Lane: `//crates/executor:hawdb_executor_soak_cartesian_tests` (member of `//crates/executor:hawdb_executor_tests`, split from `hawdb_executor_unit_tests` for #1466)
Replay: `cargo test --locked -p hawdb-executor --lib -- batch::tests::scan_permits`

Runtime admission grants a query its planner estimate as the whole memory
ledger, so every tracked charge must fit `estimated_execution_memory`, which
reserves one pipeline batch per operator. The mixed soak's background
cartesian (`MATCH (a:Memory), (b:Memory) WHERE a.id < 32 AND b.id < 32`, on an
out-of-core store) exceeded it: each streaming full-node scan held its
in-flight rows' source permits (node bytes plus about 1 KiB binding overhead
each) beside the output batch's own charge of those rows, and flushed only on
the batch's row bytes. The scan now flushes before its rows plus held permits
would exceed `batch_payload_bytes`.

`soak_cartesian_label_scans_fit_the_estimate_grant` runs the planner-selected
`ProjectExec(FilterExec(NodeCartesianProductExec(SeqNodeScan, SeqNodeScan)))`
over 1,024 nodes of an out-of-core read fixture (so both scans stream, as in
the soak) with the estimate as the ledger budget, and requires all 32 x 32
rows and a peak within the estimate. No lane, profile or persistent format
changes.
