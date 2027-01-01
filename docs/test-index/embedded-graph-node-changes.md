# Embedded graph node changes

Owner: `embedded_store::tests::graph_node_changes_tests`
Lane: `//:hawdb_unit_general_tests`
Replay: `cargo test --locked -p hawdb --all-features --lib graph_node_changes_tests::`

`graph_node_changes` must answer completely or refuse. The family covers
writes, deletes, rollback, relationship-only commits, range bounds, caller
limits, writes made while reading, reopen with and without a checkpoint,
trimmed history, the bootstrap initial import (refused) and the logical dump
import (complete). A failure means a host could skip a changed node.
