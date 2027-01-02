# Borrowed pre-filter for ordered projected relationships (#2341/#1615)

Owner: `store::graph_read::visit_projected_properties_tests::visit_ordered_projected_relationships_filtered_holds_permit_and_skips_rejected` (hawdb-storage)
Lane: `//crates/storage:hawdb_storage_unit_tests`
Replay: `cargo test --locked -p hawdb-storage --lib -- store::graph_read::visit_projected_properties_tests::visit_ordered_projected_relationships_filtered_holds_permit_and_skips_rejected`

Protects `GraphStore::visit_ordered_projected_relationships_filtered_with_permit`
and `visit_one_hop_relationship_records_filtered` in `graph_match.rs`.

Verifies:
- `permit` remains live across both the borrowed `filter` callback and
  `consumer` callback, and drops cleanly after each edge.
- Rejected relationships skip `project_relationship_record_ref` and never
  reach `consumer`, while accepted relationships carry only
  `required_properties`.
- Pre-cancelled `RuntimeTaskContext` stops cleanly via `charge_work(1)` and
  releases any permit.
No lane, profile, or persistent format changes.
