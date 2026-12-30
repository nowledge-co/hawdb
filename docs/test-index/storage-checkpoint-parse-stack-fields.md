# Zero-alloc checkpoint line splitting in metadata scan and parser (#2161)

Owner: `checkpoint::shared_change_tests::metadata_scan_and_parse_avoid_per_line_field_vec_allocations` (hawdb-storage)
Lane: `//crates/storage:hawdb_storage_tests`
Replay: `cargo test --locked -p hawdb-storage --lib -- checkpoint::shared_change_tests::metadata_scan_and_parse_avoid_per_line_field_vec_allocations`

Protects `checkpoint::relational_checkpoint_metadata` and
`checkpoint::parse_checkpoint`, which avoid per-line `Vec<&str>` allocations
using `split_once('\t')` and a fixed stack-allocated `[&str; 8]` array.

Verifies:
- `relational_checkpoint_metadata` performs zero heap allocations while
  preserving 2-field matching, ignoring lines with extra tabs, and rejecting
  duplicate metadata keys.
- `parse_checkpoint` eliminates all per-line `Vec<&str>` allocations (exact
  `128` allocations for 128 1-upsert `search_projection_change` lines with
  pre-reserved outer Vec).
- Overlong lines (`> 8` tab-separated fields) fail closed without allocating.
No lane, profile, or persistent format changes.
