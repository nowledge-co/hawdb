# Stack-allocated tab field splitting in source_scan (#2161)

Owner: `source_scan::tests::decode_payload_and_descriptor_avoid_per_line_field_vec_allocations` (hawdb-storage)
Lane: `//crates/storage:hawdb_storage_tests`
Replay: `cargo test --locked -p hawdb-storage --lib -- source_scan::tests::decode_payload_and_descriptor_avoid_per_line_field_vec_allocations`

Protects `source_scan::decode_payload` and `source_scan::decode_descriptor`,
which replace per-line `line.split('\t').collect::<Vec<_>>()` calls with a
stack-allocated `split_tab_fields<N>` helper (`N = 4` for payload lines with
max 3 fields; `N = 12` for descriptor lines with max 10 fields).

Verifies:
- `decode_payload` parses 128 empty-property rows in `< 40` heap allocations
  (eliminating all 128 per-line `Vec<&str>` allocations).
- `split_tab_fields<4>` returns `5` on a 5-field line without allocating.
- Overlong descriptor lines (`13` fields) still fail closed with
  `"invalid source scan descriptor line"`.
No lane, profile, or persistent format changes.
