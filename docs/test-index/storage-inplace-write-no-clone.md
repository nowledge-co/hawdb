# In-place relational write clone elimination (#2163)

Owner: `relational::resident_rows::tests::replace_existing_preserves_key_and_accounts_bytes_across_live_and_paged_layouts` (hawdb-storage); `relational::bound_write::tests::capture_primary_key_changes_from_keys_matches_replay_and_enforces_limits` (hawdb-storage)
Lane: `//crates/storage:hawdb_storage_tests`
Replay: `cargo test --locked -p hawdb-storage --lib -- relational::resident_rows::tests::replace_existing_preserves_key_and_accounts_bytes_across_live_and_paged_layouts` and `cargo test --locked -p hawdb-storage --lib -- relational::bound_write`

Protects `RelationalRowPages::replace_existing` (reusing the existing
`Arc<RelationalKey>` without cloning `entry.new_key` on in-place `UPDATE`s) and
move-based secondary index insertion (borrowed `Cow::Borrowed` index name,
pre-validated index presence, and infallible `insert_posting` without
`index_key.clone()`) in
`RelationalState::try_stage_pending_write_in_place_with_changed_key`.

Verifies:
- `replace_existing` returns `None` for missing keys, preserves bit-identical
  no-op fast paths, replaces rows in both `live_pages` and materialized
  `pages`, keeps existing `Arc<RelationalKey>` pointers intact, and keeps
  `entry_bytes` / `last_page_bytes` accounting exact.
- End-to-end in-place `INSERT` (indexed and unindexed), `UPDATE` (indexed and
  unindexed, `track_key=true/false`), duplicate-PK/unique rejections, and
  multi-row `InPlaceChangedKey::Multiple` parity.
No lane, profile, or persistent format changes.
