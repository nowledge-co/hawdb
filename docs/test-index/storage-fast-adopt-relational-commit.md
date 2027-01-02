# Fast-adopt pre-staged relational state at commit (#2163)

Owner: `relational::bound_write::tests::capture_primary_key_changes_from_keys_matches_replay_and_enforces_limits` (hawdb-storage); `api::tests::transaction_control::fast_adopt_relational_commit_preserves_recovery_rollback_errors_and_mixed_fallback` (hawdb)
Lane: `//crates/storage:hawdb_storage_tests`; `//:hawdb_unit_general_tests`
Replay: `cargo test --locked -p hawdb-storage --lib -- relational::bound_write` and `cargo test --locked -p hawdb --lib -- api::tests::transaction_control::fast_adopt_relational_commit_preserves_recovery_rollback_errors_and_mixed_fallback`

Protects zero-replay adoption of statement-level pre-staged `RelationalState`
during relational-only commits (`PreStagedRelationalCommit`,
`InPlaceChangedKey`, and `capture_primary_key_changes_from_keys`).

Verifies:
- Bit-exact parity against full replay staging across final `RelationalState`,
  `RelationalPrimaryKeyChangeCapture` (including repeated keys and reverting
  updates), `mutation_outcomes`, and encoded WAL bytes.
- `RequiresRebuild` overflow semantics under tight `max_entries`, multi-row
  `InPlaceChangedKey::Multiple` fallback signaling, and atomic single-statement
  errors leaving no dirty key or state mutation.
- End-to-end durability and replay after reopen, explicit `ROLLBACK` zero
  residue, secondary index consistency, mid-transaction caught duplicate-PK
  error followed by commit, and mixed graph + relational fallback.
No lane, profile, or persistent format changes.
