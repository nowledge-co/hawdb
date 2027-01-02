# Seeded randomized power-loss cascade and full-disk recovery

Owner: `store::randomized_durability::tests::smoke_indices_replay_identical_kind_and_seed_in_campaign`; `store::randomized_durability::tests::randomized_power_loss_cascade_pr_smoke`; `store::randomized_durability::tests::randomized_full_disk_recovery_pr_smoke`; `store::randomized_durability::tests::randomized_durability_campaign` (`#[ignore]`)
Lane: `//crates/storage:hawdb_storage_tests` (fast PR smoke in existing GitHub Actions crate presubmit and Windows native storage shards); `//crates/storage:hawdb_storage_durability_fuzz_tests` (`tags = ["manual"]`, invoked by `make fuzz-durability` and GitHub Actions `periodic-hawdb-daily-fuzz`)
Replay: `cargo test --locked -p hawdb-storage --lib -- store::randomized_durability::tests::`; `HAWDB_DURABILITY_FUZZ_SEED=7 HAWDB_DURABILITY_FUZZ_CASES=16 cargo test --locked -p hawdb-storage --lib -- store::randomized_durability::tests::randomized_durability_campaign --exact --ignored --nocapture`

Fast deterministic PR-CI smoke cases execute inside the existing
`//crates/storage:hawdb_storage_tests` lane without adding a new PR job:
- `randomized_power_loss_cascade_pr_smoke` runs 6 fixed-seed 2-round cascading
  power-loss recovery scenarios via `PowerLossModel` +
  `PowerLossModel::resume_from_image` with randomized subsets, permutations,
  and torn WAL writes across both `SyncOnEveryWrite` and `SyncOnCheckpoint`,
  checking an independent logical-state oracle and idempotent double reopen.
- `randomized_full_disk_recovery_pr_smoke` runs 8 fixed-seed sequences mixing
  `DiskCapacityPolicy` stops/probe failures, `FreeSpaceReserve` refusals,
  mid-write `WalAppendFailure::PartialWrite` rollbacks, checkpoints, and space
  restoration, verifying typed `DiskCapacity` SQLSTATE (`53000`/`53100`/`58030`),
  non-poisoning recovery, and reopen durability.

Deep daily seeded exploration runs `randomized_durability_campaign` through
`make fuzz-durability` (`FUZZ_SEED`, `FUZZ_CASES`, `FUZZ_CASE_INDEX`,
`FUZZ_LOG_DIRECTORY`) alongside `make fuzz-wal-tail` and `make fuzz-mvcc` in
GitHub Actions' `Linux / daily` job, emitting `hawdb-durability-randomized-fuzz-v1`
JSON reports with exact single-case replay commands.
