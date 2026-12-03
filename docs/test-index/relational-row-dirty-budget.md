# Relational row dirty-budget qualification (#1593)

Owner: `api::tests::relational_row_dirty_budget`
Lane: `//:hawdb_unit_general_tests` (existing native checked owner)
Replay: `cargo test --locked -p hawdb --lib relational_row_dirty_budget -- --test-threads=1`; `bazel test //:hawdb_unit_general_tests --test_arg=relational_row_dirty_budget`

The six existing cases retain encoded-page budget qualification, empty-table
DDL deferral, persistent-index checkpoints, spread updates, refusal without
poisoning, and resident/OutOfCore reopen recovery. The 3,000-row/180-byte fixture,
64 KiB refusal limit, 2 MiB positive control, feature selection, owner settings,
assertions and execution deadlines are unchanged.

The budget override directory is created and canonicalized before registration,
matching the identity used when the database opens the project. Otherwise macOS
/var-to-/private/var aliases can prevent the override from applying at all:
the purported budget-refusal fixture then succeeds under default limits and its
pending-checkpoint assertions fail. Keeping the canonical path in the RAII guard
also removes the same override on drop. This corrects the existing fixture's
resource injection; it does not weaken production admission or disable the
background owner. No new test lane, profile, timeout or scheduled work.
