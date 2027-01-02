# First data access owns the main branch (#1949)

Owner: `api::tests::read_only_zero_writes::first_data_access_owns_main_across_processes`
Lane: `//:hawdb_unit_general_tests`
Replay: `cargo test --locked -p hawdb --features test-support --lib read_only_zero_writes`

The parent opens a published project for writing. Four child processes
exercise read-only and writable competitors before and after explicit
admission with `commit_epoch()`. Pipes order the queries without sleeps.
The test checks busy errors, successful retry and the recursive file,
size and mtime snapshot for a read-only winner. It uses the existing
unit binary and a temporary project with no new features or timeouts.
