# Native release facade version identity

Owner: `BazelFacadeVersionTests.test_bazel_facade_versions_match_cargo` in `scripts/native-release-mode.test.py`
Lane: `//:native_release_mode_script_test` in the existing root presubmit gate
Replay: `python3 scripts/native-release-mode.test.py BazelFacadeVersionTests`

All three Bazel embedded facade libraries must declare the same package version
as Cargo. `CARGO_PKG_VERSION` is serialized as `created_by.hawdb_version` in
logical dumps; rules_rust's undeclared default `0.0.0` would misidentify a native
C ABI release even when its binding reports the correct release version.

The guard fails for an absent or stale facade version and a missing facade.
It reads the real manifest and Bazel declarations and has both files registered
as runfiles. No new compilation carrier, profile or timeout is added.
