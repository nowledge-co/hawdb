# Native release facade version identity

Owner: `BazelFacadeVersionTests.test_bazel_facade_versions_match_cargo` in `scripts/native-release-mode.test.py`; `bindings/bun/tests/npm-package.test.ts` installed-package cases
Lane: `//:native_release_mode_script_test` in the existing root presubmit gate; Native Release C ABI matrix archive smoke
Replay: `python3 scripts/native-release-mode.test.py BazelFacadeVersionTests`; `HAWDB_LIBRARY=/path/to/libhawdb_ffi.dylib bun test bindings/bun/tests/npm-package.test.ts`

All three Bazel embedded facade libraries must declare the same package version
as Cargo. `CARGO_PKG_VERSION` is serialized as `created_by.hawdb_version` in
logical dumps; rules_rust's undeclared default `0.0.0` would misidentify a native
C ABI release even when its binding reports the correct release version.

The guard fails for an absent or stale facade version and a missing facade.
It reads the real manifest and Bazel declarations and has both files registered
as runfiles. No new compilation carrier, profile or timeout is added.

Native npm package smoke keeps its packed-install, version, query-result and
mismatched-version assertions. Each of its two process-spawning integration
cases has an explicit 60-second test deadline, matching the existing subprocess
cap. Bun's default 5-second unit deadline previously killed the Intel packed
consumer before its 60-second child deadline; see run 47379896446, job
145205288731 at e00e38d78. The cap remains finite and no retry or global timeout
is added. The final native release CI must verify the same installation oracle.
