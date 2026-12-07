# GitHub Actions workflow path and schedule triggers (#2292)

Owner: `scripts/check-workflow-triggers.test.py`
Lane: `//:workflow_triggers_script_test` (in `//:hawdb_unit_tests`)
Replay: `bazel test //:workflow_triggers_script_test`; `python3 scripts/check-workflow-triggers.test.py -v`

Protects the merge-time PR trigger contracts across `.github/workflows/node-bindings.yml`,
`.github/workflows/swift-apple.yml`, and `.github/workflows/native-bindings.yml`
so changes to engine sources (`src/**`, `crates/**`), Cargo manifests and
lockfiles (`Cargo.toml`, `Cargo.lock`), Bazel build-graph files (`BUILD.bazel`,
`MODULE.bazel`, `.bazelrc`, `.bazelversion`, `*.bzl`), toolchains, and FFI/SDK
boundaries continue to run all required PR gates. Also verifies off-peak
schedule timing in `ci.yml`, source-bound `push: main` engine coverage in
`moonbit-native.yml`, mainline cache-refresh paths in `native-bindings.yml`,
and `push: main`-only trigger alignment between `native-cache-main.yml` and
`.github/actions/native-bazel/action.yml`'s `CACHE_WRITE` boundary.
