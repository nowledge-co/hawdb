#!/usr/bin/env bash
# Copyright 2026 Nowledge
# SPDX-License-Identifier: Apache-2.0

set -euo pipefail

# Storage tests require anonymous temporary files on the runner.
python3 -c 'import os; os.close(os.open("/tmp", os.O_RDWR | os.O_TMPFILE | os.O_EXCL, 0o600))'
artifact_dir="${ARTIFACTS:?}"
capture_resources() {
  local phase="$1" metric
  {
    printf 'phase=%s\nlocal_test_jobs=repository-default\n' "${phase}"
    for metric in cpu.max cpu.stat cpuset.cpus.effective memory.current memory.peak memory.max memory.events; do
      printf '\n== %s ==\n' "${metric}"
      if [[ -r "/sys/fs/cgroup/${metric}" ]]; then
        cat "/sys/fs/cgroup/${metric}" || printf 'unavailable\n'
      else
        printf 'unavailable\n'
      fi
    done
  } > "${artifact_dir}/resources-${phase}.txt"
}
case "$1" in
  analytics-dense)
    test_targets=(//:hawdb_unit_analytics_rss_tests)
    ;;
  checkpoint-growing-table)
    test_targets=(//:hawdb_unit_checkpoint_headroom_growing_table_tests)
    ;;
  checkpoint-large-commit)
    test_targets=(//:hawdb_unit_checkpoint_large_commit_tests)
    ;;
  checkpoint-controls)
    test_targets=(
      //:hawdb_unit_checkpoint_headroom_controls_tests
    )
    ;;
  checkpoint-lifecycle)
    test_targets=(
      //:hawdb_unit_checkpoint_lifecycle_tests
      //:hawdb_unit_checkpoint_lifecycle_sustained_tests
      //:hawdb_unit_checkpoint_lifecycle_floor_tests
      //:hawdb_unit_checkpoint_large_commit_interrupted_tests
    )
    ;;
  root)
    test_targets=(
      //:hawdb_unit_tests
      //:hawdb_system_sql_loom_tests
      //:hawdb_linux_ci_smoke_tests
      //:hawdb_cli_tests
      //:hawdb_shadow_self_tests
      //:cargo_bazel_package_parity_test
      //:cargo_bazel_package_parity_script_test
      -//:hawdb_unit_analytics_rss_tests
      -//:hawdb_unit_checkpoint_headroom_growing_table_tests
      -//:hawdb_unit_checkpoint_headroom_controls_tests
      -//:hawdb_unit_checkpoint_lifecycle_tests
      -//:hawdb_unit_checkpoint_large_commit_tests
      -//:hawdb_unit_checkpoint_large_commit_interrupted_tests
    )
    ;;
  crates)
    test_targets=(//:hawdb_presubmit_crate_tests -//crates/search:presubmit_tests)
    ;;
  search)
    test_targets=(//crates/search:presubmit_tests)
    ;;
  *) echo "Unknown test partition $1" >&2; exit 2 ;;
esac

capture_resources before
trap 'capture_resources after || true' EXIT
export RUST_TEST_BEP="$artifact_dir/events.json"
status=0
scripts/run-bazel-test-checked.sh --require-passed --//:compression_test_support=true \
  --profile="$artifact_dir/command.profile.gz" --test_output=errors \
  --expand_test_suites -- "${test_targets[@]}" || status=$?
if [[ -d bazel-testlogs ]]; then
  (cd bazel-testlogs && find -L . -name test.log -print0 |
    tar --null -czf "$artifact_dir/test-logs.tar.gz" --dereference -T -) ||
    echo "::warning::Test log archive failed" >&2
fi
exit "$status"
