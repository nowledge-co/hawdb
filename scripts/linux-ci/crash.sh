#!/usr/bin/env bash
# Copyright 2026 Nowledge
# SPDX-License-Identifier: Apache-2.0

set -euo pipefail

artifact_dir="${ARTIFACTS:?}/storage-crash-recovery"
mkdir -p "${artifact_dir}"
source_revision="$(git -c safe.directory="${PWD}" rev-parse HEAD)"
test_output="${artifact_dir}/test-output.txt"

export RUST_TEST_BEP="$artifact_dir/events.json"
set +e
scripts/run-bazel-test-checked.sh --require-passed --//:compression_test_support=true \
  --profile="${artifact_dir}/command.profile.gz" \
  --test_output=all \
  --test_arg=--exact \
  --test_arg=api::tests::storage_recovery::subprocess_crash_matrix_recovers_whole_batches_and_artifact_generations \
  --test_arg=--nocapture \
  --test_env=GITHUB_SHA="${source_revision}" \
  --test_env=HAWDB_TEST_RUST_TOOLCHAIN=1.99.1 \
  //:hawdb_storage_crash_recovery_tests \
  2>&1 | tee "${test_output}"
pipeline_status=("${PIPESTATUS[@]}")
set -e

test_status="${pipeline_status[0]}"
if [[ "${pipeline_status[1]}" -ne 0 ]]; then
  test_status=1
fi

evidence_valid=false
evidence_json="$(
  sed -n 's/^.*storage_crash_recovery_evidence_json //p' "${test_output}" |
    tail -n 1
)"
if [[ -n "${evidence_json}" ]]; then
  printf '%s\n' "${evidence_json}" > "${artifact_dir}/report.json"
  if jq -e --arg revision "${source_revision}" '
    .protocol == "hawdb-storage-crash-recovery-evidence-v1" and
    .protocol_version == 1 and
    .ready == true and
    .blocker_codes == [] and
    .case_count == 10 and
    .required_repetitions == 2 and
    (.cases | length) == 10 and
    (all(.cases[];
      .ready == true and
      .process_terminated == true and
      .whole_batch_recovered == true and
      .relationship_endpoints_valid == true and
      .projection_watermark_valid == true and
      .artifact_generation_valid == true
    )) and
    .evidence_binding.identity == .expected_identity and
    .expected_identity.source_revision == $revision and
    .expected_identity.rust_toolchain == "1.99.1" and
    .expected_identity.target_os == "linux" and
    .expected_identity.target_arch == "x86_64" and
    ((.expected_identity.enabled_features | sort) ==
      ([
        "acl",
        "background-maintenance",
        "full-text-search",
        "graph-analytics",
        "vector-search"
      ] | sort))
  ' "${artifact_dir}/report.json" > /dev/null; then
    evidence_valid=true
  fi
fi

result_status="${test_status}"
if [[ "${evidence_valid}" != true ]]; then
  result_status=1
fi
jq -n \
  --arg protocol "hawdb-storage-crash-recovery-actions-manifest-v1" \
  --arg revision "${source_revision}" \
  --arg job_name "${GITHUB_JOB}" \
  --arg build_id "${GITHUB_RUN_ID}" \
  --argjson test_status "${test_status}" \
  --argjson evidence_valid "${evidence_valid}" \
  --argjson result_status "${result_status}" \
  '{
    protocol: $protocol,
    revision: $revision,
    job_name: $job_name,
    build_id: $build_id,
    runner_os: "Linux",
    test_status: $test_status,
    evidence_valid: $evidence_valid,
    result_status: $result_status
  }' > "${artifact_dir}/manifest.json"
exit "${result_status}"
