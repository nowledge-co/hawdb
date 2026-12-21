#!/usr/bin/env bash
# Copyright 2026 Nowledge
# SPDX-License-Identifier: Apache-2.0

set -euo pipefail

export TLA_JAVA="${JAVA_HOME}/bin/java"
export JAVA_TOOL_OPTIONS="-XX:InitialRAMPercentage=25.0 -XX:MaxRAMPercentage=70.0"
export TLA_RESULTS_DIR="${ARTIFACTS:?}/tla-results"
export TLA_SOURCE_REVISION
TLA_SOURCE_REVISION="$(
  git -c safe.directory="${PWD}" rev-parse HEAD
)"
bazel test \
  --build_event_json_file="${ARTIFACTS:?}/bepless-events.json" \
  --jobs=1 --test_output=errors \
  //docs/tla:storage_models \
  //docs/tla:storage_model_evidence \
  //docs/tla/tests:rule_contract_tests \
  //:storage_tla_evidence_script_test
scripts/check-storage-tla.sh --check-mutants
scripts/check-storage-tla.sh --collect-bazel-results \
  bazel-bin/docs/tla "${TLA_RESULTS_DIR}" "${TLA_SOURCE_REVISION}"
scripts/check-storage-tla.sh --verify-results "${TLA_RESULTS_DIR}" "${TLA_SOURCE_REVISION}"
