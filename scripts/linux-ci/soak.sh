#!/usr/bin/env bash
# Copyright 2026 Nowledge
# SPDX-License-Identifier: Apache-2.0

set -euo pipefail

artifact_dir="${ARTIFACTS:?}/soak"
mkdir -p "${artifact_dir}"
database_root="$(mktemp -d)"
source_revision="$(git -c safe.directory="${PWD}" rev-parse HEAD)"
soak_status=0
if ! bazel run \
  --build_event_json_file="${ARTIFACTS:?}/bepless-events.json" \
  //crates/qualification:hawdb_soak -- \
  --path "${database_root}/database" \
  --revision "${source_revision}" \
  --dataset-id "scheduled-synthetic-v1" \
  --node-count "${HAWDB_SOAK_NODE_COUNT}" \
  --payload-bytes "${HAWDB_SOAK_PAYLOAD_BYTES}" \
  > "${artifact_dir}/report.json" \
  2> "${artifact_dir}/run.log"; then
  soak_status=1
fi
if ! jq -e \
  --arg revision "${source_revision}" \
  '.protocol == "hawdb-mixed-runtime-soak-v1" and
   .evidence_kind == "synthetic_scheduled_soak" and
   .fixture_setup_path == "controlled_raw_fixture" and
   .production_eligible == false and
   .identity.source_revision == $revision and
   .identity.dataset_id == "scheduled-synthetic-v1" and
   (.identity.dataset_fingerprint | startswith("sha256:")) and
   (.identity.configuration_digest | startswith("sha256:")) and
   .identity.graph_commit_epoch > 0 and
   .identity.workload == "foreground-point-read+background-distinct-cartesian+background-checkpoint-v2" and
   .ready == true and
   .storage.out_of_core == true and
   .storage.raw_dataset_exceeds_runtime_memory == true and
   .storage.canonical_exceeds_cache == true and
   .background.spilled_bytes > 0 and
   .background.spill_run_count > 0 and
   .checkpoint.completed == true and
   .checkpoint.canonical_generation_advanced == true and
   .runtime.final_admitted_memory_bytes == 0 and
   .runtime.final_overcommitted == false' \
  "${artifact_dir}/report.json" > /dev/null; then
  soak_status=1
fi
exit "${soak_status}"
