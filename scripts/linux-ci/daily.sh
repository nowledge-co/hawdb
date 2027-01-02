#!/usr/bin/env bash
# Copyright 2026 Nowledge
# SPDX-License-Identifier: Apache-2.0

set -euo pipefail

artifact_dir="${ARTIFACTS:?}/fuzz"
mkdir -p "${artifact_dir}"
seed="$(date -u +%Y%m%d)"
source_revision="$(git -c safe.directory="${PWD}" rev-parse HEAD)"
printf '{"source_revision":"%s","seed":%s,"cases":128,"append_steps":256}\n' \
  "${source_revision}" "${seed}" > "${artifact_dir}/campaign.json"
result=0
printf '<testsuite name="hawdb-daily-fuzz" tests="7">\n' > "${artifact_dir}/junit-fuzz.xml"
for campaign in optimizer storage append parser wal-tail durability mvcc; do
  output="${artifact_dir}/${campaign}"
  mkdir -p "${output}"
  status=0
  make "fuzz-${campaign}" \
    FUZZ_SEED="${seed}" FUZZ_CASES=128 FUZZ_STEPS=256 \
    FUZZ_LOG_DIRECTORY="${output}" FUZZ_PRINT_REPORT=1 \
    > "${output}/command.log" 2>&1 || status=$?
  cat "${output}/command.log"
  printf '<testcase name="%s">' "${campaign}" >> "${artifact_dir}/junit-fuzz.xml"
  if [[ "${status}" -ne 0 ]]; then
    result=1
    printf '<failure message="campaign exited %s; see fuzz/%s/command.log"/>' \
      "${status}" "${campaign}" >> "${artifact_dir}/junit-fuzz.xml"
  fi
  printf '</testcase>\n' >> "${artifact_dir}/junit-fuzz.xml"
  printf '%s\n' "${status}" > "${output}/exit-code.txt"
done
printf '</testsuite>\n' >> "${artifact_dir}/junit-fuzz.xml"
exit "${result}"
