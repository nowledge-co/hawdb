#!/usr/bin/env bash
# Copyright 2026 Nowledge
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

set -euo pipefail

if [[ -n "${TEST_SRCDIR:-}" && -n "${TEST_WORKSPACE:-}" ]]; then
  source_root="${TEST_SRCDIR}/${TEST_WORKSPACE}"
else
  source_root="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
fi
fixture="$(mktemp -d "${TEST_TMPDIR:-${TMPDIR:-/tmp}}/tla-evidence-test.XXXXXX")"
trap 'rm -rf "$fixture"' EXIT
mkdir -p "$fixture/repo/scripts" "$fixture/repo/docs/tla" "$fixture/valid"
cp "$source_root/scripts/check-storage-tla.sh" "$fixture/repo/scripts/"
checker="$fixture/repo/scripts/check-storage-tla.sh"
revision=0123456789abcdef0123456789abcdef01234567
digest=936a262061c914694dfd669a543be24573c45d5aa0ff20a8b96b23d01e050e88

# Exercise the checked-in inventory as well as the synthetic evidence fixtures.
# Manifest mode validates ordering, uniqueness and complete model/config pairs
# without downloading tools or running TLC.
bash "$source_root/scripts/check-storage-tla.sh" --manifest-json "$revision" \
  > "$fixture/repository-manifest.json"

printf 'STORAGE_MODELS = [\n    "Alpha",\n    "HawDBCowPagePublication",\n]\n' \
  > "$fixture/repo/docs/tla/storage_models.bzl"
for model in Alpha HawDBCowPagePublication; do
  printf '%s\n' "---- MODULE $model ----" '====' > "$fixture/repo/docs/tla/$model.tla"
  printf 'SPECIFICATION Spec\n' > "$fixture/repo/docs/tla/$model.cfg"
  evidence="$fixture/valid/${model}_check.run.tlc-evidence"
  mkdir "$evidence"
  cp "$fixture/repo/docs/tla/$model.tla" "$evidence/module.tla"
  cp "$fixture/repo/docs/tla/$model.cfg" "$evidence/model.cfg"
  printf '%s\n' 'Model checking completed. No error has been found.' \
    'Finished in 01s at (2026-09-07 00:00:00)' > "$evidence/tlc.log"
  printf 'ok\n0\n' > "$evidence/result.txt"
  printf '%s\n' "$digest" > "$evidence/tla2tools.sha256"
  printf '%s\n' '-cleanup' '-workers' 'auto' > "$evidence/tlc-args.txt"
  if [[ "$model" == HawDBCowPagePublication ]]; then
    printf '%s\n' '-lncheck' 'final' >> "$evidence/tlc-args.txt"
    printf '%s\n' 'Checking temporal properties for the complete state space with 2 total distinct states' \
      'Model checking completed. No error has been found.' 'Finished in 01s' > "$evidence/tlc.log"
  fi
  printf 'openjdk version "21.0.9"\n' > "$evidence/java-version.txt"
done

expect_failure() {
  local output="$1"
  shift
  if "$@" > "$output" 2>&1; then
    printf 'expected rejection: %s\n' "$*" >&2
    exit 1
  fi
}

# Collection and verification must not resolve a JAR or execute Java.
export TLA_JAVA="$fixture/java-must-not-run"
export TLA2TOOLS_JAR="$fixture/jar-must-not-be-read"
export TLA_WORK_ROOT="$fixture/work-must-not-exist"
bash "$checker" --collect-bazel-results "$fixture/valid" "$fixture/collected" "$revision"
bash "$checker" --verify-results "$fixture/collected" "$revision"
test ! -e "$TLA_WORK_ROOT"
for model in Alpha HawDBCowPagePublication; do
  cmp "$fixture/valid/${model}_check.run.tlc-evidence/tlc.log" "$fixture/collected/$model.txt"
  cmp "$fixture/valid/${model}_check.run.tlc-evidence/module.tla" "$fixture/collected/models/$model.tla"
done

# Reusing cached action outputs produces identical retained evidence.
bash "$checker" --collect-bazel-results "$fixture/valid" "$fixture/cached" "$revision"
diff -r "$fixture/collected" "$fixture/cached"

# Ordered shards must cover each complete model exactly once. A shard cannot
# independently publish the complete manifest, even if its own models pass.
mkdir "$fixture/shard0" "$fixture/shard1"
cp -R "$fixture/valid/Alpha_check.run.tlc-evidence" "$fixture/shard0/"
cp -R "$fixture/valid/HawDBCowPagePublication_check.run.tlc-evidence" "$fixture/shard1/"
bash "$checker" --collect-bazel-shards "$fixture/merged" "$revision" "$fixture/shard0" "$fixture/shard1"
diff -r "$fixture/collected" "$fixture/merged"
expect_failure "$fixture/missing-shard.log" bash "$checker" --collect-bazel-shards \
  "$fixture/missing-shard-results" "$revision" "$fixture/shard0"
test ! -e "$fixture/missing-shard-results/manifest.json"
expect_failure "$fixture/swapped-shards.log" bash "$checker" --collect-bazel-shards \
  "$fixture/swapped-shards-results" "$revision" "$fixture/shard1" "$fixture/shard0"
test ! -e "$fixture/swapped-shards-results/manifest.json"
expect_failure "$fixture/duplicate-shard.log" bash "$checker" --collect-bazel-shards \
  "$fixture/duplicate-shard-results" "$revision" "$fixture/shard0" "$fixture/valid"
test ! -e "$fixture/duplicate-shard-results/manifest.json"
expect_failure "$fixture/excess-shards.log" bash "$checker" --collect-bazel-shards \
  "$fixture/excess-shards-results" "$revision" "$fixture/shard0" "$fixture/shard1" "$fixture/valid"
expect_failure "$fixture/no-shards.log" bash "$checker" --collect-bazel-shards "$fixture/no-shards-results" "$revision"

expect_failure "$fixture/reuse.log" bash "$checker" --collect-bazel-results \
  "$fixture/valid" "$fixture/collected" "$revision"
expect_failure "$fixture/revision.log" bash "$checker" --verify-results \
  "$fixture/collected" deadbeef
expect_failure "$fixture/args.log" bash "$checker" --collect-bazel-results "$fixture/valid"

for mutation in missing_model missing_log missing_verdict expected_counterexample nonzero_exit \
  wrong_jar missing_jar weakened_args missing_args no_success incomplete_log error_in_log \
  changed_module changed_config missing_java inconsistent_java \
  missing_final_check disabled_liveness default_liveness; do
  candidate="$fixture/$mutation"
  cp -R "$fixture/valid" "$candidate"
  evidence="$candidate/HawDBCowPagePublication_check.run.tlc-evidence"
  case "$mutation" in
    missing_model) mv "$evidence" "$candidate/undeclared-model" ;;
    missing_log) rm "$evidence/tlc.log" ;;
    missing_verdict) rm "$evidence/result.txt" ;;
    expected_counterexample) printf 'invariant_violation\n12\n' > "$evidence/result.txt" ;;
    nonzero_exit) printf 'ok\n137\n' > "$evidence/result.txt" ;;
    wrong_jar) printf 'wrong\n' > "$evidence/tla2tools.sha256" ;;
    missing_jar) rm "$evidence/tla2tools.sha256" ;;
    weakened_args) printf '%s\n' '-deadlock' > "$evidence/tlc-args.txt" ;;
    missing_args) rm "$evidence/tlc-args.txt" ;;
    no_success) printf 'Finished in 01s\n' > "$evidence/tlc.log" ;;
    incomplete_log) printf 'Model checking completed. No error has been found.\n' > "$evidence/tlc.log" ;;
    error_in_log) printf 'Error: Invariant Broken is violated.\n' >> "$evidence/tlc.log" ;;
    changed_module) printf '\\* changed\n' >> "$evidence/module.tla" ;;
    changed_config) printf 'CHECK_DEADLOCK FALSE\n' >> "$evidence/model.cfg" ;;
    missing_java) rm "$evidence/java-version.txt" ;;
    inconsistent_java) printf 'different runtime\n' > "$evidence/java-version.txt" ;;
    missing_final_check)
      printf '%s\n' 'Model checking completed. No error has been found.' 'Finished in 01s' > "$evidence/tlc.log" ;;
    disabled_liveness) printf '%s\n' '-cleanup' '-workers' 'auto' '-lncheck' 'none' > "$evidence/tlc-args.txt" ;;
    default_liveness) printf '%s\n' '-cleanup' '-workers' 'auto' > "$evidence/tlc-args.txt" ;;
  esac
  expect_failure "$fixture/$mutation.log" bash "$checker" --collect-bazel-results \
    "$candidate" "$fixture/$mutation-results" "$revision"
  test ! -e "$fixture/$mutation-results/manifest.json"
done

for mutation in duplicate unsorted undeclared missing_pair; do
  repo="$fixture/repo-$mutation"
  cp -R "$fixture/repo" "$repo"
  case "$mutation" in
    duplicate) printf '    "Alpha",\n' >> "$repo/docs/tla/storage_models.bzl" ;;
    unsorted) printf 'STORAGE_MODELS = [\n    "HawDBCowPagePublication",\n    "Alpha",\n]\n' > "$repo/docs/tla/storage_models.bzl" ;;
    undeclared) cp "$repo/docs/tla/Alpha.tla" "$repo/docs/tla/Gamma.tla" ;;
    missing_pair) rm "$repo/docs/tla/HawDBCowPagePublication.cfg" ;;
  esac
  expect_failure "$fixture/$mutation.log" bash "$repo/scripts/check-storage-tla.sh" --manifest-json "$revision"
done

cp -R "$fixture/collected" "$fixture/tampered-bundle"
printf 'Error: unexpected failure\n' >> "$fixture/tampered-bundle/Alpha.txt"
expect_failure "$fixture/tampered.log" bash "$checker" --verify-results "$fixture/tampered-bundle" "$revision"
printf 'fixture\n' > "$fixture/collected/tla2tools.jar"
expect_failure "$fixture/binary.log" bash "$checker" --verify-results "$fixture/collected" "$revision"

# Keep the standalone runner's invocation and pipeline-failure contract covered
# without launching another full model campaign. Real TLC and negative controls
# are exercised by the rule contract targets and the existing mutant runner.
cp "$source_root/docs/tla/tests/fake-java.sh" "$fixture/fake-java"
chmod +x "$fixture/fake-java"
export TLA_JAVA="$fixture/fake-java"
export TLA_WORK_ROOT="$fixture/standalone-work"
export TLA_RESULTS_DIR="$fixture/standalone-results"
export TLA_SOURCE_REVISION="$revision"
export TLA_TEST_INVOCATIONS="$fixture/invocations.txt"
bash "$checker"
bash "$checker" --verify-results "$TLA_RESULTS_DIR" "$revision"
test "$(wc -l < "$TLA_TEST_INVOCATIONS" | tr -d ' ')" = 2
grep -q '/Alpha.tla$' "$TLA_TEST_INVOCATIONS"
grep -q '/HawDBCowPagePublication.tla$' "$TLA_TEST_INVOCATIONS"
export TLA_TEST_FAIL=true
export TLA_RESULTS_DIR="$fixture/standalone-failure"
expect_failure "$fixture/standalone-failure.log" bash "$checker"
test ! -e "$TLA_RESULTS_DIR/manifest.json"

# All liveness models require complete-graph temporal verification evidence.
for model in HawDBAgedWriterProgress HawDBAutomaticHandoffWake HawDBBoundedMorselMerge \
  HawDBCrdtReplication HawDBGossipDelivery HawDBGovernedConflictRetry \
  HawDBGovernedWriterProgress HawDBLockWaitFairness HawDBLockWaitGraph \
  HawDBOverflowPublication HawDBPageCacheAdmission HawDBStatisticsEligibility \
  HawDBWalDoctor HawDBWalGroupCommit; do
  fair_repo="$fixture/repo-$model"
  cp -R "$fixture/repo" "$fair_repo"
  rm "$fair_repo/docs/tla/Alpha.tla" "$fair_repo/docs/tla/Alpha.cfg" \
    "$fair_repo/docs/tla/HawDBCowPagePublication.tla" "$fair_repo/docs/tla/HawDBCowPagePublication.cfg"
  printf 'STORAGE_MODELS = [\n    "%s",\n]\n' "$model" > "$fair_repo/docs/tla/storage_models.bzl"
  printf '%s\n' "---- MODULE $model ----" '====' > "$fair_repo/docs/tla/$model.tla"
  printf 'SPECIFICATION Spec\n' > "$fair_repo/docs/tla/$model.cfg"
  mkdir "$fixture/$model-valid"
  cp -R "$fixture/valid/Alpha_check.run.tlc-evidence" "$fixture/$model-valid/${model}_check.run.tlc-evidence"
  evidence="$fixture/$model-valid/${model}_check.run.tlc-evidence"
  cp "$fair_repo/docs/tla/$model.tla" "$evidence/module.tla"
  cp "$fair_repo/docs/tla/$model.cfg" "$evidence/model.cfg"
  printf '%s\n' 'Checking 3 branches of temporal properties for the complete state space with 12 total distinct states' \
    'Model checking completed. No error has been found.' 'Finished in 01s' > "$evidence/tlc.log"
  bash "$fair_repo/scripts/check-storage-tla.sh" --collect-bazel-results "$fixture/$model-valid" "$fixture/$model-results" "$revision"
  for invalid in missing partial; do
    printf '%s\n' 'Model checking completed. No error has been found.' 'Finished in 01s' > "$evidence/tlc.log"
    if [[ "$invalid" == partial ]]; then
      printf '%s\n' 'Checking 3 branches of temporal properties for the current state space' >> "$evidence/tlc.log"
    fi
    expect_failure "$fixture/$model-$invalid.log" bash "$fair_repo/scripts/check-storage-tla.sh" \
      --collect-bazel-results "$fixture/$model-valid" "$fixture/$model-$invalid-results" "$revision"
  done

done

# Mutant inventory validation must reject undeclared, missing, or duplicate configs.
for mutation in undeclared_mutant duplicate_mutant missing_mutant_cfg; do
  mrepo="$fixture/repo-$mutation"
  cp -R "$fixture/repo" "$mrepo"
  mkdir -p "$mrepo/docs/tla/mutants"
  printf 'SPECIFICATION Spec\n' > "$mrepo/docs/tla/mutants/AlphaBroken.cfg"
  printf 'Alpha AlphaBroken BrokenInv\n' > "$mrepo/docs/tla/mutants/mutants.txt"
  case "$mutation" in
    undeclared_mutant)
      printf 'SPECIFICATION Spec\n' > "$mrepo/docs/tla/mutants/AlphaUnlisted.cfg" ;;
    duplicate_mutant)
      printf 'Alpha AlphaBroken BrokenInv\n' >> "$mrepo/docs/tla/mutants/mutants.txt" ;;
    missing_mutant_cfg)
      printf 'Alpha AlphaMissing BrokenInv\n' >> "$mrepo/docs/tla/mutants/mutants.txt" ;;
  esac
  expect_failure "$fixture/$mutation.log" bash "$mrepo/scripts/check-storage-tla.sh" --manifest-json "$revision"
done

printf 'TLA evidence collection contract checks passed\n'
