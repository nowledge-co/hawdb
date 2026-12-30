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
root="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
fixture="$(mktemp -d)"
trap 'rm -rf "$fixture"' EXIT
mkdir -p "$fixture/testlogs"
export FAKE_NATIVE_ROOT="$fixture"
export BAZEL="$fixture/bazel"
export FAKE_NATIVE_SELECTOR="$root/scripts/vector_recovery_cases.py"
if command -v cygpath >/dev/null 2>&1; then
  FAKE_NATIVE_SELECTOR="$(cygpath -m "$FAKE_NATIVE_SELECTOR")"
fi
cat >"$BAZEL" <<'MOCK'
#!/usr/bin/env bash
set -euo pipefail
if [[ "$1" == info ]]; then echo "$FAKE_NATIVE_ROOT/testlogs"; exit 0; fi
printf '%q ' "$@" >>"$FAKE_NATIVE_ROOT/commands.txt"
printf '\n' >>"$FAKE_NATIVE_ROOT/commands.txt"
if [[ "${FAKE_NATIVE_MODE:-}" == failure ]]; then exit 23; fi
name=''
for argument in "$@"; do
  case "$argument" in
    --build_event_json_file=*)
      path="${argument#*=}"
      name="$(basename "$path" .bep.json)"
      if [[ "${FAKE_NATIVE_MODE:-}" != missing-bep ]]; then printf '{}\n' >"$path"; fi ;;
  esac
done
target="${!#}"
relative="${target#//}"
relative="${relative/:/\/}"
relative="${relative#/}"
mkdir -p "$FAKE_NATIVE_ROOT/testlogs/$relative"
printf '%s\n' "$name" >"$FAKE_NATIVE_ROOT/testlogs/$relative/test.xml"
log="$FAKE_NATIVE_ROOT/testlogs/$relative/test.log"
printf 'exec ${PAGER:-/usr/bin/less} "$0" || exit 1\nExecuting tests from %s\n' "$target" >"$log"
# Like Bazel with --test_output=all: the test output goes to test.log and stdout.
exec 3>&1 >"$log.body"
trap 'cat "$log.body" >>"$log"; cat "$log.body" >&3; rm -f "$log.body"' EXIT
if [[ "$name" == go ]]; then echo '--- PASS: TestNative (0.00s)'; exit 0; fi
if [[ "${FAKE_NATIVE_MODE:-}" == incomplete ]]; then echo 'running 19 tests'; exit 0; fi
if [[ "${FAKE_NATIVE_MODE:-}" == incomplete-node && "$name" == retained-node ]]; then printf 'running 26 tests\n....'; exit 0; fi
if [[ "${FAKE_NATIVE_MODE:-}" == incomplete-arrow && "$name" == retained-arrow ]]; then printf 'running 32 tests\n....'; exit 0; fi
if [[ "${FAKE_NATIVE_MODE:-}" == incomplete-publication-refusal && "$name" == consumer-publication-refusal ]]; then printf 'running 1 test\n'; exit 0; fi
if [[ "${FAKE_NATIVE_MODE:-}" == truncated ]]; then
  printf 'running 26 tests\ntest a ... ok\ntest b ... '
  exit 0
fi
count=1
case "$name" in
  *branch_project_open) count=2 ;;
  instance-identity-default-views) count=3 ;;
  abandonment) count=8 ;;
esac
case "${FAKE_NATIVE_MODE:-}" in
  zero) count=0 ;;
  wrong-count) count=9 ;;
esac
if [[ "${FAKE_NATIVE_MODE:-}" == short-summary ]]; then
  printf '\nrunning %s tests\n' "$((count + 1))"
else
  printf '\nrunning %s tests\n' "$count"
fi
if [[ " $* " == *" --test_arg=--quiet "* ]]; then printf '.\n'; fi
printf 'test result: ok. %s passed; 0 failed; 0 ignored; 0 measured; 0 filtered out;\n' "$count"
if [[ "$name" == recovery-* ]]; then
  python3 - "$FAKE_NATIVE_SELECTOR" "$name" <<'PY'
import importlib.util
import os
import sys
spec = importlib.util.spec_from_file_location("recovery_cases", sys.argv[1])
module = importlib.util.module_from_spec(spec)
spec.loader.exec_module(module)
for index, (origin, cut, durability, graph, updated) in enumerate(sorted(module.expected_combinations(sys.argv[2]))):
    if index == 0 and os.environ.get("FAKE_NATIVE_MODE") == "missing-recovery":
        continue
    print(f"canonical-vector-recovery-power-v1 origin={origin} cut={cut} "
          f"durability={durability} graph={graph} source_updated={updated} "
          "plans=7 distinct_reopens=3")
PY
fi
MOCK
chmod +x "$BAZEL"
for shard in transactions storage search consumers identities snapshots bindings abandonment \
  consumers-recovery-births consumers-recovery-unselected consumers-recovery-selected \
  consumers-recovery-lost-sql-link consumers-recovery-lost-sql-selector \
  consumers-recovery-lost-nodes-link consumers-recovery-lost-nodes-selector \
  consumers-publication-artifacts consumers-publication-selectors consumers-publication-barriers; do
  export WINDOWS_NATIVE_RESULTS="$fixture/$shard"
  bash "$root/scripts/run-windows-native-bazel.sh" "$shard" >"$fixture/$shard.log" 2>&1
done
for selection in retained-ffi retained-node retained-arrow; do
  command_file="$fixture/bindings/$selection.command.txt"
  grep -q -- '--test_arg=--quiet' "$command_file"
  if grep -Eq -- '--test_arg=--(nocapture|test-threads)' "$command_file"; then
    echo "$selection must keep libtest capture and default concurrency" >&2
    exit 1
  fi
done
grep -q -- '--test_arg=api::retained_query::node::tests ' "$fixture/bindings/retained-node.command.txt"
grep -q -- '--test_arg=retained:: ' "$fixture/bindings/retained-ffi.command.txt"
grep -q -- '--test_arg=api::retained_query::tests::arrow ' "$fixture/bindings/retained-arrow.command.txt"
grep -q -- '--test_arg=--quiet' "$fixture/search/consumer-publication-refusal.command.txt"
if grep -q -- '--test_arg=--nocapture' "$fixture/search/consumer-publication-refusal.command.txt"; then
  echo "consumer-publication-refusal must use --quiet" >&2
  exit 1
fi
# Every non-recovery Rust selection uses --quiet; only consumers-recovery-*
# retains --nocapture so vector_recovery_cases.py --validate-log can inspect stdout.
[[ "$(grep -c -- '--test_arg=--quiet' "$fixture/commands.txt")" == 36 ]]
[[ "$(grep -c -- '--test_arg=--nocapture' "$fixture/commands.txt")" == 7 ]]
[[ "$(grep -c -- '--test_arg=api::tests::power_loss::consumer_vector_incremental::faults::recovery::vector_index_.*--test_arg=--nocapture' "$fixture/commands.txt")" == 7 ]]
# Repeated filtered invocations must retain their own XML before overwrite.
grep -qx instance-identity-default-views "$fixture/snapshots/testlogs/instance-identity-default-views/test.xml"
grep -qx instance-identity-minimal-views "$fixture/snapshots/testlogs/instance-identity-minimal-views/test.xml"
# Preserve every original selection, seven isolated vector recovery selections,
# three first-crash vector publication cases, both default WAL recovery families,
# the Windows legacy bootstrap retirement case (#2170), and store path identity.
[[ "$(wc -l <"$fixture/commands.txt" | tr -d ' ')" == 44 ]]
grep -q -- '--test_arg=artifact_files::tests::windows_store_id_preserves_native_names_and_utf8_compatibility --test_arg=--exact' "$fixture/storage/store-path-identity.command.txt"
grep -q -- '--test_arg=api::tests::object_reclamation::legacy_file_held_without_share_delete_is_reported_in_use' "$fixture/commands.txt"
grep -q -- '--test_arg=recovery_995' "$fixture/commands.txt"
grep -q -- '--test_arg=api::tests::storage_recovery::wal_tail::' "$fixture/commands.txt"
grep -q -- '--test_arg=out_of_core::migration::tests::read_only_legacy_windows_reader_holds_the_publication_lock_until_close' "$fixture/commands.txt"
grep -q -- '--test_arg=resident_diskann::tests::' "$fixture/commands.txt"
grep -q -- '--test_arg=vector_index_incremental --test_arg=vector_index_canonical_completion' "$fixture/commands.txt"
grep -q -- '--test_arg=--skip --test_arg=api::tests::power_loss::consumer_vector_incremental::faults:: --test_arg=--quiet' "$fixture/commands.txt"
[[ "$(grep -c -- '--test_arg=api::tests::power_loss::consumer_vector_incremental::faults::recovery::vector_index_' "$fixture/commands.txt")" == 7 ]]
[[ "$(grep -c -- '--test_arg=api::tests::power_loss::consumer_vector_incremental::faults::vector_index_' "$fixture/commands.txt")" == 3 ]]
grep -q -- '--//:windows_native_profile=facade_all' "$fixture/commands.txt"
grep -q -- '--test_arg=--test-threads=4' "$fixture/commands.txt"
grep -q -- '--test_arg=-test.count=1' "$fixture/commands.txt"
for mode in zero failure missing-bep truncated short-summary; do
  export WINDOWS_NATIVE_RESULTS="$fixture/refuse-$mode"
  if FAKE_NATIVE_MODE="$mode" bash "$root/scripts/run-windows-native-bazel.sh" transactions >"$fixture/refuse-$mode.log" 2>&1; then
    echo "native runner accepted $mode" >&2; exit 1
  fi
done
export WINDOWS_NATIVE_RESULTS="$fixture/refuse-count"
if FAKE_NATIVE_MODE=wrong-count bash "$root/scripts/run-windows-native-bazel.sh" snapshots >"$fixture/refuse-count.log" 2>&1; then
  echo 'native runner accepted wrong exact count' >&2; exit 1
fi
export WINDOWS_NATIVE_RESULTS="$fixture/refuse-publication-count"
if FAKE_NATIVE_MODE=wrong-count bash "$root/scripts/run-windows-native-bazel.sh" consumers-publication-artifacts >"$fixture/refuse-publication-count.log" 2>&1; then
  echo 'native runner accepted wrong publication count' >&2; exit 1
fi
export WINDOWS_NATIVE_RESULTS="$fixture/refuse-recovery"
if FAKE_NATIVE_MODE=missing-recovery bash "$root/scripts/run-windows-native-bazel.sh" consumers-recovery-selected >"$fixture/refuse-recovery.log" 2>&1; then
  echo 'native runner accepted missing recovery combination' >&2; exit 1
fi
export WINDOWS_NATIVE_RESULTS="$fixture/refuse-threads"
if POWER_LOSS_TEST_THREADS=3 bash "$root/scripts/run-windows-native-bazel.sh" abandonment >"$fixture/refuse-threads.log" 2>&1; then
  echo 'native runner accepted unsupported fault concurrency' >&2; exit 1
fi
printf 'PASS | native shard selections and negative controls\n'

# A zero-exit Bazel invocation without a terminal Rust summary is still a
# failure. Diagnostic launch failures must be retained rather than waived.
export WINDOWS_NATIVE_RESULTS="$fixture/refuse-incomplete"
if FAKE_NATIVE_MODE=incomplete bash "$root/scripts/run-windows-native-bazel.sh" bindings >"$fixture/refuse-incomplete.log" 2>&1; then
  echo 'native runner accepted incomplete Rust output' >&2; exit 1
fi
if ! grep -q 'without a complete positive Rust test summary' "$fixture/refuse-incomplete.log" ||
   [[ ! -s "$WINDOWS_NATIVE_RESULTS/retained-ffi-diagnostic/parallel.json" ]] ||
   [[ ! -s "$WINDOWS_NATIVE_RESULTS/retained-ffi-diagnostic/serial.json" ]]; then
  cat "$fixture/refuse-incomplete.log" >&2
  echo 'incomplete-output diagnostic did not produce the expected evidence' >&2
  exit 1
fi
export WINDOWS_NATIVE_RESULTS="$fixture/refuse-incomplete-node"
if FAKE_NATIVE_MODE=incomplete-node bash "$root/scripts/run-windows-native-bazel.sh" bindings >"$fixture/refuse-incomplete-node.log" 2>&1; then
  echo 'native runner accepted incomplete retained-node output' >&2; exit 1
fi
if ! grep -q 'retained-node: Bazel returned success without a complete positive Rust test summary' "$fixture/refuse-incomplete-node.log" ||
   [[ ! -s "$WINDOWS_NATIVE_RESULTS/retained-node-diagnostic/parallel.json" ]] ||
   [[ ! -s "$WINDOWS_NATIVE_RESULTS/retained-node-diagnostic/serial.json" ]]; then
  cat "$fixture/refuse-incomplete-node.log" >&2
  echo 'retained-node diagnostic did not produce the expected evidence' >&2
  exit 1
fi
export WINDOWS_NATIVE_RESULTS="$fixture/refuse-incomplete-arrow"
if FAKE_NATIVE_MODE=incomplete-arrow bash "$root/scripts/run-windows-native-bazel.sh" bindings >"$fixture/refuse-incomplete-arrow.log" 2>&1; then
  echo 'native runner accepted incomplete retained-arrow output' >&2; exit 1
fi
if ! grep -q 'retained-arrow: Bazel returned success without a complete positive Rust test summary' "$fixture/refuse-incomplete-arrow.log" ||
   [[ ! -s "$WINDOWS_NATIVE_RESULTS/retained-arrow-diagnostic/parallel.json" ]] ||
   [[ ! -s "$WINDOWS_NATIVE_RESULTS/retained-arrow-diagnostic/serial.json" ]] ||
   ! grep -q 'api::retained_query::tests::arrow' "$WINDOWS_NATIVE_RESULTS/retained-arrow-diagnostic/parallel.json"; then
  cat "$fixture/refuse-incomplete-arrow.log" >&2
  echo 'retained-arrow diagnostic did not produce the expected evidence' >&2
  exit 1
fi
export WINDOWS_NATIVE_RESULTS="$fixture/refuse-incomplete-publication-refusal"
if FAKE_NATIVE_MODE=incomplete-publication-refusal bash "$root/scripts/run-windows-native-bazel.sh" search >"$fixture/refuse-incomplete-publication-refusal.log" 2>&1; then
  echo 'native runner accepted incomplete consumer-publication-refusal output' >&2; exit 1
fi
if ! grep -q 'consumer-publication-refusal: Bazel returned success without a complete Rust test summary of exactly 1 passed tests' "$fixture/refuse-incomplete-publication-refusal.log" ||
   [[ ! -s "$WINDOWS_NATIVE_RESULTS/consumer-publication-refusal-diagnostic/parallel.json" ]] ||
   [[ ! -s "$WINDOWS_NATIVE_RESULTS/consumer-publication-refusal-diagnostic/serial.json" ]] ||
   ! grep -q 'consumer::tests::windows_publication_refusal_preserves_receipt_and_native_lease' "$WINDOWS_NATIVE_RESULTS/consumer-publication-refusal-diagnostic/parallel.json" ||
   ! grep -q '"--exact"' "$WINDOWS_NATIVE_RESULTS/consumer-publication-refusal-diagnostic/parallel.json"; then
  cat "$fixture/refuse-incomplete-publication-refusal.log" >&2
  echo 'consumer-publication-refusal diagnostic did not produce the expected evidence' >&2
  exit 1
fi
# Truncated generic exact/positive selections capture diagnostics too, while
# complete wrong-count summaries do not run unnecessary replays.
if [[ ! -s "$fixture/refuse-truncated/serializable-transactions-diagnostic/parallel.json" ]] ||
   [[ -e "$fixture/refuse-count/instance-identity-default-in_memory_portable-diagnostic" ]]; then
  echo 'unexpected diagnostic trigger behavior on truncated vs wrong-count modes' >&2
  exit 1
fi
diagnostic_test="$root/scripts/diagnose-retained-ffi.test.py"
if command -v cygpath >/dev/null 2>&1; then
  diagnostic_test="$(cygpath -m "$diagnostic_test")"
fi
python3 "$diagnostic_test"
