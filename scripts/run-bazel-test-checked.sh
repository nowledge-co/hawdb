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

# Run `bazel test` with a build event file and reject Rust test targets whose
# test.log is incomplete: a test binary that stops printing can still exit 0
# and be reported PASSED (#2060). Bazel's own failure status is preserved.
# Usage:
#   run-bazel-test-checked.sh [--require-passed] <bazel test arguments and targets>
# --require-passed requires at least one passed test per Rust target (summed
# over shards). Besides rust_test targets (from the BEP), the sh_test wrappers
# of Rust binaries listed in rust-test-sh-wrappers.txt are checked; keep that
# list current with check-rust-test-sh-wrappers.sh. BAZEL selects the Bazel executable; RUST_TEST_BEP keeps the
# build event file at the given path.
set -euo pipefail

checker_options=()
if [[ "${1:-}" == --require-passed ]]; then
  checker_options+=(--require-passed)
  shift
fi
native_path() {
  if command -v cygpath >/dev/null 2>&1; then cygpath -m "$1"; else printf '%s\n' "$1"; fi
}
if [[ -n "${RUST_TEST_BEP:-}" ]]; then
  bep="$RUST_TEST_BEP"
else
  temporary="${RUNNER_TEMP:-${TMPDIR:-/tmp}}"
  # RUNNER_TEMP is a native Windows path (D:\a\_temp) under Git Bash.
  if command -v cygpath >/dev/null 2>&1; then temporary="$(cygpath -u "$temporary")"; fi
  bep="$(mktemp "$temporary/bazel-test.XXXXXX.bep.json")"
  trap 'rm -f "$bep"' EXIT
fi
status=0
"${BAZEL:-bazel}" test "--build_event_json_file=$(native_path "$bep")" "$@" || status=$?
if [[ "$status" != 0 ]]; then exit "$status"; fi
python="${PYTHON:-python3}"
if ! command -v "$python" >/dev/null 2>&1; then python=python; fi
"$python" "$(native_path "$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)/check-rust-test-summaries.py")" \
  bazel --bep "$(native_path "$bep")" \
  --rust-targets-file "$(native_path "$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)/rust-test-sh-wrappers.txt")" \
  ${checker_options[@]+"${checker_options[@]}"}
