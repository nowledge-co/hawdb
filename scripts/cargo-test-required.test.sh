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
  runner="${TEST_SRCDIR}/${TEST_WORKSPACE}/scripts/cargo-test-required.sh"
else
  runner="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)/cargo-test-required.sh"
fi
fixture="$(mktemp -d "${TEST_TMPDIR:-${TMPDIR:-/tmp}}/cargo-test-required.XXXXXX")"
trap 'rm -rf "$fixture"' EXIT
mkdir "$fixture/bin"
cat > "$fixture/bin/cargo" <<'EOF'
#!/usr/bin/env bash
printf '%s\n' "$@" > "$HAWDB_CARGO_TEST_FIXTURE/arguments"
cat "$HAWDB_CARGO_TEST_FIXTURE/output"
exit "$HAWDB_CARGO_TEST_STATUS"
EOF
chmod +x "$fixture/bin/cargo"

check_result() {
  local expected="$1" cargo_status="$2" actual=0
  PATH="$fixture/bin:$PATH" HAWDB_CARGO_TEST_FIXTURE="$fixture" \
    HAWDB_CARGO_TEST_STATUS="$cargo_status" \
    bash "$runner" --locked -p hawdb-search --lib 'filter with spaces' -- --nocapture \
    > "$fixture/result" 2>&1 || actual=$?
  if [[ "$actual" -ne "$expected" ]]; then
    cat "$fixture/result" >&2
    echo "expected status $expected, got $actual" >&2
    exit 1
  fi
}

summary() {
  printf '\nrunning %s tests\n\ntest result: %s. %s passed; %s failed; %s ignored; 0 measured; 9 filtered out\n' "$@"
}
summary 3 ok 3 0 0 > "$fixture/output"
check_result 0 0
printf '%s\n' test --locked -p hawdb-search --lib 'filter with spaces' -- --nocapture \
  > "$fixture/expected-arguments"
cmp "$fixture/expected-arguments" "$fixture/arguments"

summary 0 ok 0 0 0 > "$fixture/output"
check_result 1 0
summary 3 ok 0 0 3 > "$fixture/output"
check_result 1 0
printf 'Finished without a libtest result\n' > "$fixture/output"
check_result 1 0
printf 'error: compilation failed\n' > "$fixture/output"
check_result 42 42

# One passing binary must not conceal a later binary's failure.
{ summary 3 ok 3 0 0; summary 1 FAILED 0 1 0; } > "$fixture/output"
check_result 42 42
{ summary 0 ok 0 0 0; summary 12 ok 12 0 0; } > "$fixture/output"
check_result 0 0

# A zero-exit binary that stops printing mid-run is incomplete (#2060), even
# after an earlier complete binary.
{ summary 3 ok 3 0 0; printf '\nrunning 26 tests\ntest a ... ok\ntest b ... '; } > "$fixture/output"
check_result 1 0
{ summary 3 ok 2 0 0; } > "$fixture/output"
check_result 1 0

# The unrequired wrapper accepts a complete empty selection but not truncation,
# and forwards a leading +toolchain before the cargo subcommand.
checked="$(dirname "$runner")/cargo-test-checked.sh"
summary 0 ok 0 0 0 > "$fixture/output"
PATH="$fixture/bin:$PATH" HAWDB_CARGO_TEST_FIXTURE="$fixture" HAWDB_CARGO_TEST_STATUS=0 \
  bash "$checked" +nightly -p hawdb-search >/dev/null
printf '%s\n' +nightly test -p hawdb-search > "$fixture/expected-arguments"
cmp "$fixture/expected-arguments" "$fixture/arguments"
printf '\nrunning 2 tests\ntest a ... ok\n' > "$fixture/output"
if PATH="$fixture/bin:$PATH" HAWDB_CARGO_TEST_FIXTURE="$fixture" HAWDB_CARGO_TEST_STATUS=0 \
  bash "$checked" -p hawdb-search >/dev/null; then
  echo "checked Cargo wrapper accepted truncated output" >&2
  exit 1
fi

echo "required Cargo test selection checks passed"
