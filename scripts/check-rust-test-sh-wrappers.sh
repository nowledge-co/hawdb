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

# Fail when scripts/rust-test-sh-wrappers.txt differs from the sh_test
# targets that wrap a rust_test binary, so a new wrapper is not silently left
# out of the Rust test-summary check (#2060). Prints the diff; with --write,
# regenerates the list instead.
set -euo pipefail

here="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
list="$here/rust-test-sh-wrappers.txt"
query='kind("sh_test", rdeps(//..., kind("rust_test", //...), 1))'
actual="$("${BAZEL:-bazel}" query --noshow_progress "$query" | LC_ALL=C sort)"
if [[ "${1:-}" == --write ]]; then
  {
    sed -n '/^#/p' "$list"
    printf '%s\n' "$actual"
  } >"$list.tmp"
  mv "$list.tmp" "$list"
  exit 0
fi
listed="$(grep -v '^#' "$list" | sed '/^[[:space:]]*$/d' | LC_ALL=C sort)"
if [[ "$actual" != "$listed" ]]; then
  echo "ERROR: $list is out of date; run scripts/check-rust-test-sh-wrappers.sh --write" >&2
  diff <(printf '%s\n' "$listed") <(printf '%s\n' "$actual") >&2 || true
  exit 1
fi
echo "rust-test-sh-wrappers.txt matches bazel query ($(printf '%s\n' "$actual" | wc -l | tr -d ' ') targets)"
