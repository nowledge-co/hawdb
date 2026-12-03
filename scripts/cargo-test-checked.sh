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

# Run `cargo test` and reject output whose libtest summaries are incomplete:
# a test binary that stops printing can still exit 0 (#2060). Cargo's own
# failure status is preserved. Usage:
#   cargo-test-checked.sh [--require-passed] [+toolchain] <cargo test arguments>
set -euo pipefail

checker_options=()
if [[ "${1:-}" == --require-passed ]]; then
  checker_options+=(--require-passed)
  shift
fi
cargo_command=(cargo)
if [[ "${1:-}" == +* ]]; then
  cargo_command+=("$1")
  shift
fi
cargo_command+=(test "$@")

checker="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)/check-rust-test-summaries.py"
if command -v cygpath >/dev/null 2>&1; then checker="$(cygpath -m "$checker")"; fi
python="${PYTHON:-python3}"
if ! command -v "$python" >/dev/null 2>&1; then python=python; fi
exec "$python" "$checker" run ${checker_options[@]+"${checker_options[@]}"} -- "${cargo_command[@]}"
