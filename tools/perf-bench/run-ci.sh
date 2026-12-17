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

REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
cd "${REPO_ROOT}"

ARTIFACTS_DIR="${ARTIFACTS:-${REPO_ROOT}/artifacts}"
JSON_OUT="${ARTIFACTS_DIR}/hawdb-perf/result.json"
JUNIT_OUT="${ARTIFACTS_DIR}/junit-hawdb-perf.xml"

SCALE="${HAWDB_PERF_SCALE:-10k}"
ROUNDS="${HAWDB_PERF_ROUNDS:-3}"
IDLE_SECS="${HAWDB_PERF_IDLE_SECS:-5}"

HAWDB_COMMIT="$(git rev-parse HEAD 2>/dev/null || echo "unknown")"

BUILD_ARGS=(
  build
  --manifest-path tools/perf-bench/Cargo.toml
  --release
  --locked
)
if [[ -n "${CARGO_BUILD_JOBS:-}" ]]; then
  BUILD_ARGS+=(-j "${CARGO_BUILD_JOBS}")
fi
cargo "${BUILD_ARGS[@]}"

TARGET_DIR="${CARGO_TARGET_DIR:-${REPO_ROOT}/tools/perf-bench/target}"
BIN="${TARGET_DIR}/release/hawdb-perf-bench"
if [[ ! -x "${BIN}" ]]; then
  echo "missing release binary: ${BIN}" >&2
  exit 1
fi

mkdir -p "$(dirname "${JSON_OUT}")" "$(dirname "${JUNIT_OUT}")"

# Keep temporary DB directories on real disk (under ARTIFACTS_DIR) rather than
# /tmp (which may be tmpfs where fsync is a no-op), and always clean on exit.
TMP_WORKDIR="$(mktemp -d "${ARTIFACTS_DIR}/.hawdb-perf-work.XXXXXX")"
cleanup() {
  rm -rf "${TMP_WORKDIR}"
}
trap cleanup EXIT

PIN_PREFIX=()
if command -v taskset >/dev/null 2>&1 && taskset -c 0 true >/dev/null 2>&1; then
  PIN_PREFIX=(taskset -c 0)
fi

CMD=(
  "${BIN}"
  --scale "${SCALE}"
  --rounds "${ROUNDS}"
  --idle-secs "${IDLE_SECS}"
  --commit "${HAWDB_COMMIT}"
  --workdir "${TMP_WORKDIR}"
  --json-out "${JSON_OUT}"
  --junit-out "${JUNIT_OUT}"
)
if [[ -n "${HAWDB_PERF_SEED:-}" ]]; then
  CMD+=(--seed "${HAWDB_PERF_SEED}")
fi

${PIN_PREFIX[@]+"${PIN_PREFIX[@]}"} "${CMD[@]}" "$@"
