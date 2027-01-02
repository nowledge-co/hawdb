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

# Use isolated builds so Cargo cannot reuse the candidate as the old writer.
baseline=10993da9c06b421513f5b307b82002f6eac55e73
root=$(git rev-parse --show-toplevel)
cd "$root"
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT
mkdir "$work/baseline"
git archive "$baseline" | tar -x -C "$work/baseline"
probe=$(cd "$(dirname "$0")" && pwd)/upgrade.rs
run_probe() (
    cd "$1"
    example=examples/hawdb_upgrade_probe.rs
    test ! -e "$example"
    trap 'rm -f "$example"' EXIT
    cp "$probe" "$example"
    cargo run --locked -p hawdb --example hawdb_upgrade_probe -- "$2" "$work"
)
echo "Testing HawDB v0.56.0 ($baseline) -> $(git rev-parse HEAD)"
CARGO_TARGET_DIR="$work/baseline/target" run_probe "$work/baseline" write
run_probe "$root" read
