#!/usr/bin/env bash
# Copyright 2026 Nowledge
# SPDX-License-Identifier: Apache-2.0

set -euo pipefail
case "$1" in
  build)
    bazel build //:hawdb
    bazel build //:hawdb_minimal --@rules_rust//rust/settings:pipelined_compilation=True --output_groups=build_metadata
    ;;
  lint)
    cargo fmt --all -- --check
    cargo clippy --locked --workspace --all-targets --all-features -- -D warnings
    ;;
  supply)
    export CARGO_DENY_VERSION=0.20.2
    export CARGO_DENY_ARCHIVE_SHA256=9f12ed4c49936e09b48bf862b595cde2fe64fcbd9d74dfacac6131ca824c8d5f
    exec scripts/linux-ci/supply.sh
    ;;
  asan)
    toolchain=nightly-2026-08-20-x86_64-unknown-linux-gnu
    rustup toolchain install "$toolchain" --profile minimal --component rust-src
    export ASAN_OPTIONS=detect_leaks=1:halt_on_error=1
    export RUSTFLAGS=-Zsanitizer=address
    exec scripts/cargo-test-required.sh "+$toolchain" -p hawdb-vector-projection -Zbuild-std --target x86_64-unknown-linux-gnu kernel::tests
    ;;
  soak)
    export HAWDB_SOAK_NODE_COUNT=4096 HAWDB_SOAK_PAYLOAD_BYTES=4096
    exec scripts/linux-ci/soak.sh
    ;;
  perf)
    export HAWDB_PERF_SCALE=10k HAWDB_PERF_ROUNDS=3 HAWDB_PERF_IDLE_SECS=5
    exec tools/perf-bench/run-ci.sh
    ;;
  tla|daily|crash) exec "scripts/linux-ci/$1.sh" ;;
  *) exec scripts/linux-ci/test.sh "$1" ;;
esac
