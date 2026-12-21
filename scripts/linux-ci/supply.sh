#!/usr/bin/env bash
# Copyright 2026 Nowledge
# SPDX-License-Identifier: Apache-2.0

set -euo pipefail

tool_root="$(mktemp -d)"
trap 'rm -rf "${tool_root}"' EXIT

export CARGO_HOME="${tool_root}/cargo-home"
mkdir -p "${CARGO_HOME}"
archive="${tool_root}/cargo-deny.tar.gz"
curl --fail --silent --show-error --location \
  "https://github.com/EmbarkStudios/cargo-deny/releases/download/${CARGO_DENY_VERSION}/cargo-deny-${CARGO_DENY_VERSION}-x86_64-unknown-linux-musl.tar.gz" \
  --output "${archive}"
printf '%s  %s\n' "${CARGO_DENY_ARCHIVE_SHA256}" "${archive}" \
  | sha256sum --check -
tar -xzf "${archive}" -C "${tool_root}" --strip-components=1
"${tool_root}/cargo-deny" \
  --log-level warn \
  --manifest-path ./Cargo.toml \
  --all-features \
  check advisories licenses
