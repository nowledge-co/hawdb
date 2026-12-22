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
version=${1#v}
[[ $version =~ ^[0-9]+\.[0-9]+\.[0-9]+$ ]]
base="ai/hawdb/hawdb-android/$version/hawdb-android-$version"
export GNUPGHOME
GNUPGHOME=$(mktemp -d)
trap 'gpgconf --kill gpg-agent; rm -rf "$GNUPGHOME"' EXIT
: "${SIGNING_KEY:?}" "${SIGNING_PASSWORD:?}" "${FINGERPRINT:?}"
printf '%s\n' "$SIGNING_KEY" | gpg --batch --import
unset SIGNING_KEY

# Only sign and ship the four known files, never sibling workflow artifacts.
files=()
for file in "$base".aar "$base".pom "$base"-{sources,javadoc}.jar; do
  [[ -s "$file" && ! -L "$file" ]]
  printf '%s\n' "$SIGNING_PASSWORD" | gpg --batch --pinentry-mode loopback \
    --passphrase-fd 0 --local-user "$FINGERPRINT" --armor --detach-sign "$file"
  gpg --batch --verify "$file.asc" "$file"
  files+=("$file" "$file.asc")
  for algorithm in md5 sha1 sha256 sha512; do
    openssl dgst "-$algorithm" -binary "$file" | od -An -v -tx1 | tr -d ' \n' > "$file.$algorithm"
    files+=("$file.$algorithm")
  done
done
[[ ! -e bundle.zip ]]
zip -q bundle.zip "${files[@]}"
