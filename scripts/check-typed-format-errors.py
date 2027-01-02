#!/usr/bin/env python3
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

"""Refuse production code that flattens typed format-version errors into corrupt-artifact text.

Format validators such as `ProjectionManifest::validate()` and
`verify_projection_payload(...)` can return `ProjectionError::UnsupportedFormat`
for newer on-disk format versions. Flattening their error with
`.map_err(|error| ...InvalidArtifact(error.to_string()))` or
`...CorruptArtifact(error.to_string())` turns a typed version-mismatch refusal
into an unstructured corruption error (caught in post-merge review of #2784).

This scans production Rust sources (test files and `#[cfg(test)]` items are
skipped) and fails whenever a call to `.validate()` or
`verify_projection_payload(...)` chains a `.map_err(...)` closure that maps the
error straight into `InvalidArtifact(...)` or `CorruptArtifact(...)` without
matching `UnsupportedFormat`.
"""

import argparse
import importlib.util
import os
from pathlib import Path
import re
import sys


def _load_typed_task_stops():
    path = Path(__file__).resolve().parent / "check-typed-task-stops.py"
    spec = importlib.util.spec_from_file_location("check_typed_task_stops", path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


_SCAN = _load_typed_task_stops()
SOURCE_ROOTS = _SCAN.SOURCE_ROOTS

CFG_ALL_TEST = re.compile(r"#\[cfg\(all\(\s*test\s*,[^\]\n]*\)\]")

# Matches `.validate()` or `verify_projection_payload(...)` followed by `.map_err(`.
# The argument body is then extracted with balanced parenthesis scanning so
# closures containing `{ ... }` / `match` blocks are inspected accurately.
FORMAT_VALIDATOR_MAP_ERR_HEAD = re.compile(
    r"(?:\.\s*validate\s*\(\s*\)|verify_projection_payload\s*\([^;{}]*\))"
    r"\s*\.\s*map_err\s*\(",
    re.DOTALL,
)
CORRUPT_CONSTRUCTOR = re.compile(r"\b(?:InvalidArtifact|CorruptArtifact)\s*\(")

# (path, stripped source line) -> reason if a validator genuinely cannot return
# UnsupportedFormat.
ALLOWLIST = {}


def production_text(source):
    return _SCAN.production_text(CFG_ALL_TEST.sub("#[cfg(test)]", source))


def _extract_balanced_parens(text, open_paren_index):
    """Return the slice inside `(...)` starting at `open_paren_index`, or None."""
    depth = 0
    for idx in range(open_paren_index, len(text)):
        ch = text[idx]
        if ch == "(":
            depth += 1
        elif ch == ")":
            depth -= 1
            if depth == 0:
                return text[open_paren_index + 1 : idx]
    return None


def violations_in(source):
    """Yield (line_number, stripped_line) for each flattened format-validator map_err."""
    text = production_text(source)
    structure = _SCAN.mask(text)
    lines = text.split("\n")
    found = []
    for match in FORMAT_VALIDATOR_MAP_ERR_HEAD.finditer(structure):
        closure = _extract_balanced_parens(structure, match.end() - 1)
        if closure is None:
            continue
        if not CORRUPT_CONSTRUCTOR.search(closure):
            continue
        if "UnsupportedFormat" in closure:
            continue
        line_number = structure.count("\n", 0, match.start()) + 1
        found.append((line_number, lines[line_number - 1].strip()))
    return found


def production_sources(root):
    sources = []
    test_paths = set()
    for source_root in SOURCE_ROOTS:
        paths = sorted((root / source_root).rglob("*.rs"))
        if not paths:
            raise ValueError(f"missing source coverage: {source_root}")
        for path in paths:
            relative = path.relative_to(root).as_posix()
            source = path.read_text(encoding="utf-8")
            sources.append((path, relative, source))
            test_paths.update(_SCAN.test_module_paths(root, relative, source))
    for path, relative, source in sources:
        resolved = path.resolve()
        if _SCAN.is_test_source(relative) or resolved in test_paths:
            continue
        if any(parent in test_paths for parent in resolved.parents):
            continue
        yield path, relative, source


def scan(root):
    root = Path(root)
    violations = []
    seen_allowlist = set()
    for _, relative, source in production_sources(root):
        for line_number, line in violations_in(source):
            key = (relative, line)
            if key in ALLOWLIST:
                seen_allowlist.add(key)
                continue
            violations.append(
                f"{relative}:{line_number}: flattened format validation error "
                f"(preserve UnsupportedFormat): {line}"
            )
    for key in sorted(ALLOWLIST.keys() - seen_allowlist):
        violations.append(f"{key[0]}: stale allowlist entry: {key[1]}")
    return violations


def default_root():
    if "TEST_SRCDIR" in os.environ and "TEST_WORKSPACE" in os.environ:
        return Path(os.environ["TEST_SRCDIR"]) / os.environ["TEST_WORKSPACE"]
    return Path(__file__).resolve().parent.parent


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--root", type=Path, default=default_root())
    args = parser.parse_args(argv)
    violations = scan(args.root)
    if violations:
        for line in violations:
            print(line, file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
