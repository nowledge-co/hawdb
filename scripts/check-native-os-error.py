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

"""Refuse new production reads of `io::Error::raw_os_error()` (#2220).

The storage file layer labels every refused operation (permission denied,
read-only filesystem, Windows sharing or lock violation) with the path it
addressed (`hawdb_core::error::with_permission_denied_path`). The label keeps
the error kind but hides the native code: `raw_os_error()` returns `None`.
Code that branches on a native code must read it with
`hawdb_core::error::native_os_error`, or it silently stops matching (#2054
broke the Windows `ERROR_ACCESS_DENIED` manifest retry this way).

This scans production Rust sources (test files and `#[cfg(test)]` items are
skipped) for `.raw_os_error()`. Each remaining call is listed in `ALLOWLIST`
with the reason it never sees a labelled error.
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

CALL = re.compile(r"\.\s*raw_os_error\s*\(\s*\)")
# `#[cfg(all(test, ...))]` only compiles under test, like `#[cfg(test)]`.
CFG_ALL_TEST = re.compile(r"#\[cfg\(all\(\s*test\s*,[^\]\n]*\)\]")


def production_text(source):
    return _SCAN.production_text(CFG_ALL_TEST.sub("#[cfg(test)]", source))

# (path, stripped source line) -> (expected number of such calls, why that
# call never sees a labelled error). The count catches a second, identical
# call added to the same file.
ALLOWLIST = {
    (
        "crates/core/src/error.rs",
        "if let Some(reason) = error.raw_os_error().and_then(Self::of_windows_code) {",
    ): (
        1,
        "StoragePermissionReason::of classifies an unlabelled error; "
        "find_permission_denied unwraps the label before calling it",
    ),
    (
        "crates/core/src/error.rs",
        "if let Some(code) = error.raw_os_error() {",
    ): (
        1,
        "native_os_error itself: the unlabelled fast path before it looks through the label",
    ),
    (
        "crates/core/src/error.rs",
        "if let Some(code) = error.raw_os_error()",
    ): (
        1,
        "file_descriptor_error: OS descriptor limits (EMFILE/ENFILE, Windows 4) are not "
        "refusals, so the file layer never labels them",
    ),
    (
        "crates/storage/src/file_descriptors/os_limit.rs",
        "let current = read().map_err(|error| rejected(None, requested, error.raw_os_error()))?;",
    ): (
        1,
        "getrlimit result: OS limit call, not a file-layer operation",
    ),
    (
        "crates/storage/src/file_descriptors/os_limit.rs",
        "os_code: error.raw_os_error(),",
    ): (
        1,
        "setrlimit result: OS limit call, not a file-layer operation",
    ),
    (
        "crates/storage/src/file_io/source_directory/unix.rs",
        "return if error.raw_os_error() == Some(0) {",
    ): (
        1,
        "io::Error::last_os_error() straight after readdir: never labelled",
    ),
    (
        "crates/storage/src/file_io/source_directory/windows.rs",
        "error.raw_os_error()",
    ): (
        1,
        "cfg(test) diagnostic print of a native cursor error before it is returned unlabelled",
    ),
}


def calls_in(source):
    """(line number, stripped line) of each production `.raw_os_error()`."""
    text = production_text(source)
    structure = _SCAN.mask(text)
    lines = text.split("\n")
    found = []
    for match in CALL.finditer(structure):
        line = text.count("\n", 0, match.start()) + 1
        found.append((line, lines[line - 1].strip()))
    return found


def violations_in(relative, source):
    found = []
    seen = {}
    for line, stripped in calls_in(source):
        key = (relative, stripped)
        seen[key] = seen.get(key, 0) + 1
        allowed = ALLOWLIST.get(key, (0, ""))[0]
        if seen[key] > allowed:
            found.append(f"{relative}:{line}: {stripped}")
    return found


def used_allowlist(root):
    used = {}
    for _, relative, source in production_sources(root):
        for _, stripped in calls_in(source):
            key = (relative, stripped)
            used[key] = used.get(key, 0) + 1
    return used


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
    found = []
    for _, relative, source in production_sources(root):
        found.extend(violations_in(relative, source))
    used = used_allowlist(root)
    for (path, line), (count, _) in sorted(ALLOWLIST.items()):
        if used.get((path, line), 0) < count:
            found.append(f"{path}: stale allowlist entry: {line}")
    return found


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    root = Path(__file__).resolve().parent.parent
    if "TEST_SRCDIR" in os.environ:
        root = Path(os.environ["TEST_SRCDIR"]) / os.environ["TEST_WORKSPACE"]
    parser.add_argument("--root", type=Path, default=root)
    arguments = parser.parse_args()
    found = scan(arguments.root)
    for violation in found:
        print(violation, file=sys.stderr)
    if found:
        print(
            "read native OS codes with hawdb_core::error::native_os_error: the file "
            "layer's path label hides them from raw_os_error() (#2220); if the error "
            "can never be labelled, add an ALLOWLIST entry with the reason",
            file=sys.stderr,
        )
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
