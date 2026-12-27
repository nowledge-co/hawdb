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

"""Verify transitive storage-neutral crate isolation in both Cargo and Bazel.

Checks that storage-neutral crates (`hawdb-storage-contracts`,
`hawdb-storage-codec`, `hawdb-explain`, `hawdb-plan-cypher`, and
`hawdb-executor`) do not transitively pull in the embedded filesystem storage
engine (`hawdb-storage`) — and that pure contract, codec, and explain/plan
crates also do not pull in `hawdb-executor` — in either the resolved Cargo
dependency graph (`Cargo.lock`) or the Bazel `rust_library` target graph
(`crates/*/BUILD.bazel`).
"""

from __future__ import annotations

from collections import deque
import os
from pathlib import Path
import re
import sys

CARGO_FORBIDDEN_TRANSITIVE: dict[str, tuple[str, ...]] = {
    "hawdb-storage-contracts": (
        "hawdb-storage",
        "hawdb-executor",
        "fs2",
        "memmap2",
        "zstd",
        "rayon",
    ),
    "hawdb-storage-codec": (
        "hawdb-storage",
        "hawdb-executor",
        "fs2",
        "memmap2",
        "zstd",
        "rayon",
    ),
    "hawdb-explain": (
        "hawdb-storage",
        "hawdb-executor",
        "fs2",
        "memmap2",
        "zstd",
        "rayon",
    ),
    "hawdb-plan-cypher": (
        "hawdb-storage",
        "hawdb-executor",
    ),
    "hawdb-executor": (
        "hawdb-storage",
        "memmap2",
        "zstd",
    ),
}

BAZEL_FORBIDDEN_TRANSITIVE: dict[str, tuple[str, ...]] = {
    "//crates/storage-contracts:hawdb_storage_contracts": (
        "//crates/storage:hawdb_storage",
        "//crates/executor:hawdb_executor",
    ),
    "//crates/storage-codec:hawdb_storage_codec": (
        "//crates/storage:hawdb_storage",
        "//crates/executor:hawdb_executor",
    ),
    "//crates/explain:hawdb_explain": (
        "//crates/storage:hawdb_storage",
        "//crates/executor:hawdb_executor",
    ),
    "//crates/plan-cypher:hawdb_plan_cypher": (
        "//crates/storage:hawdb_storage",
        "//crates/executor:hawdb_executor",
    ),
    "//crates/executor:hawdb_executor": (
        "//crates/storage:hawdb_storage",
    ),
}

_STRING_LITERAL_RE = re.compile(r'"([^"]+)"')
_NAME_ATTR_RE = re.compile(r'\bname\s*=\s*"([^"]+)"')
_DEPS_ATTR_RE = re.compile(r"\bdeps\s*=")


def default_workspace_root() -> Path:
    test_srcdir = os.environ.get("TEST_SRCDIR")
    test_workspace = os.environ.get("TEST_WORKSPACE")
    if test_srcdir and test_workspace:
        return Path(test_srcdir) / test_workspace
    return Path(__file__).resolve().parent.parent


def parse_cargo_lock_graph(lock_text: str) -> dict[str, set[str]]:
    """Parse package -> direct dependency package names from Cargo.lock."""
    graph: dict[str, set[str]] = {}
    current_name: str | None = None
    in_deps = False

    for raw_line in lock_text.splitlines():
        line = raw_line.strip()
        if line == "[[package]]":
            current_name = None
            in_deps = False
            continue
        if line.startswith("[") and line != "[[package]]":
            in_deps = False
            continue
        if current_name is None and line.startswith("name = "):
            match = _STRING_LITERAL_RE.search(line)
            if match:
                current_name = match.group(1)
                graph.setdefault(current_name, set())
            continue
        if current_name is None:
            continue
        if line.startswith("dependencies = ["):
            in_deps = True
            for match in _STRING_LITERAL_RE.finditer(line):
                dep_name = match.group(1).split()[0]
                graph[current_name].add(dep_name)
            if "]" in line:
                in_deps = False
            continue
        if in_deps:
            for match in _STRING_LITERAL_RE.finditer(line):
                dep_name = match.group(1).split()[0]
                graph[current_name].add(dep_name)
            if "]" in line:
                in_deps = False

    return graph


def _extract_balanced_call(text: str, open_paren_idx: int) -> tuple[str, int]:
    depth = 0
    in_string = False
    escaped = False
    for idx in range(open_paren_idx, len(text)):
        ch = text[idx]
        if in_string:
            if escaped:
                escaped = False
            elif ch == "\\":
                escaped = True
            elif ch == '"':
                in_string = False
            continue
        if ch == '"':
            in_string = True
        elif ch == "#":
            # Skip comments to end of line.
            nl = text.find("\n", idx)
            if nl == -1:
                break
            continue
        elif ch == "(":
            depth += 1
        elif ch == ")":
            depth -= 1
            if depth == 0:
                return text[open_paren_idx + 1 : idx], idx
    return text[open_paren_idx + 1 :], len(text) - 1


def _strip_starlark_comments(text: str) -> str:
    cleaned_lines: list[str] = []
    for line in text.splitlines():
        in_string = False
        escaped = False
        cut = len(line)
        for idx, ch in enumerate(line):
            if in_string:
                if escaped:
                    escaped = False
                elif ch == "\\":
                    escaped = True
                elif ch == '"':
                    in_string = False
            else:
                if ch == '"':
                    in_string = True
                elif ch == "#":
                    cut = idx
                    break
        cleaned_lines.append(line[:cut])
    return "\n".join(cleaned_lines)


def _normalize_bazel_label(package: str, label: str) -> str | None:
    if label.startswith(":"):
        return f"//{package}{label}"
    if label.startswith("//"):
        if ":" in label:
            return label
        pkg_leaf = label.rsplit("/", 1)[-1]
        return f"{label}:{pkg_leaf}"
    return None


def _extract_deps_labels(body: str, package: str) -> set[str]:
    deps: set[str] = set()
    match = _DEPS_ATTR_RE.search(body)
    if not match:
        return deps
    idx = match.end()
    # Read expression until top-level comma or end of rule body.
    depth_paren = 0
    depth_bracket = 0
    in_string = False
    escaped = False
    end = len(body)
    for pos in range(idx, len(body)):
        ch = body[pos]
        if in_string:
            if escaped:
                escaped = False
            elif ch == "\\":
                escaped = True
            elif ch == '"':
                in_string = False
            continue
        if ch == '"':
            in_string = True
        elif ch == "(":
            depth_paren += 1
        elif ch == ")":
            depth_paren -= 1
        elif ch == "[":
            depth_bracket += 1
        elif ch == "]":
            depth_bracket -= 1
        elif ch == "," and depth_paren == 0 and depth_bracket == 0:
            end = pos
            break
    expr = body[idx:end]
    for lit in _STRING_LITERAL_RE.finditer(expr):
        normalized = _normalize_bazel_label(package, lit.group(1))
        if normalized is not None:
            deps.add(normalized)
    return deps


def parse_bazel_rust_library_graph(workspace_root: Path) -> dict[str, set[str]]:
    """Parse `rust_library` label -> workspace dependency labels across crates/*/BUILD.bazel."""
    graph: dict[str, set[str]] = {}
    crates_dir = workspace_root / "crates"
    if not crates_dir.is_dir():
        return graph

    for build_file in sorted(crates_dir.glob("*/BUILD.bazel")):
        package = build_file.parent.relative_to(workspace_root).as_posix()
        text = _strip_starlark_comments(build_file.read_text(encoding="utf-8"))
        for match in re.finditer(r"\brust_library\s*\(", text):
            open_paren = match.end() - 1
            body, _ = _extract_balanced_call(text, open_paren)
            name_match = _NAME_ATTR_RE.search(body)
            if not name_match:
                continue
            target = f"//{package}:{name_match.group(1)}"
            graph[target] = _extract_deps_labels(body, package)

    return graph


def find_shortest_path(
    graph: dict[str, set[str]], start: str, forbidden: set[str]
) -> list[str] | None:
    queue: deque[list[str]] = deque([[start]])
    visited: set[str] = {start}
    while queue:
        path = queue.popleft()
        node = path[-1]
        for neighbor in sorted(graph.get(node, ())):
            if neighbor in forbidden:
                return [*path, neighbor]
            if neighbor not in visited:
                visited.add(neighbor)
                queue.append([*path, neighbor])
    return None


def check_workspace(workspace_root: Path) -> list[str]:
    errors: list[str] = []

    lock_path = workspace_root / "Cargo.lock"
    if not lock_path.is_file():
        errors.append(f"Cargo: missing Cargo.lock at {lock_path}")
    else:
        cargo_graph = parse_cargo_lock_graph(lock_path.read_text(encoding="utf-8"))
        for root_pkg, forbidden in CARGO_FORBIDDEN_TRANSITIVE.items():
            if root_pkg not in cargo_graph:
                errors.append(f"Cargo: expected workspace package `{root_pkg}` in Cargo.lock")
                continue
            path = find_shortest_path(cargo_graph, root_pkg, set(forbidden))
            if path is not None:
                errors.append(
                    f"Cargo: forbidden transitive dependency from `{root_pkg}`: "
                    + " -> ".join(path)
                )

    bazel_graph = parse_bazel_rust_library_graph(workspace_root)
    for root_target, forbidden in BAZEL_FORBIDDEN_TRANSITIVE.items():
        if root_target not in bazel_graph:
            errors.append(f"Bazel: expected rust_library target `{root_target}`")
            continue
        path = find_shortest_path(bazel_graph, root_target, set(forbidden))
        if path is not None:
            errors.append(
                f"Bazel: forbidden transitive dependency from `{root_target}`: "
                + " -> ".join(path)
            )

    return errors


def main(argv: list[str]) -> int:
    if len(argv) > 2:
        print(f"usage: {argv[0]} [workspace-root]", file=sys.stderr)
        return 2
    workspace_root = Path(argv[1]) if len(argv) == 2 else default_workspace_root()
    errors = check_workspace(workspace_root)
    if errors:
        for err in errors:
            print(err, file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main(sys.argv))
