#!/usr/bin/env python3
# Copyright 2026 Nowledge
# SPDX-License-Identifier: Apache-2.0
"""Every generated root unit partition target must be run by somebody.

A `hawdb_unit_<partition>_tests` target that is not part of the
`hawdb_unit_fast_tests` suite (and so not of `//:hawdb_unit_tests`) runs only
if a CI job lists it explicitly. Require such a target to appear in
docs/TEST_INDEX.md on a line that names the CI context that runs it
(`ci/skein-...` or a `Prow ...` row), so no target is left without an owner (hawdb#2372).
"""
import pathlib
import re
import sys

root = pathlib.Path(sys.argv[1]) if len(sys.argv) > 1 else pathlib.Path(".")
build = (root / "BUILD.bazel").read_text()
index = (root / "docs" / "TEST_INDEX.md").read_text()

lists = re.findall(
    r'name = "hawdb_unit_%s_tests" % partition,.*?for partition in \[([^\]]*)\]',
    build,
    flags=re.S,
)
assert lists, "root unit partition comprehensions not found in BUILD.bazel"
partitions = sorted({p for group in lists for p in re.findall(r'"([a-z_]+)"', group)})
suites = {
    name: re.findall(r'":([A-Za-z0-9_]+)"', body)
    for name, body in re.findall(
        r'test_suite\(\s*name = "([A-Za-z0-9_]+)",\s*tests = \[(.*?)\]', build, flags=re.S
    )
}
assert "hawdb_unit_fast_tests" in suites, "hawdb_unit_fast_tests suite not found"
in_suite, pending = set(), ["hawdb_unit_fast_tests"]
while pending:
    name = pending.pop()
    if name in in_suite:
        continue
    in_suite.add(name)
    pending.extend(suites.get(name, []))

missing = []
for partition in partitions:
    target = f"hawdb_unit_{partition}_tests"
    if target in in_suite:
        continue
    if not any(
        f"//:{target}" in line and ("ci/skein-" in line or "Prow" in line) for line in index.splitlines()
    ):
        missing.append(target)
if missing:
    sys.exit(
        "root unit targets outside hawdb_unit_fast_tests need a TEST_INDEX line "
        "naming the ci/skein-* context that runs them: " + ", ".join(missing)
    )
print(f"{len(partitions)} root unit partition targets are owned")
