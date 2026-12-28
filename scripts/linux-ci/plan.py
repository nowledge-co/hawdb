# Copyright 2026 Nowledge
# SPDX-License-Identifier: Apache-2.0

"""Select Linux jobs from the checked-out merge or push, without API pagination."""

import json
import os
import re
import subprocess

TESTS = [
    "root", "analytics-dense", "checkpoint-growing-table", "checkpoint-large-commit",
    "checkpoint-controls", "checkpoint-lifecycle", "crates", "search",
]
SCHEDULE = {
    "17 2 * * 6": "supply",
    "17 3 * * 6": "asan",
    "17 4 * * 6": "soak",
    "23 19 * * *": "daily",
    "17 17 * * *": "perf",
}
SUPPLY = r"(^|/)(Cargo\.(toml|lock)|deny\.toml)$|^(rust-toolchain\.toml$|\.cargo/|\.github/workflows/scheduled-quality\.yml$)"
CRASH = r"(^|/)(BUILD(\.bazel)?|Cargo\.(toml|lock)|[^/]+\.(rs|bzl))$|^(MODULE\.bazel(\.lock)?|rust-toolchain\.toml|\.bazelrc|\.bazelversion|\.cargo/)"
LINT = r"(^|/)(Cargo\.(toml|lock)|[^/]+\.rs)$|^(rust-toolchain\.toml|rustfmt\.toml|clippy\.toml|\.clippy\.toml)$|^\.cargo/|^scripts/(nowledge-previous-wrapper-preflight|check-storage-tla)\.sh$"
TLA = r"^(docs/tla/|third_party/rules_tla/|scripts/check-storage-tla(\.test)?\.sh$|MODULE\.bazel(\.lock)?$)"


def select(event, paths, schedule="", manual="all"):
    if event == "schedule":
        return [SCHEDULE[schedule]]
    if event == "workflow_dispatch" and manual != "all":
        if manual not in SCHEDULE.values():
            raise ValueError(manual)
        return [manual]
    # A missing push base (multi-commit push, shallow clone or force push)
    # must expand the selection. Include both paths of renames in the diff.
    full = paths is None or any(
        p.startswith(("scripts/linux-ci/", ".github/workflows/linux-ci.", ".github/workflows/ci.yml"))
        for p in paths
    )

    def changed(pattern):
        return full or any(re.search(pattern, p) for p in paths)

    jobs = ["build", *TESTS]
    if changed(SUPPLY):
        jobs.append("supply")
    if changed(CRASH):
        jobs.append("crash")
    if event in ("push", "workflow_dispatch") or changed(TLA):
        jobs.append("tla")
    if event in ("push", "workflow_dispatch") and changed(LINT):
        jobs.append("lint")
    return jobs


if __name__ == "__main__":
    event = os.environ["GITHUB_EVENT_NAME"]
    paths = None
    if event in ("pull_request", "push"):
        base = "HEAD^1" if event == "pull_request" else os.environ["BEFORE"]
        diff = subprocess.run(
            ["git", "diff", "--no-renames", "--name-only", "-z", base, "HEAD", "--"],
            stdout=subprocess.PIPE, check=False,
        )
        if diff.returncode == 0:
            paths = [os.fsdecode(p) for p in diff.stdout.split(b"\0") if p]
    jobs = select(event, paths, os.environ["CRON"], os.environ["MANUAL"] or "all")
    print("jobs=" + json.dumps(jobs))
