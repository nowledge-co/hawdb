# Copyright 2026 Nowledge
# SPDX-License-Identifier: Apache-2.0

import os
import subprocess
import tempfile
import unittest
from pathlib import Path

from plan import select

ROOT = Path(__file__).resolve().parents[2]
BASE = {
    "build", "root", "analytics-dense", "crates", "search",
    "checkpoint-growing-table", "checkpoint-large-commit",
    "checkpoint-controls", "checkpoint-lifecycle",
}


class LinuxCI(unittest.TestCase):
    def test_selection(self):
        for path, extra in [
            ("README.md", set()),
            ("crates/storage/src/lib.rs", {"crash"}),
            ("docs/tla/HawDBBranchLifecycle.tla", {"tla"}),
            ("scripts/check-storage-tla.sh", {"tla"}),
            ("third_party/rules_tla/defs.bzl", {"crash", "tla"}),
            ("bindings/python/Cargo.lock", {"crash", "supply"}),
            ("deny.toml", {"supply"}),
            ("scripts/linux-ci/run.sh", {"crash", "supply", "tla"}),
        ]:
            self.assertCountEqual(select("pull_request", [path]), BASE | extra)
        self.assertCountEqual(select("push", ["README.md"]), BASE | {"tla"})
        self.assertCountEqual(select("push", None), BASE | {"tla", "lint", "crash", "supply"})
        self.assertCountEqual(select("merge_group", None), BASE | {"crash", "supply", "tla"})

    def test_schedule(self):
        workflow = (ROOT / ".github/workflows/linux-ci.yml").read_text()
        for cron, lane in [
            ("17 2 * * 6", "supply"), ("17 3 * * 6", "asan"),
            ("17 4 * * 6", "soak"), ("23 19 * * *", "daily"),
            ("17 17 * * *", "perf"),
        ]:
            self.assertIn(f"cron: '{cron}'", workflow)
            self.assertEqual(select("schedule", None, cron), [lane])
            self.assertEqual(select("workflow_dispatch", None, manual=lane), [lane])
        with self.assertRaises(ValueError):
            select("workflow_dispatch", None, manual="unknown")

    def test_daily_failure_does_not_skip_later_campaigns(self):
        with tempfile.TemporaryDirectory() as tmp:
            make = Path(tmp) / "make"
            make.write_text('#!/bin/sh\necho "$@"\ntest "$1" != fuzz-storage\n')
            make.chmod(0o755)
            result = subprocess.run(
                ["scripts/linux-ci/run.sh", "daily"], cwd=ROOT, capture_output=True,
                env={**os.environ, "ARTIFACTS": tmp, "PATH": tmp + ":" + os.environ["PATH"]},
                check=False,
            )
            self.assertEqual(result.returncode, 1, result.stderr)
            for name in "optimizer storage append parser wal-tail durability mvcc".split():
                output = Path(tmp) / "fuzz" / name
                self.assertEqual((output / "exit-code.txt").read_text().strip(),
                                 "1" if name == "storage" else "0")
                self.assertIn("FUZZ_CASES=128 FUZZ_STEPS=256", (output / "command.log").read_text())


if __name__ == "__main__":
    unittest.main()
