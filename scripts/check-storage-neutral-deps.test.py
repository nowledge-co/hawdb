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

"""Positive and negative controls for check-storage-neutral-deps.py."""

from __future__ import annotations

import importlib.util
import os
from pathlib import Path
import tempfile
import unittest


SCRIPT = Path(__file__).with_name("check-storage-neutral-deps.py")
if not SCRIPT.exists():
    SCRIPT = (
        Path(os.environ["TEST_SRCDIR"])
        / os.environ["TEST_WORKSPACE"]
        / "scripts/check-storage-neutral-deps.py"
    )
SPEC = importlib.util.spec_from_file_location("storage_neutral_deps", SCRIPT)
CHECK = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(CHECK)


def _write_clean_fixture(root: Path) -> None:
    (root / "Cargo.lock").write_text(
        """version = 4

[[package]]
name = "hawdb-core"
version = "0.45.0"

[[package]]
name = "hawdb-integrity"
version = "0.45.0"

[[package]]
name = "hawdb-storage-contracts"
version = "0.45.0"
dependencies = [
 "hawdb-core",
 "hawdb-integrity",
]

[[package]]
name = "hawdb-storage-codec"
version = "0.45.0"
dependencies = [
 "hawdb-core",
 "hawdb-integrity",
 "hawdb-storage-contracts",
]

[[package]]
name = "hawdb-plan-cypher"
version = "0.45.0"
dependencies = [
 "hawdb-core",
]

[[package]]
name = "hawdb-explain"
version = "0.45.0"
dependencies = [
 "hawdb-core",
 "hawdb-plan-cypher",
 "hawdb-storage-contracts",
]

[[package]]
name = "hawdb-storage"
version = "0.45.0"
dependencies = [
 "hawdb-core",
 "hawdb-storage-contracts",
]

[[package]]
name = "hawdb-executor"
version = "0.45.0"
dependencies = [
 "hawdb-plan-cypher",
 "hawdb-storage-contracts",
]
""",
        encoding="utf-8",
    )

    bazel_files = {
        "crates/storage-contracts/BUILD.bazel": """
rust_library(
    name = "hawdb_storage_contracts",
    deps = all_crate_deps(normal = True) + [
        "//crates/core:hawdb_core",
        "//crates/integrity:hawdb_integrity",
    ],
)
""",
        "crates/storage-codec/BUILD.bazel": """
rust_library(
    name = "hawdb_storage_codec",
    deps = all_crate_deps(normal = True) + [
        "//crates/core:hawdb_core",
        "//crates/integrity:hawdb_integrity",
        "//crates/storage-contracts:hawdb_storage_contracts",
    ],
)
""",
        "crates/plan-cypher/BUILD.bazel": """
rust_library(
    name = "hawdb_plan_cypher",
    deps = [
        "//crates/core:hawdb_core",
    ],
)
""",
        "crates/explain/BUILD.bazel": """
rust_library(
    name = "hawdb_explain",
    deps = [
        "//crates/core:hawdb_core",
        "//crates/plan-cypher:hawdb_plan_cypher",
        "//crates/storage-contracts:hawdb_storage_contracts",
    ],
)
""",
        "crates/storage/BUILD.bazel": """
rust_library(
    name = "hawdb_storage",
    deps = [
        "//crates/storage-contracts:hawdb_storage_contracts",
    ],
)
""",
        "crates/executor/BUILD.bazel": """
rust_library(
    name = "hawdb_executor",
    deps = [
        "//crates/plan-cypher:hawdb_plan_cypher",
        "//crates/storage-contracts:hawdb_storage_contracts",
    ],
)
""",
    }
    for rel_path, content in bazel_files.items():
        full = root / rel_path
        full.parent.mkdir(parents=True, exist_ok=True)
        full.write_text(content, encoding="utf-8")


class StorageNeutralDepsTest(unittest.TestCase):
    def setUp(self) -> None:
        self.tmpdir = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmpdir.cleanup)
        self.root = Path(self.tmpdir.name)
        _write_clean_fixture(self.root)

    def test_clean_workspace_passes(self) -> None:
        self.assertEqual(CHECK.check_workspace(self.root), [])

    def test_detects_cargo_transitive_explain_executor_storage_path(self) -> None:
        lock = (self.root / "Cargo.lock").read_text(encoding="utf-8")
        lock = lock.replace(
            'name = "hawdb-explain"\nversion = "0.45.0"\ndependencies = [\n "hawdb-core",\n "hawdb-plan-cypher",\n "hawdb-storage-contracts",\n]',
            'name = "hawdb-explain"\nversion = "0.45.0"\ndependencies = [\n "hawdb-core",\n "hawdb-plan-cypher",\n "hawdb-executor",\n "hawdb-storage-contracts",\n]',
            1,
        )
        (self.root / "Cargo.lock").write_text(lock, encoding="utf-8")

        errors = CHECK.check_workspace(self.root)
        self.assertTrue(
            any("Cargo: forbidden transitive dependency from `hawdb-explain`: hawdb-explain -> hawdb-executor" in e for e in errors),
            errors,
        )

    def test_detects_bazel_transitive_explain_executor_storage_path(self) -> None:
        explain_build = self.root / "crates/explain/BUILD.bazel"
        explain_build.write_text(
            """
rust_library(
    name = "hawdb_explain",
    deps = [
        "//crates/core:hawdb_core",
        "//crates/executor:hawdb_executor",
        "//crates/plan-cypher:hawdb_plan_cypher",
        "//crates/storage-contracts:hawdb_storage_contracts",
    ],
)
""",
            encoding="utf-8",
        )

        errors = CHECK.check_workspace(self.root)
        self.assertTrue(
            any(
                "Bazel: forbidden transitive dependency from `//crates/explain:hawdb_explain`: //crates/explain:hawdb_explain -> //crates/executor:hawdb_executor"
                in e
                for e in errors
            ),
            errors,
        )

    def test_detects_indirect_two_hop_cargo_and_bazel_storage_leak(self) -> None:
        lock = (self.root / "Cargo.lock").read_text(encoding="utf-8")
        lock = lock.replace(
            'name = "hawdb-plan-cypher"\nversion = "0.45.0"\ndependencies = [\n "hawdb-core",\n]',
            'name = "hawdb-plan-cypher"\nversion = "0.45.0"\ndependencies = [\n "hawdb-core",\n "hawdb-storage",\n]',
        )
        (self.root / "Cargo.lock").write_text(lock, encoding="utf-8")

        plan_build = self.root / "crates/plan-cypher/BUILD.bazel"
        plan_build.write_text(
            """
rust_library(
    name = "hawdb_plan_cypher",
    deps = [
        "//crates/core:hawdb_core",
        "//crates/storage:hawdb_storage",
    ],
)
""",
            encoding="utf-8",
        )

        errors = CHECK.check_workspace(self.root)
        self.assertTrue(
            any(
                "hawdb-explain -> hawdb-plan-cypher -> hawdb-storage" in e
                for e in errors
            ),
            errors,
        )
        self.assertTrue(
            any(
                "//crates/explain:hawdb_explain -> //crates/plan-cypher:hawdb_plan_cypher -> //crates/storage:hawdb_storage"
                in e
                for e in errors
            ),
            errors,
        )

    def test_detects_executor_storage_leak_in_cargo_and_bazel(self) -> None:
        lock = (self.root / "Cargo.lock").read_text(encoding="utf-8")
        lock = lock.replace(
            'name = "hawdb-executor"\nversion = "0.45.0"\ndependencies = [\n "hawdb-plan-cypher",\n "hawdb-storage-contracts",\n]',
            'name = "hawdb-executor"\nversion = "0.45.0"\ndependencies = [\n "hawdb-plan-cypher",\n "hawdb-storage",\n "hawdb-storage-contracts",\n]',
        )
        (self.root / "Cargo.lock").write_text(lock, encoding="utf-8")

        exec_build = self.root / "crates/executor/BUILD.bazel"
        exec_build.write_text(
            """
rust_library(
    name = "hawdb_executor",
    deps = [
        "//crates/plan-cypher:hawdb_plan_cypher",
        "//crates/storage:hawdb_storage",
        "//crates/storage-contracts:hawdb_storage_contracts",
    ],
)
""",
            encoding="utf-8",
        )

        errors = CHECK.check_workspace(self.root)
        self.assertTrue(
            any(
                "Cargo: forbidden transitive dependency from `hawdb-executor`: hawdb-executor -> hawdb-storage"
                in e
                for e in errors
            ),
            errors,
        )
        self.assertTrue(
            any(
                "Bazel: forbidden transitive dependency from `//crates/executor:hawdb_executor`: //crates/executor:hawdb_executor -> //crates/storage:hawdb_storage"
                in e
                for e in errors
            ),
            errors,
        )

    def test_detects_storage_codec_storage_leak_in_cargo_and_bazel(self) -> None:
        lock = (self.root / "Cargo.lock").read_text(encoding="utf-8")
        lock = lock.replace(
            'name = "hawdb-storage-codec"\nversion = "0.45.0"\ndependencies = [\n "hawdb-core",\n "hawdb-integrity",\n "hawdb-storage-contracts",\n]',
            'name = "hawdb-storage-codec"\nversion = "0.45.0"\ndependencies = [\n "hawdb-core",\n "hawdb-integrity",\n "hawdb-storage",\n "hawdb-storage-contracts",\n]',
        )
        (self.root / "Cargo.lock").write_text(lock, encoding="utf-8")

        codec_build = self.root / "crates/storage-codec/BUILD.bazel"
        codec_build.write_text(
            """
rust_library(
    name = "hawdb_storage_codec",
    deps = [
        "//crates/core:hawdb_core",
        "//crates/integrity:hawdb_integrity",
        "//crates/storage:hawdb_storage",
        "//crates/storage-contracts:hawdb_storage_contracts",
    ],
)
""",
            encoding="utf-8",
        )

        errors = CHECK.check_workspace(self.root)
        self.assertTrue(
            any(
                "Cargo: forbidden transitive dependency from `hawdb-storage-codec`: hawdb-storage-codec -> hawdb-storage"
                in e
                for e in errors
            ),
            errors,
        )
        self.assertTrue(
            any(
                "Bazel: forbidden transitive dependency from `//crates/storage-codec:hawdb_storage_codec`: //crates/storage-codec:hawdb_storage_codec -> //crates/storage:hawdb_storage"
                in e
                for e in errors
            ),
            errors,
        )


if __name__ == "__main__":
    unittest.main()
