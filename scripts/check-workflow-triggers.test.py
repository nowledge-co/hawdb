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

"""Regression tests for GitHub Actions workflow path and schedule triggers (#2292)."""

from pathlib import Path
import re
import unittest

REPO_ROOT = Path(__file__).resolve().parent.parent
WORKFLOWS_DIR = REPO_ROOT / ".github" / "workflows"


def parse_workflow_triggers(text: str) -> dict[str, dict[str, list[str]]]:
    """Parse top-level `on:` trigger `paths` and `schedule` crons without external YAML deps."""
    lines = text.splitlines()
    triggers: dict[str, dict[str, list[str]]] = {}
    in_on = False
    current_event: str | None = None
    in_paths = False

    for raw_line in lines:
        stripped = raw_line.strip()
        if not stripped or stripped.startswith("#"):
            continue
        indent = len(raw_line) - len(raw_line.lstrip(" "))

        if indent == 0:
            if stripped == "on:":
                in_on = True
                current_event = None
                in_paths = False
                continue
            if in_on:
                break
            continue

        if not in_on:
            continue

        if indent == 2 and stripped.endswith(":"):
            current_event = stripped[:-1].strip()
            triggers.setdefault(current_event, {"paths": [], "crons": []})
            in_paths = False
            continue

        if current_event is None:
            continue

        if indent == 4:
            if stripped == "paths:":
                in_paths = True
            elif current_event == "schedule" and stripped.startswith("- cron:"):
                cron = stripped.split(":", 1)[1].strip().strip('"').strip("'")
                triggers[current_event]["crons"].append(cron)
                in_paths = False
            else:
                in_paths = False
            continue

        if in_paths and indent >= 6 and stripped.startswith("- "):
            pattern = stripped[2:].strip()
            if "#" in pattern:
                pattern = pattern.split("#", 1)[0].strip()
            pattern = pattern.strip('"').strip("'")
            triggers[current_event]["paths"].append(pattern)

    return triggers


def github_glob_to_regex(pattern: str) -> re.Pattern[str]:
    """Compile a GitHub Actions `paths` glob pattern into a full-match regex."""
    out: list[str] = ["^"]
    i = 0
    n = len(pattern)
    while i < n:
        ch = pattern[i]
        if ch == "*":
            if i + 1 < n and pattern[i + 1] == "*":
                if i + 2 < n and pattern[i + 2] == "/":
                    out.append("(?:.*/)?")
                    i += 3
                else:
                    out.append(".*")
                    i += 2
            else:
                out.append("[^/]*")
                i += 1
        elif ch == "?":
            out.append("[^/]")
            i += 1
        else:
            out.append(re.escape(ch))
            i += 1
    out.append("$")
    return re.compile("".join(out))


def matches_any_path(patterns: list[str], changed_path: str) -> bool:
    """Return True if `changed_path` triggers a workflow with `patterns`."""
    return any(github_glob_to_regex(pattern).match(changed_path) for pattern in patterns)


def load_triggers(filename: str) -> dict[str, dict[str, list[str]]]:
    path = WORKFLOWS_DIR / filename
    return parse_workflow_triggers(path.read_text(encoding="utf-8"))


class WorkflowTriggerRegressionTests(unittest.TestCase):
    def test_github_glob_matcher_distinguishes_star_and_globstar(self) -> None:
        self.assertTrue(matches_any_path(["src/**"], "src/lib.rs"))
        self.assertTrue(matches_any_path(["src/**"], "src/api/database.rs"))
        self.assertFalse(matches_any_path(["src/**"], "docs/WASM.md"))
        self.assertTrue(matches_any_path(["*.bzl"], "windows_native_features.bzl"))
        self.assertFalse(matches_any_path(["*.bzl"], "crates/foo/rules.bzl"))
        self.assertTrue(matches_any_path(["Cargo.*"], "Cargo.toml"))
        self.assertTrue(matches_any_path(["Cargo.*"], "Cargo.lock"))
        self.assertFalse(matches_any_path(["Cargo.*"], "crates/core/Cargo.toml"))

    def test_required_pr_gates_trigger_on_engine_lockfile_and_bazel_changes(self) -> None:
        representative_changes = {
            "engine_root": "src/lib.rs",
            "engine_nested": "src/api/database.rs",
            "engine_crate": "crates/core/src/vector/kernel.rs",
            "engine_crate_manifest": "crates/qos/Cargo.toml",
            "engine_crate_build": "crates/storage/BUILD.bazel",
            "root_cargo_manifest": "Cargo.toml",
            "root_cargo_lockfile": "Cargo.lock",
            "toolchain": "rust-toolchain.toml",
            "cargo_config": ".cargo/config.toml",
            "bazel_root_build": "BUILD.bazel",
            "bazel_module": "MODULE.bazel",
            "bazel_rc": ".bazelrc",
            "bazel_version": ".bazelversion",
            "bazel_bzl": "windows_native_features.bzl",
            "ffi_boundary": "bindings/ffi/src/lib.rs",
        }
        pr_gated_workflows = [
            "node-bindings.yml",
            "swift-apple.yml",
            "native-bindings.yml",
        ]
        for workflow in pr_gated_workflows:
            triggers = load_triggers(workflow)
            pr_paths = triggers.get("pull_request", {}).get("paths", [])
            self.assertTrue(pr_paths, f"{workflow} missing pull_request.paths")
            for label, changed_path in representative_changes.items():
                self.assertTrue(
                    matches_any_path(pr_paths, changed_path),
                    f"{workflow} pull_request.paths lost PR coverage for {label} ({changed_path})",
                )

    def test_binding_specific_pr_triggers_remain_intact(self) -> None:
        node_paths = load_triggers("node-bindings.yml")["pull_request"]["paths"]
        for path in [
            "bindings/node/src/lib.rs",
            "bindings/bun/src/json.ts",
            "bindings/bun/src/platform.ts",
            "scripts/npm/stage.py",
            "scripts/native-release-mode.py",
        ]:
            self.assertTrue(
                matches_any_path(node_paths, path),
                f"node-bindings.yml missing PR trigger for {path}",
            )

        swift_paths = load_triggers("swift-apple.yml")["pull_request"]["paths"]
        for path in [
            "bindings/swift/Sources/HawDB/HawDB.swift",
            "Package.swift",
        ]:
            self.assertTrue(
                matches_any_path(swift_paths, path),
                f"swift-apple.yml missing PR trigger for {path}",
            )

    def test_mainline_cache_and_offpeak_schedules_remain_configured(self) -> None:
        ci_crons = load_triggers("ci.yml")["schedule"]["crons"]
        self.assertIn("37 18 * * 0", ci_crons)

        moonbit = load_triggers("moonbit-native.yml")
        self.assertIn("47 18 * * *", moonbit["schedule"]["crons"])
        for path in ["bindings/moonbit/native/src/lib.rs", "Cargo.toml", "Cargo.lock"]:
            self.assertTrue(matches_any_path(moonbit["push"]["paths"], path))

        native_push_paths = load_triggers("native-bindings.yml")["push"]["paths"]
        for path in ["Cargo.toml", "Cargo.lock", "MODULE.bazel", "BUILD.bazel", "rust-toolchain.toml"]:
            self.assertTrue(matches_any_path(native_push_paths, path))

        cache_main = load_triggers("native-cache-main.yml")
        self.assertIn("workflow_dispatch", cache_main)
        for path in ["bindings/ffi/src/lib.rs", "Cargo.toml", "Cargo.lock", "MODULE.bazel", "rust-toolchain.toml"]:
            self.assertTrue(matches_any_path(cache_main["push"]["paths"], path))


if __name__ == "__main__":
    unittest.main()
