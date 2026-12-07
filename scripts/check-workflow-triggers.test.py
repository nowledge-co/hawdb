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
NATIVE_BAZEL_ACTION = REPO_ROOT / ".github" / "actions" / "native-bazel" / "action.yml"


def parse_workflow_triggers(text: str) -> dict[str, dict[str, list[str]]]:
    """Parse top-level `on:` trigger `branches`, `paths`, and `schedule` crons without external YAML deps."""
    lines = text.splitlines()
    triggers: dict[str, dict[str, list[str]]] = {}
    in_on = False
    current_event: str | None = None
    active_list: str | None = None

    for raw_line in lines:
        stripped = raw_line.strip()
        if not stripped or stripped.startswith("#"):
            continue
        indent = len(raw_line) - len(raw_line.lstrip(" "))

        if indent == 0:
            if stripped == "on:":
                in_on = True
                current_event = None
                active_list = None
                continue
            if in_on:
                break
            continue

        if not in_on:
            continue

        if indent == 2 and stripped.endswith(":"):
            current_event = stripped[:-1].strip()
            triggers.setdefault(current_event, {"branches": [], "paths": [], "crons": []})
            active_list = None
            continue

        if current_event is None:
            continue

        if indent == 4:
            if stripped == "paths:":
                active_list = "paths"
            elif stripped == "branches:":
                active_list = "branches"
            elif stripped.startswith("branches:"):
                raw_branches = stripped.split(":", 1)[1].strip()
                if raw_branches.startswith("[") and raw_branches.endswith("]"):
                    for item in raw_branches[1:-1].split(","):
                        branch = item.strip().strip('"').strip("'")
                        if branch:
                            triggers[current_event]["branches"].append(branch)
                active_list = None
            elif current_event == "schedule" and stripped.startswith("- cron:"):
                cron = stripped.split(":", 1)[1].strip().strip('"').strip("'")
                triggers[current_event]["crons"].append(cron)
                active_list = None
            else:
                active_list = None
            continue

        if active_list in ("paths", "branches") and indent >= 6 and stripped.startswith("- "):
            item = stripped[2:].strip()
            if "#" in item:
                item = item.split("#", 1)[0].strip()
            item = item.strip('"').strip("'")
            triggers[current_event][active_list].append(item)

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

    def test_moonbit_native_retains_source_bound_mainline_engine_coverage(self) -> None:
        moonbit = load_triggers("moonbit-native.yml")
        self.assertEqual(moonbit["push"]["branches"], ["main"])
        for path in [
            "src/lib.rs",
            "src/api/database.rs",
            "crates/core/src/vector/kernel.rs",
            "bindings/moonbit/native/src/lib.rs",
            "Cargo.toml",
            "Cargo.lock",
        ]:
            self.assertTrue(
                matches_any_path(moonbit["push"]["paths"], path),
                f"moonbit-native.yml push.paths lost source-bound coverage for {path}",
            )

    def test_native_cache_main_triggers_match_gcs_cache_write_policy(self) -> None:
        cache_main = load_triggers("native-cache-main.yml")
        self.assertEqual(
            set(cache_main.keys()),
            {"push"},
            "native-cache-main.yml must only trigger on push because GCS cache writes are restricted to push on refs/heads/main",
        )
        self.assertEqual(cache_main["push"]["branches"], ["main"])
        for path in [
            "bindings/ffi/src/lib.rs",
            "Cargo.toml",
            "Cargo.lock",
            "MODULE.bazel",
            "rust-toolchain.toml",
        ]:
            self.assertTrue(matches_any_path(cache_main["push"]["paths"], path))

        action_text = NATIVE_BAZEL_ACTION.read_text(encoding="utf-8")
        cache_write_matches = re.findall(
            r"CACHE_WRITE:\s*\$\{\{\s*github\.event_name == 'push' && github\.ref == 'refs/heads/main'\s*\}\}",
            action_text,
        )
        self.assertGreaterEqual(
            len(cache_write_matches),
            2,
            "native-bazel action must gate both the write probe and remote_upload_local_results on push to refs/heads/main",
        )
        self.assertIn(
            'build --remote_upload_local_results={os.environ["CACHE_WRITE"]}',
            action_text,
        )

    def test_mainline_cache_and_offpeak_schedules_remain_configured(self) -> None:
        ci_crons = load_triggers("ci.yml")["schedule"]["crons"]
        self.assertIn("37 18 * * 0", ci_crons)

        native_push_paths = load_triggers("native-bindings.yml")["push"]["paths"]
        for path in ["Cargo.toml", "Cargo.lock", "MODULE.bazel", "BUILD.bazel", "rust-toolchain.toml"]:
            self.assertTrue(matches_any_path(native_push_paths, path))


if __name__ == "__main__":
    unittest.main()
