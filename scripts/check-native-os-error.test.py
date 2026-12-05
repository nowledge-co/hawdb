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

"""Negative and positive controls for the native OS error source scan."""

import importlib.util
import os
from pathlib import Path
import tempfile
import unittest


SCRIPT = Path(__file__).with_name("check-native-os-error.py")
if not SCRIPT.exists():
    SCRIPT = (
        Path(os.environ["TEST_SRCDIR"])
        / os.environ["TEST_WORKSPACE"]
        / "scripts/check-native-os-error.py"
    )
SPEC = importlib.util.spec_from_file_location("native_os_error", SCRIPT)
CHECK = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(CHECK)


class NativeOsErrorTest(unittest.TestCase):
    def setUp(self):
        self.directory = tempfile.TemporaryDirectory()
        self.addCleanup(self.directory.cleanup)
        self.root = Path(self.directory.name)
        for source_root in CHECK.SOURCE_ROOTS:
            (self.root / source_root).mkdir(parents=True)
            (self.root / source_root / "lib.rs").write_text("fn ok() {}\n")

    def write(self, relative, text):
        path = self.root / relative
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(text)

    def violations(self):
        return [
            line
            for line in CHECK.scan(self.root)
            if "stale allowlist entry" not in line
        ]

    def test_production_raw_os_error_is_refused(self):
        self.write(
            "crates/storage/src/retry.rs",
            "fn transient(error: &io::Error) -> bool {\n"
            "    matches!(error.raw_os_error(), Some(5) | Some(32))\n"
            "}\n",
        )
        self.assertEqual(
            self.violations(),
            [
                "crates/storage/src/retry.rs:2: "
                "matches!(error.raw_os_error(), Some(5) | Some(32))"
            ],
        )

    def test_rustfmt_wrapped_call_is_refused(self):
        self.write(
            "src/api/io.rs",
            "fn code(error: &io::Error) -> Option<i32> {\n"
            "    error\n"
            "        .raw_os_error()\n"
            "}\n",
        )
        self.assertEqual(self.violations(), ["src/api/io.rs:3: .raw_os_error()"])

    def test_native_os_error_helper_passes(self):
        self.write(
            "crates/storage/src/retry.rs",
            "fn transient(error: &io::Error) -> bool {\n"
            "    matches!(hawdb_core::error::native_os_error(error), Some(5))\n"
            "}\n"
            "fn make() -> io::Error { io::Error::from_raw_os_error(5) }\n",
        )
        self.assertEqual(self.violations(), [])

    def test_test_code_comments_and_strings_are_skipped(self):
        self.write(
            "crates/storage/src/a.rs",
            "// error.raw_os_error() in a comment\n"
            "const S: &str = \"error.raw_os_error()\";\n"
            "#[cfg(test)]\n"
            "mod tests {\n"
            "    fn t(e: &io::Error) { e.raw_os_error(); }\n"
            "}\n"
            "#[cfg(all(test, any(unix, windows)))]\n"
            "mod native_tests {\n"
            "    fn t(e: &io::Error) { e.raw_os_error(); }\n"
            "}\n",
        )
        self.write(
            "crates/storage/src/b/tests.rs",
            "fn t(e: &io::Error) { e.raw_os_error(); }\n",
        )
        self.write(
            "crates/storage/tests/c.rs",
            "fn t(e: &io::Error) { e.raw_os_error(); }\n",
        )
        self.assertEqual(self.violations(), [])

    def test_cfg_any_test_is_still_production(self):
        self.write(
            "crates/storage/src/a.rs",
            "#[cfg(any(test, feature = \"test-support\"))]\n"
            "fn hook(e: &io::Error) -> Option<i32> { e.raw_os_error() }\n",
        )
        self.assertEqual(len(self.violations()), 1)

    def test_allowlisted_line_passes_and_unused_entries_are_stale(self):
        (path, line), = [
            key
            for key in CHECK.ALLOWLIST
            if key[0] == "crates/storage/src/file_io/source_directory/unix.rs"
        ]
        self.write(path, "fn f(error: io::Error) {\n    " + line + "\n}\n")
        found = CHECK.scan(self.root)
        self.assertNotIn(f"{path}: stale allowlist entry: {line}", found)
        stale = [entry for entry in found if "stale allowlist entry" in entry]
        self.assertEqual(len(stale), len(CHECK.ALLOWLIST) - 1)
        self.assertEqual(self.violations(), [])

    def test_a_duplicate_of_an_allowlisted_line_is_refused(self):
        (path, line), = [
            key
            for key in CHECK.ALLOWLIST
            if key[0] == "crates/storage/src/file_io/source_directory/unix.rs"
        ]
        self.write(
            path,
            "fn f(error: io::Error) {\n    " + line + "\n}\n"
            "fn g(error: io::Error) {\n    " + line + "\n}\n",
        )
        self.assertEqual(self.violations(), [f"{path}:5: {line}"])

    def test_every_allowlist_entry_has_a_count_and_a_reason(self):
        for key, (count, reason) in CHECK.ALLOWLIST.items():
            self.assertGreaterEqual(count, 1, key)
            self.assertTrue(reason.strip(), key)


if __name__ == "__main__":
    unittest.main()
