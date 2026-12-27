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

"""Negative and positive controls for the typed format-error source scan."""

import importlib.util
import os
from pathlib import Path
import tempfile
import unittest


SCRIPT = Path(__file__).with_name("check-typed-format-errors.py")
if not SCRIPT.exists():
    SCRIPT = (
        Path(os.environ["TEST_SRCDIR"])
        / os.environ["TEST_WORKSPACE"]
        / "scripts/check-typed-format-errors.py"
    )
SPEC = importlib.util.spec_from_file_location("typed_format_errors", SCRIPT)
CHECK = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(CHECK)


class TypedFormatErrorsTest(unittest.TestCase):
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

    def test_flattened_validate_error_is_refused(self):
        self.write(
            "crates/vector-projection/src/reader.rs",
            "fn decode(manifest: &Manifest) -> Result<(), Err> {\n"
            "    manifest\n"
            "        .validate()\n"
            "        .map_err(|error| VectorBlockReadError::InvalidArtifact(error.to_string()))?;\n"
            "    Ok(())\n"
            "}\n",
        )
        violations = CHECK.scan(self.root)
        self.assertEqual(len(violations), 1)
        self.assertIn("crates/vector-projection/src/reader.rs:3:", violations[0])

    def test_flattened_verify_projection_payload_is_refused(self):
        self.write(
            "crates/vector-projection/src/reader.rs",
            "fn check(payload: &[u8], manifest: &Manifest) -> Result<(), Err> {\n"
            "    verify_projection_payload(payload, manifest)\n"
            "        .map_err(|e| ProjectionError::CorruptArtifact(e.to_string()))\n"
            "}\n",
        )
        violations = CHECK.scan(self.root)
        self.assertEqual(len(violations), 1)
        self.assertIn("crates/vector-projection/src/reader.rs:2:", violations[0])

    def test_block_bodied_closure_without_unsupported_format_is_refused(self):
        self.write(
            "crates/vector-projection/src/reader.rs",
            "fn decode(manifest: &Manifest) -> Result<(), Err> {\n"
            "    manifest.validate().map_err(|error| match error {\n"
            "        ProjectionError::Io(e) => Err::InvalidArtifact(e.to_string()),\n"
            "        other => Err::InvalidArtifact(other.to_string()),\n"
            "    })?;\n"
            "    Ok(())\n"
            "}\n",
        )
        violations = CHECK.scan(self.root)
        self.assertEqual(len(violations), 1)
        self.assertIn("crates/vector-projection/src/reader.rs:2:", violations[0])

    def test_preserving_unsupported_format_passes(self):
        self.write(
            "crates/vector-projection/src/reader.rs",
            "fn decode(manifest: &Manifest) -> Result<(), Err> {\n"
            "    manifest.validate().map_err(|error| match error {\n"
            "        ProjectionError::UnsupportedFormat(f) => Err::UnsupportedFormat(f),\n"
            "        other => Err::InvalidArtifact(other.to_string()),\n"
            "    })?;\n"
            "    Ok(())\n"
            "}\n",
        )
        self.assertEqual(CHECK.scan(self.root), [])

    def test_cfg_test_code_is_skipped(self):
        self.write(
            "crates/vector-projection/src/reader.rs",
            "#[cfg(test)]\n"
            "mod tests {\n"
            "    fn helper(manifest: &Manifest) {\n"
            "        let _ = manifest.validate().map_err(|e| Err::InvalidArtifact(e.to_string()));\n"
            "    }\n"
            "}\n",
        )
        self.assertEqual(CHECK.scan(self.root), [])


if __name__ == "__main__":
    unittest.main()
