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

"""Unit tests for scripts/generate-docs.py."""

from __future__ import annotations

import importlib.util
from pathlib import Path
import unittest

SCRIPT = Path(__file__).resolve().parent / "generate-docs.py"
SPEC = importlib.util.spec_from_file_location("generate_docs", SCRIPT)
assert SPEC and SPEC.loader
MOD = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(MOD)


class GenerateDocsTests(unittest.TestCase):
    def test_parse_struct_and_default(self) -> None:
        src = """
        pub struct Sample {
            /// First line
            /// second line with [`Other`].
            pub enabled: bool,
            pub limit:
                Option<usize>,
        }

        impl Default for Sample {
            fn default() -> Self {
                Self {
                    enabled: false,
                    limit: Some(10),
                }
            }
        }
        """
        fields = MOD.parse_struct_fields(src, "Sample")
        self.assertEqual([f[0] for f in fields], ["enabled", "limit"])
        self.assertEqual(fields[1][1], "Option<usize>")
        self.assertEqual(MOD.clean_doc(fields[0][2]), "First line second line with `Other`.")

        defaults = MOD.parse_default_impl(src, "Sample")
        self.assertEqual(defaults, {"enabled": "false", "limit": "Some(10)"})

    def test_repo_outputs_are_fresh(self) -> None:
        repo_root = Path(__file__).resolve().parent.parent
        outputs = MOD.build_outputs(repo_root)
        self.assertGreaterEqual(len(outputs), 7)
        self.assertEqual(MOD.main(["--check", "--root", str(repo_root)]), 0)


if __name__ == "__main__":
    unittest.main()
