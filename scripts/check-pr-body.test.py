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

"""Unit tests for `scripts/check-pr-body.py`."""

import importlib.util
import os
from pathlib import Path
import unittest


SCRIPT = Path(__file__).with_name("check-pr-body.py")
if not SCRIPT.exists():
    SCRIPT = (
        Path(os.environ["TEST_SRCDIR"])
        / os.environ["TEST_WORKSPACE"]
        / "scripts/check-pr-body.py"
    )
SPEC = importlib.util.spec_from_file_location("check_pr_body", SCRIPT)
CHECK = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(CHECK)

VALID_BODY = """\
### What problem does this PR solve?

Issue Number: ref #2163

Problem Summary:
Fixes torn WAL sync metric snapshots.

### What changed and how does it work?

Uses a per-phase seqlock over AtomicU64 fields.

### Check List

#### Tests

- [x] Unit or regression tests

Evidence and remaining gaps:
- `cargo test --locked -p hawdb-storage --lib telemetry::tests`

#### Side effects and compatibility

- [ ] Binding compatibility

Impact and remaining risks:
None for `bindings/*` (C ABI, Python, Node, Bun, Go, Swift, MoonBit, compression-zstd):
internal Rust storage metrics only.

#### Documentation

- [x] No documentation update needed (internal implementation fix)

### Release note

```release-note
None
```
"""


class PrBodyValidationTest(unittest.TestCase):
    def test_valid_template_body_passes(self):
        self.assertEqual(CHECK.validate_pr_body(VALID_BODY), [])

    def test_multi_issue_line_passes(self):
        body = VALID_BODY.replace("Issue Number: ref #2163", "Issue Number: ref #2163, close #2262")
        self.assertEqual(CHECK.validate_pr_body(body), [])

    def test_placeholder_issue_is_rejected(self):
        body = VALID_BODY.replace("Issue Number: ref #2163", "Issue Number: ref #xxx")
        errors = CHECK.validate_pr_body(body)
        self.assertTrue(any("Issue Number" in e for e in errors), errors)

    def test_bare_ref_without_issue_number_is_rejected(self):
        body = VALID_BODY.replace("Issue Number: ref #2163", "ref #2163")
        errors = CHECK.validate_pr_body(body)
        self.assertTrue(any("Issue Number" in e for e in errors), errors)

    def test_missing_binding_assessment_is_rejected(self):
        body = VALID_BODY.replace(
            "None for `bindings/*` (C ABI, Python, Node, Bun, Go, Swift, MoonBit, compression-zstd):\n"
            "internal Rust storage metrics only.",
            "None.",
        )
        errors = CHECK.validate_pr_body(body)
        self.assertTrue(any("binding compatibility" in e for e in errors), errors)

    def test_missing_headings_are_rejected(self):
        errors = CHECK.validate_pr_body("ref #2163\n\n## Summary\nJust a summary.\n")
        self.assertGreaterEqual(len(errors), 5)

    def test_standalone_bindings_glob_mention_passes(self):
        body = VALID_BODY.replace(
            "None for `bindings/*` (C ABI, Python, Node, Bun, Go, Swift, MoonBit, compression-zstd):\n"
            "internal Rust storage metrics only.",
            "No impact on `bindings/*`.",
        )
        self.assertEqual(CHECK.validate_pr_body(body), [])

    def test_empty_release_note_block_is_rejected(self):
        body = VALID_BODY.replace("```release-note\nNone\n```", "```release-note\n   \n```")
        errors = CHECK.validate_pr_body(body)
        self.assertTrue(any("release-note" in e for e in errors), errors)

    def test_bare_node_and_go_prose_do_not_satisfy_binding_check(self):
        body = VALID_BODY.replace(
            "None for `bindings/*` (C ABI, Python, Node, Bun, Go, Swift, MoonBit, compression-zstd):\n"
            "internal Rust storage metrics only.",
            "Affects graph node eviction; writes go through WAL.",
        )
        errors = CHECK.validate_pr_body(body)
        self.assertTrue(any("binding compatibility" in e for e in errors), errors)

    def test_inline_heading_quote_in_summary_passes(self):
        body = VALID_BODY.replace(
            "Fixes torn WAL sync metric snapshots.",
            "Validates `#### Side effects and compatibility` notes without matching inline quotes.",
        )
        self.assertEqual(CHECK.validate_pr_body(body), [])

    def test_crlf_input_passes(self):
        crlf_body = VALID_BODY.replace("\n", "\r\n")
        self.assertEqual(CHECK.validate_pr_body(crlf_body), [])

    def test_bindings_identifier_prefix_is_rejected(self):
        body = VALID_BODY.replace(
            "None for `bindings/*` (C ABI, Python, Node, Bun, Go, Swift, MoonBit, compression-zstd):\n"
            "internal Rust storage metrics only.",
            "bindingsCache changes only.",
        )
        errors = CHECK.validate_pr_body(body)
        self.assertTrue(any("binding compatibility" in e for e in errors), errors)


if __name__ == "__main__":
    unittest.main()
