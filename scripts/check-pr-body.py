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

"""Validate PR bodies against `.github/PULL_REQUEST_TEMPLATE.md` and AGENTS.md.

Checks:
- Required template headings are present in order.
- An explicit `Issue Number: (close|ref) #<digits>` line is present (rejecting
  placeholders like `ref #xxx`, `None`, or bare `#123`).
- `#### Side effects and compatibility` includes a binding compatibility
  assessment (`bindings/*` / C ABI / language bindings).
- A fenced ```release-note``` block is present.
"""

import argparse
from pathlib import Path
import re
import sys

REQUIRED_HEADINGS = (
    "### What problem does this PR solve?",
    "### What changed and how does it work?",
    "### Check List",
    "#### Tests",
    "#### Side effects and compatibility",
    "#### Documentation",
    "### Release note",
)

HTML_COMMENT = re.compile(r"<!--.*?-->", re.DOTALL)
ISSUE_LINE = re.compile(
    r"(?m)^\s*Issue Number:\s*(?:close|ref)\s+#[1-9]\d*(?:\s*,\s*(?:close|ref)\s+#[1-9]\d*)*\s*$",
    re.IGNORECASE,
)
RELEASE_NOTE_BLOCK = re.compile(
    r"```release-note[ \t]*\r?\n(?:(?!```).)*?\S(?:(?!```).)*?\r?\n```",
    re.DOTALL,
)
BINDING_MENTION = re.compile(
    r"\b(?:bindings|c\s+abi|ffi|python|node|bun|go|swift|moonbit)\b",
    re.IGNORECASE,
)


def strip_comments(text):
    return HTML_COMMENT.sub("", text)


def validate_pr_body(body):
    cleaned = strip_comments(body or "")
    errors = []

    positions = []
    for heading in REQUIRED_HEADINGS:
        idx = cleaned.find(heading)
        if idx == -1:
            errors.append(f"missing required heading: {heading}")
        else:
            positions.append((idx, heading))
    if len(positions) == len(REQUIRED_HEADINGS):
        for (p1, h1), (p2, h2) in zip(positions, positions[1:]):
            if p1 > p2:
                errors.append(f"heading out of template order: '{h1}' appears after '{h2}'")

    if not ISSUE_LINE.search(cleaned):
        errors.append(
            "missing valid 'Issue Number: ref #123' or 'Issue Number: close #123' line"
        )

    compat_heading = "#### Side effects and compatibility"
    doc_heading = "#### Documentation"
    compat_idx = cleaned.find(compat_heading)
    if compat_idx != -1:
        doc_idx = cleaned.find(doc_heading, compat_idx + len(compat_heading))
        compat_section = (
            cleaned[compat_idx + len(compat_heading) : doc_idx]
            if doc_idx != -1
            else cleaned[compat_idx + len(compat_heading) :]
        )
        # Check impact notes (outside checkbox labels) mention bindings/ABI.
        non_checkbox = "\n".join(
            line
            for line in compat_section.splitlines()
            if not line.lstrip().startswith("- [")
        )
        if not BINDING_MENTION.search(non_checkbox):
            errors.append(
                "missing binding compatibility assessment under '#### Side effects and compatibility' "
                "(explicitly state impact across bindings/* or C ABI)"
            )

    if not RELEASE_NOTE_BLOCK.search(cleaned):
        errors.append("missing fenced ```release-note``` block")

    return errors


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "body_file",
        nargs="?",
        type=Path,
        help="Path to PR body markdown file (reads stdin when omitted)",
    )
    args = parser.parse_args(argv)
    if args.body_file is not None:
        text = args.body_file.read_text(encoding="utf-8")
    else:
        text = sys.stdin.read()
    errors = validate_pr_body(text)
    if errors:
        for err in errors:
            print(f"PR body validation error: {err}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
