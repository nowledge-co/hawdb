# Copyright 2026 Nowledge
# SPDX-License-Identifier: Apache-2.0
"""Reject stale or foreign build receipts even when revisions are identical."""
import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

import check_source_receipt


class SourceReceiptTests(unittest.TestCase):
    def test_exact_source_root_digest_and_revision_are_required(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory).resolve()
            binary = root / "probe"
            binary.write_bytes(b"sealed binary")
            good = {"revision": "revision", "source_sha256": "digest", "source_root": str(root)}
            for changed in ({}, {"source_root": str(root / "other")},
                            {"source_sha256": "stale"}, {"revision": "stale"}):
                report = {**good, **changed}
                with patch("check_source_receipt.source_digest", return_value="digest"), patch(
                    "check_source_receipt.subprocess.check_output",
                    side_effect=["revision\n", json.dumps(report), "revision\n"],
                ):
                    if changed:
                        with self.assertRaises(ValueError):
                            check_source_receipt.verify(binary, root)
                    else:
                        verified = check_source_receipt.verify(binary, root)
                        self.assertEqual(verified["source_root"], str(root))
                        self.assertEqual(len(verified["binary_sha256"]), 64)
            with patch("check_source_receipt.source_digest", side_effect=["digest", "changed"]), patch(
                "check_source_receipt.subprocess.check_output",
                side_effect=["revision\n", json.dumps(good)],
            ), self.assertRaises(ValueError):
                check_source_receipt.verify(binary, root)

    def test_source_content_and_missing_inputs_change_identity(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            source = root / "sample.rs"
            source.write_text("first")
            with patch("check_source_receipt.subprocess.check_output", return_value=b"sample.rs\0sample.rs\0"):
                first = check_source_receipt.source_digest(root)
                source.write_text("second")
                second = check_source_receipt.source_digest(root)
                source.unlink()
                missing = check_source_receipt.source_digest(root)
            self.assertEqual(len({first, second, missing}), 3)


if __name__ == "__main__":
    unittest.main()
