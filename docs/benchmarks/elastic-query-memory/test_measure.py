# Copyright 2026 Nowledge
# SPDX-License-Identifier: Apache-2.0

"""Manual receipt-integrity controls; does not execute performance workloads."""

import json
from pathlib import Path
import subprocess
import tempfile
import unittest
from unittest.mock import patch

import measure


class ReceiptTests(unittest.TestCase):
    def test_paired_intervals_preserve_round_correlation(self):
        reference = list(range(100, 110))
        candidate = [value * 2 for value in reference]
        report = measure.paired_change(reference, candidate)
        self.assertEqual(report["median_change_percent"], 100)
        self.assertEqual(report["percentile_95_interval"], [100, 100])
        self.assertEqual(report, measure.paired_change(reference, candidate))
        for left, right in (([1] * 9, [2] * 9), ([1] * 10, [2] * 11),
                            ([0] * 10, [2] * 10)):
            with self.assertRaises(RuntimeError):
                measure.paired_change(left, right)

    def test_rejects_wrong_missing_duplicate_and_reserved_metrics(self):
        valid = "scenario=small checksum=42 elapsed_us=10"
        self.assertEqual(measure.parse_metrics(valid, "small")["checksum"], 42)
        for output in (
            valid.replace("small", "wide"),
            "scenario=small elapsed_us=10",
            valid + " checksum=43",
            valid + " mode=baseline",
            valid.replace("elapsed_us=10", "elapsed_us=-1"),
        ):
            with self.subTest(output=output), self.assertRaises(RuntimeError):
                measure.parse_metrics(output, "small")

    def test_failed_process_keeps_completed_sample_and_exact_failure(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            binary = root / "probe"
            binary.write_bytes(b"fixture identity only")
            output = root / "receipt.json"
            arguments = [
                "measure.py", "--baseline", str(binary), "--candidate", str(binary),
                "--output", str(output), "--scenario", "small", "--iterations", "10",
            ]
            success = subprocess.CompletedProcess(
                [str(binary)], 0, "scenario=small checksum=42 elapsed_us=10", "warning"
            )
            failure = subprocess.TimeoutExpired(
                [str(binary)], 60, output=b"partial output", stderr=b"partial error"
            )
            with patch("sys.argv", arguments), patch(
                "measure.subprocess.run", side_effect=[success, failure]
            ), patch("measure.platform.platform", return_value="test-platform"), patch(
                "measure.platform.machine", return_value="test-machine"
            ), self.assertRaises(subprocess.TimeoutExpired):
                measure.main()
            receipt = json.loads(output.read_text())
            self.assertEqual(len(receipt["records"]), 1)
            self.assertEqual(receipt["records"][0]["stdout"], success.stdout)
            self.assertEqual(receipt["records"][0]["stderr"], "warning")
            self.assertEqual(receipt["failure_stdout"], "partial output")
            self.assertEqual(receipt["failure_stderr"], "partial error")
            self.assertEqual(
                receipt["in_progress"]["command"],
                [str(binary.resolve()), "small", "--elastic"],
            )
            self.assertNotIn("summary", receipt)


if __name__ == "__main__":
    unittest.main()
