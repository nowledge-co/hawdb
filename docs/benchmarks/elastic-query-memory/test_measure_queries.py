# Copyright 2026 Nowledge
# SPDX-License-Identifier: Apache-2.0
"""Receipt rejection and interrupted-campaign controls; no engine workloads."""
import copy
import json
from pathlib import Path
import subprocess
import tempfile
import unittest
from unittest.mock import patch

import generate_query_probe
import measure_queries


class QueryReceiptTests(unittest.TestCase):
    def test_large_cycle_uses_supported_hop_bound_and_preserves_endpoint(self):
        graph = generate_query_probe.generate(1024, 0, 16, 1)["graph"]
        self.assertIn("id: 1023", graph["queries"][0])
        self.assertIn("[:LINK*1..256]", graph["queries"][0])
        self.assertEqual(
            graph["expected_sha256"],
            [generate_query_probe.digest(["ids"], [(list(range(256)) + [1023],)])],
        )
        self.assertTrue(graph["setup"][-2].startswith("MATCH (a:Probe {id: 255}), (b:Probe {id: 1023})"))
        self.assertTrue(graph["setup"][-1].startswith("MATCH (a:Probe {id: 1023}), (b:Probe {id: 0})"))

    def test_batched_fanout_preserves_order_tail_cycle_and_duplicate(self):
        generate = generate_query_probe.generate
        graph = generate(67, 0, 4, 1, graph_topology="batched-fanout")["graph"]
        ordinary = generate(67, 0, 4, 1, graph_topology="fanout")["graph"]
        self.assertEqual(graph["queries"], ordinary["queries"])
        self.assertEqual(graph["expected_sha256"], ordinary["expected_sha256"])
        self.assertEqual(graph["setup"][-2:], ordinary["setup"][-2:])
        batches = [s for s in graph["setup"] if s.startswith("UNWIND ")]
        self.assertEqual(len(batches), 4)
        for side in (0, 1):
            ids = []
            for statement in batches[side::2]:
                ids.extend(json.loads(statement.split(" AS bridge")[0][7:]))
                self.assertIn("id: 0}" if side == 0 else "id: 66}", statement)
            self.assertEqual(ids, list(range(1, 66)))

    def fixture(self, root):
        manifest = root / "manifest.json"
        manifest.write_text(json.dumps({
            "queries": ["RETURN 1"], "concurrency": 1, "iterations": 2,
            "warmup_iterations": 1, "expected_sha256": ["a" * 64],
        }))
        report = {
            "protocol": "elastic-query-probe-v1", "mode": "fixed",
            "manifest_sha256": measure_queries.sha256(manifest),
            "all_results_match": True, "resource_error": None,
            "allocator_instrumented": False,
            "resources": {"wall_ns": 1000, "usage_before": {"user_us": 1, "system_us": 1},
                          "usage_after": {"user_us": 11, "system_us": 11, "peak_rss_bytes": 100}},
            "samples": [{"worker": 0, "iteration": i, "query": 0, "status": "completed",
                         "sha256": "a" * 64, "warmup": i == 0, "validation_cpu_ns": 3000, "elapsed_ns": 999 if i == 0 else i * 10}
                        for i in range(3)],
        }
        return manifest, report

    def test_explicit_quantum_requires_matching_raw_probe_receipt(self):
        with tempfile.TemporaryDirectory() as directory:
            manifest, report = self.fixture(Path(directory))
            definition = json.loads(manifest.read_text())
            definition["elastic_quantum_bytes"] = 16384
            manifest.write_text(json.dumps(definition))
            report.update(manifest_sha256=measure_queries.sha256(manifest), mode="elastic")
            for wrong in (None, 4096):
                report["elastic_quantum_bytes"] = wrong
                with self.assertRaisesRegex(ValueError, "elastic quantum mismatch"):
                    measure_queries.summarize(report, manifest, "elastic")
            report["elastic_quantum_bytes"] = 16384
            self.assertEqual(measure_queries.summarize(report, manifest, "elastic")["queries"], 2)
            report.update(mode="fixed", elastic_quantum_bytes=None)
            self.assertEqual(measure_queries.summarize(report, manifest, "fixed")["queries"], 2)

    def test_split_budgets_require_requested_setup_and_measured_limits(self):
        with tempfile.TemporaryDirectory() as directory:
            manifest, report = self.fixture(Path(directory))
            definition = json.loads(manifest.read_text())
            definition.update(fixture_setup_pool_bytes=256 << 20, pool_bytes=32 << 20,
                              max_read_result_payload_bytes=1 << 20, batch_payload_bytes=1 << 20,
                              max_spill_runs=256)
            manifest.write_text(json.dumps(definition))
            report.update(manifest_sha256=measure_queries.sha256(manifest),
                          fixture_setup_pool_bytes=256 << 20,
                          governor_budget_before_warmup=32 << 20,
                          max_read_result_payload_bytes=1 << 20, batch_payload_bytes=1 << 20,
                          max_spill_runs=256)
            self.assertEqual(measure_queries.summarize(report, manifest, "fixed")["queries"], 2)
            for field, wrong in (("fixture_setup_pool_bytes", 64 << 20),
                                 ("governor_budget_before_warmup", 256 << 20)):
                with self.assertRaisesRegex(ValueError, "governor budget mismatch"):
                    measure_queries.summarize({**report, field: wrong}, manifest, "fixed")
            with self.assertRaisesRegex(ValueError, "result limit mismatch"):
                measure_queries.summarize(
                    {**report, "max_read_result_payload_bytes": 2 << 20}, manifest, "fixed")
            with self.assertRaisesRegex(ValueError, "batch limit mismatch"):
                measure_queries.summarize(
                    {**report, "batch_payload_bytes": 2 << 20}, manifest, "fixed")
            with self.assertRaisesRegex(ValueError, "spill-run limit mismatch"):
                measure_queries.summarize(
                    {**report, "max_spill_runs": 128}, manifest, "fixed")

    def test_complete_inventory_and_warmup_exclusion(self):
        with tempfile.TemporaryDirectory() as directory:
            manifest, report = self.fixture(Path(directory))
            summary = measure_queries.summarize(report, manifest, "fixed")
            self.assertEqual(summary["queries"], 2)
            self.assertEqual(summary["phase_cpu_us_per_query"], 10)
            self.assertEqual(summary["cpu_excluding_validation_us_per_query"], 7)
            self.assertEqual(summary["per_query"]["0"]["p99_ns"], 20)
            self.assertFalse(summary["per_query"]["0"]["p99_sample_floor_met"])
            for mutate in (
                lambda r: r["samples"].pop(),
                lambda r: r["samples"].append(r["samples"][0]),
                lambda r: r["samples"][0].update(warmup=False),
                lambda r: r["samples"][1].update(sha256="b" * 64),
                lambda r: r["samples"][1].update(status="error"),
                lambda r: r.update(manifest_sha256="b" * 64),
                lambda r: r["samples"][1].update(validation_cpu_ns=999999),
            ):
                malformed = copy.deepcopy(report)
                mutate(malformed)
                with self.assertRaises(ValueError):
                    measure_queries.summarize(malformed, manifest, "fixed")

    def test_refusals_require_opt_in_and_never_become_speedups(self):
        with tempfile.TemporaryDirectory() as directory:
            manifest, report = self.fixture(Path(directory))
            report["all_results_match"] = False
            sample = report["samples"][1]
            sample.update(status="resource_refused", error="hard limit",
                          refusal={"kind": "elastic_hard_limit"})
            sample.pop("sha256")
            with self.assertRaises(ValueError):
                measure_queries.summarize(report, manifest, "fixed")
            summary = measure_queries.summarize(report, manifest, "fixed", True)
            self.assertEqual(summary["completed_queries"], 1)
            self.assertEqual(summary["refused_queries"], 1)
            self.assertNotIn("phase_throughput", summary)
            self.assertNotIn("per_query", summary)
            records = [{"manifest": "fixture", "label": label, "round": i,
                        "summary": summary} for label in ("baseline", "fixed") for i in range(10)]
            self.assertEqual(measure_queries.comparisons(records, ["baseline", "fixed"]), [])
            for mutate in (
                lambda r: r["samples"][1].update(refusal=None),
                lambda r: r["samples"][1].update(status="error"),
                lambda r: r["samples"][1].update(status="semantic_mismatch"),
                lambda r: r.update(all_results_match=True),
            ):
                malformed = copy.deepcopy(report)
                mutate(malformed)
                with self.assertRaises(ValueError):
                    measure_queries.summarize(malformed, manifest, "fixed", True)

    def test_warmup_refusal_also_excludes_timing(self):
        with tempfile.TemporaryDirectory() as directory:
            manifest, report = self.fixture(Path(directory))
            report["all_results_match"] = False
            report["samples"][0].update(status="resource_refused", error="capacity",
                                           refusal={"kind": "elastic_capacity"})
            summary = measure_queries.summarize(report, manifest, "fixed", True)
            self.assertEqual(summary["completed_queries"], 2)
            self.assertEqual(summary["refused_queries"], 0)
            self.assertEqual(summary["refused_attempts_including_warmup"], 1)
            self.assertNotIn("phase_throughput", summary)

    def test_opt_in_controller_continues_refused_processes(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            manifest, report = self.fixture(root)
            report["all_results_match"] = False
            report["samples"][1].update(status="resource_refused", error="capacity",
                                           refusal={"kind": "elastic_capacity"})
            binary = root / "binary"
            binary.write_bytes(b"refusal control")
            output = root / "output"
            args = ["measure_queries.py", "--baseline", str(binary), "--candidate", str(binary),
                    "--manifest", str(manifest), "--output", str(output), "--mode", "fixed",
                    "--allow-resource-refusals"]
            refusal = subprocess.CompletedProcess([], 1, json.dumps(report), "")
            with patch("sys.argv", args), patch("measure_queries.subprocess.run", return_value=refusal), patch(
                "measure_queries.platform.platform", return_value="test-platform"
            ):
                measure_queries.main()
            receipt = json.loads((output / "receipt.json").read_text())
            self.assertTrue(receipt["complete"])
            self.assertTrue(receipt["allow_resource_refusals"])
            self.assertEqual(len(receipt["records"]), 20)
            self.assertEqual(receipt["comparisons"], [])
            self.assertTrue(all(record["exit_code"] == 1 for record in receipt["records"]))

    def test_baseline_mode_is_executed_and_recorded_without_relabelling(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            manifest, report = self.fixture(root)
            binary = root / "binary"
            binary.write_bytes(b"mode identity control")
            output = root / "output"
            args = ["measure_queries.py", "--baseline", str(binary), "--candidate", str(binary),
                    "--baseline-mode", "elastic", "--manifest", str(manifest),
                    "--output", str(output), "--mode", "fixed"]
            def execute(command, **kwargs):
                result = copy.deepcopy(report)
                result["mode"] = command[-1]
                return subprocess.CompletedProcess(command, 0, json.dumps(result), "")
            with patch("sys.argv", args), patch("measure_queries.subprocess.run", side_effect=execute), patch(
                "measure_queries.platform.platform", return_value="test-platform"
            ):
                measure_queries.main()
            receipt = json.loads((output / "receipt.json").read_text())
            self.assertTrue(receipt["complete"])
            self.assertEqual(receipt["baseline_mode"], "elastic")
            for record in receipt["records"]:
                expected = "elastic" if record["label"] == "baseline" else "fixed"
                self.assertEqual(record["command"][-1], expected)
                self.assertEqual(json.loads(record["stdout"])["mode"], expected)

    def test_timeout_retains_completed_and_partial_records(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            manifest, report = self.fixture(root)
            binary = root / "binary"
            binary.write_bytes(b"source identity fixture")
            output = root / "output"
            args = ["measure_queries.py", "--baseline", str(binary), "--candidate", str(binary),
                    "--manifest", str(manifest), "--output", str(output), "--mode", "fixed"]
            success = subprocess.CompletedProcess([], 0, json.dumps(report), "first warning")
            failure = subprocess.TimeoutExpired([], 60, output=b"partial JSON", stderr=b"partial error")
            with patch("sys.argv", args), patch("measure_queries.subprocess.run", side_effect=[success, failure]), patch(
                "measure_queries.platform.platform", return_value="test-platform"
            ), self.assertRaises(subprocess.TimeoutExpired):
                measure_queries.main()
            receipt = json.loads((output / "receipt.json").read_text())
            self.assertFalse(receipt["complete"])
            self.assertEqual(len(receipt["records"]), 2)
            self.assertIn("summary", receipt["records"][0])
            self.assertEqual(receipt["records"][1]["stdout"], "partial JSON")
            self.assertEqual(receipt["records"][1]["stderr"], "partial error")
            self.assertEqual(receipt["records"][1]["error"], "timeout")
            self.assertEqual(receipt["comparisons"], [])

    def test_instrumented_runs_never_become_timing_comparisons(self):
        records = [{"manifest": "fixture", "label": label, "round": i,
                    "summary": {"allocator_instrumented": True}}
                   for label in ("baseline", "fixed") for i in range(10)]
        self.assertEqual(measure_queries.comparisons(records, ["baseline", "fixed"]), [])


if __name__ == "__main__":
    unittest.main()
