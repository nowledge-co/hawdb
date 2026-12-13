# Copyright 2026 Nowledge
# SPDX-License-Identifier: Apache-2.0
"""Manual CLI contracts, not a performance campaign. Pass a candidate binary."""
import json
import pathlib
import subprocess
import sys
import tempfile

from generate_query_probe import digest


def run(binary, manifest, path, mode):
    return subprocess.run(
        [binary, str(manifest), str(path), mode],
        capture_output=True,
        text=True,
        timeout=60,
        check=False,
    )


def main():
    binary = str(pathlib.Path(sys.argv[1]).resolve(strict=True))
    source = pathlib.Path(__file__).with_name("smoke-manifest.json")
    with tempfile.TemporaryDirectory(prefix="elastic-probe-contract-") as directory:
        root = pathlib.Path(directory)
        for mode in ("fixed", "elastic", "v2-benefit", "v2-graph", "v2-cache", "v2-full"):
            result = run(binary, source, root / mode, mode)
            assert result.returncode == 0, (mode, result.stdout, result.stderr)
            report = json.loads(result.stdout)
            assert report["all_results_match"] is True, report
            assert report["resource_error"] is None, report
            assert report["elastic_quantum_bytes"] == (None if mode == "fixed" else 4096), report
            resources = report["resources"]
            assert resources["wall_ns"] > 0, report
            if sys.platform in ("darwin", "linux"):
                before, after = resources["usage_before"], resources["usage_after"]
                assert after["user_us"] >= before["user_us"], report
                assert after["system_us"] >= before["system_us"], report
                assert after["peak_rss_bytes"] > 0, report
            if report["allocator_instrumented"]:
                before, after = resources["heap_before"], resources["heap_after"]
                assert after["allocations"] > before["allocations"], report
                assert after["allocated_bytes"] > before["allocated_bytes"], report
                assert after["peak_bytes"] >= before["live_bytes"], report
            else:
                assert resources["heap_before"] is None and resources["heap_after"] is None, report
            assert len(report["samples"]) == 2, report
            assert all(sample["rows"] == 3 for sample in report["samples"]), report
            if sys.platform in ("darwin", "linux"):
                assert all(isinstance(sample["validation_cpu_ns"], int)
                           and sample["validation_cpu_ns"] >= 0 for sample in report["samples"]), report
        for residency in ("materialized", "out_of_core"):
            for mode in ("fixed", "v2-cache"):
                manifest = json.loads(source.read_text())
                manifest.update(storage_residency=residency,
                                segment_cache_capacity_bytes=1048576,
                                warmup_iterations=2)
                fixture = root / f"{residency}-{mode}.json"
                fixture.write_text(json.dumps(manifest))
                result = run(binary, fixture, root / f"{residency}-{mode}", mode)
                assert result.returncode == 0, (result.stdout, result.stderr)
                report = json.loads(result.stdout)
                assert report["all_results_match"] is True, report
                snapshots = [report[key] for key in (
                    "storage_before_warmup", "storage_before", "storage_after")]
                for snapshot in snapshots:
                    assert snapshot["out_of_core"] == (residency == "out_of_core"), report
                    assert snapshot["cache_digest_mismatches"] == 0, report
                    assert snapshot["cache_pinned_bytes"] == 0, report
                for before, after in zip(snapshots, snapshots[1:]):
                    for counter in ("cache_hits", "cache_misses", "cache_evictions"):
                        assert after[counter] >= before[counter], report
                if residency == "out_of_core":
                    before, after = snapshots[1:]
                    assert after["cache_hits"] + after["cache_misses"] > before["cache_hits"] + before["cache_misses"], report
        manifest = json.loads(source.read_text())
        manifest.update(warmup_iterations=2, concurrency=4, diagnostics=True)
        diagnostic = root / "diagnostic.json"
        diagnostic.write_text(json.dumps(manifest))
        result = run(binary, diagnostic, root / "diagnostic", "elastic")
        assert result.returncode == 0, (result.stdout, result.stderr)
        report = json.loads(result.stdout)
        domain = report["domain_after"]
        assert domain["pressure_epoch"] == 0 and not domain["growth_paused"], domain
        assert domain["grant_changes"] > 0, domain
        assert domain["granted_bytes"] == domain["pending_queries"] == domain["retained_owners"] == 0, domain
        assert len(report["samples"]) == 16, report
        assert sum(sample["warmup"] for sample in report["samples"]) == 8, report
        for sample in report["samples"]:
            observation = sample["diagnostics"]
            assert observation["outcome"] == "Some(Succeeded)", observation
            assert observation["memory"]["retained_charge_bytes"] == 0, observation
            assert observation["execution"] is not None, observation
            memory = observation["memory"]
            assert memory["reclaim_requested_bytes"] >= memory["reclaim_attempts"], observation
            assert memory["donor_released_bytes"] == 0, observation
            assert memory["benefit_observations"] == 0, observation
            assert memory["benefit_target_increases"] == 0, observation
            attribution = memory["spill_attribution"]
            assert len(attribution["operators"]) <= 8, observation
            assert len({entry["operator"] for entry in attribution["operators"]}) == len(attribution["operators"]), observation
            counters = [entry["counters"] for entry in attribution["operators"]] + [attribution["overflow"]]
            for bucket, aggregate in (
                ("settled_trackers", "completed_spill_trackers"),
                ("logical_bytes", "logical_spill_bytes"),
                ("created_runs", "spill_runs"),
                ("completed_compaction_passes", "completed_compaction_passes"),
                ("interrupted_compaction_passes", "interrupted_compaction_passes"),
            ):
                assert sum(counter[bucket] for counter in counters) == memory[aggregate], observation
        for quantum in (3000, 16384):
            manifest = json.loads(source.read_text())
            manifest.update(elastic_quantum_bytes=quantum, diagnostics=True)
            fixture = root / f"quantum-{quantum}.json"
            fixture.write_text(json.dumps(manifest))
            result = run(binary, fixture, root / f"quantum-{quantum}", "elastic")
            assert result.returncode == 0, (result.stdout, result.stderr)
            report = json.loads(result.stdout)
            assert report["all_results_match"] is True, report
            assert report["elastic_quantum_bytes"] == quantum, report
            for sample in report["samples"]:
                memory = sample["diagnostics"]["memory"]
                assert memory["peak_grant_bytes"] > memory["initial_grant_bytes"], memory
                assert memory["peak_grant_bytes"] % quantum == 0, memory
        for field in ("segment_cache_capacity_bytes", "elastic_quantum_bytes",
                      "max_read_result_payload_bytes", "batch_payload_bytes", "max_spill_runs"):
            manifest = json.loads(source.read_text())
            for value in (0, -1):
                manifest[field] = value
                invalid = root / f"invalid-{field}.json"
                invalid.write_text(json.dumps(manifest))
                destination = root / f"invalid-{field}-{value}"
                result = run(binary, invalid, destination, "fixed")
                assert result.returncode != 0, result
                assert not destination.exists(), destination
        manifest = json.loads(source.read_text())
        manifest.update(fixture_setup_pool_bytes=256 << 20,
                        hard_bytes=4 << 20, blocking_bytes=64 << 10)
        reopened = root / "reopened-budget.json"
        for budget in (96 << 20, 32 << 20):
            manifest["pool_bytes"] = budget
            reopened.write_text(json.dumps(manifest))
            for mode in ("fixed", "elastic"):
                refused = budget == 32 << 20 and mode == "fixed"
                result = run(binary, reopened, root / f"reopened-{budget}-{mode}", mode)
                assert result.returncode == int(refused), (result.stdout, result.stderr)
                report = json.loads(result.stdout)
                assert report["all_results_match"] is not refused, report
                assert report["fixture_setup_pool_bytes"] == 256 << 20, report
                assert report["governor_budget_before_warmup"] == budget, report
                if refused:
                    for sample in report["samples"]:
                        assert sample["status"] == "resource_refused", sample
                        refusal = sample["refusal"]
                        assert refusal["kind"] == "memory_admission", refusal
                        assert refusal["code"] == "memory_saturated", refusal
                        assert refusal["available"] == budget, refusal
        manifest.update(max_read_result_payload_bytes=1 << 20, batch_payload_bytes=1 << 20,
                        max_spill_runs=256)
        reopened.write_text(json.dumps(manifest))
        for mode in ("fixed", "elastic"):
            result = run(binary, reopened, root / f"reopened-tuned-{mode}", mode)
            assert result.returncode == 0, (result.stdout, result.stderr)
            report = json.loads(result.stdout)
            assert report["all_results_match"] is True, report
            assert report["max_read_result_payload_bytes"] == 1 << 20, report
            assert report["batch_payload_bytes"] == 1 << 20, report
            assert report["max_spill_runs"] == 256, report
            assert report["governor_budget_before_warmup"] == 32 << 20, report
        manifest["fixture_setup_pool_bytes"] = (32 << 20) - 1
        reopened.write_text(json.dumps(manifest))
        invalid_setup = root / "invalid-setup-cap"
        result = run(binary, reopened, invalid_setup, "fixed")
        assert result.returncode != 0 and not invalid_setup.exists(), result
        manifest.update(fixture_setup_pool_bytes=256 << 20, hard_bytes=64 << 20)
        reopened.write_text(json.dumps(manifest))
        invalid_domain = root / "invalid-query-domain"
        result = run(binary, reopened, invalid_domain, "elastic")
        assert result.returncode != 0 and not invalid_domain.exists(), result
        assert "elastic hard_bytes exceeds pool_bytes" in result.stderr, result
        manifest = json.loads(source.read_text())
        manifest.update(hard_bytes=4096, initial_bytes=4096,
                        queries=["MATCH (a:Probe), (b:Probe), (c:Probe) RETURN a.position AS a, b.position AS b, c.position AS c ORDER BY a, b, c"],
                        expected_sha256=[digest(["a", "b", "c"],
                            [(a, b, c) for a in range(3) for b in range(3) for c in range(3)])])
        limited = root / "resource-limit.json"
        limited.write_text(json.dumps(manifest))
        for mode in ("fixed", "elastic"):
            result = run(binary, limited, root / f"resource-limit-{mode}", mode)
            assert result.returncode == 1, (result.stdout, result.stderr)
            report = json.loads(result.stdout)
            assert report["all_results_match"] is False, report
            assert len(report["samples"]) == 2, report
            for sample in report["samples"]:
                assert sample["status"] == "resource_refused", sample
                assert sample["refusal"]["kind"] == "resource_budget", sample
                assert sample["refusal"]["resource"] == "memory_bytes", sample
                assert sample["refusal"]["budget"] == 4096, sample
                assert sample["error"], sample
        # Existing paths must refuse without adopting an earlier fixture.
        result = run(binary, source, root / "fixed", "fixed")
        assert result.returncode != 0, result
        manifest = json.loads(source.read_text())
        manifest["expected_sha256"] = ["0" * 64]
        wrong = root / "wrong.json"
        wrong.write_text(json.dumps(manifest))
        result = run(binary, wrong, root / "mismatch", "elastic")
        assert result.returncode == 1, result.stderr
        report = json.loads(result.stdout)
        assert report["all_results_match"] is False, report
        assert all(sample["status"] == "semantic_mismatch" and "actual" in sample
                   for sample in report["samples"]), report
        manifest["queries"] = ["THIS IS NOT CYPHER"]
        wrong.write_text(json.dumps(manifest))
        result = run(binary, wrong, root / "query-error", "elastic")
        assert result.returncode == 1, result.stderr
        report = json.loads(result.stdout)
        assert len(report["samples"]) == 2, report
        assert all(sample["status"] == "error" and sample["error"]
                   for sample in report["samples"]), report
    print("query probe CLI contracts passed; no performance claim")


if __name__ == "__main__":
    main()
