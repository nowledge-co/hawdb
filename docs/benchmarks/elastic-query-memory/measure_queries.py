# Copyright 2026 Nowledge
# SPDX-License-Identifier: Apache-2.0
"""Sequential fresh-process query comparison with atomic, source-bound receipts."""
import argparse
import hashlib
import json
import math
import pathlib
import platform
import subprocess

from measure import paired_change


def sha256(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


def percentile(values, fraction):
    if not values:
        raise ValueError("empty latency inventory")
    return sorted(values)[math.ceil(len(values) * fraction) - 1]


def summarize(report, manifest, mode, allow_resource_refusals=False):
    if report["protocol"] != "elastic-query-probe-v1" or report["mode"] != mode:
        raise ValueError("probe identity mismatch")
    if report["manifest_sha256"] != sha256(manifest):
        raise ValueError("probe manifest mismatch")
    definition = json.loads(manifest.read_text())
    if definition.get("fixture_setup_pool_bytes") is not None:
        if (report.get("fixture_setup_pool_bytes") != definition["fixture_setup_pool_bytes"]
                or report.get("governor_budget_before_warmup") != definition["pool_bytes"]):
            raise ValueError("probe setup or measured governor budget mismatch")
    if (definition.get("max_read_result_payload_bytes") is not None
            and report.get("max_read_result_payload_bytes") != definition["max_read_result_payload_bytes"]):
        raise ValueError("probe result limit mismatch")
    if (definition.get("batch_payload_bytes") is not None
            and report.get("batch_payload_bytes") != definition["batch_payload_bytes"]):
        raise ValueError("probe batch limit mismatch")
    if (definition.get("max_spill_runs") is not None
            and report.get("max_spill_runs") != definition["max_spill_runs"]):
        raise ValueError("probe spill-run limit mismatch")
    if "elastic_quantum_bytes" in definition:
        expected_quantum = None if mode == "fixed" else definition["elastic_quantum_bytes"]
        if "elastic_quantum_bytes" not in report or report["elastic_quantum_bytes"] != expected_quantum:
            raise ValueError("probe elastic quantum mismatch")
    samples = report["samples"]
    warmups = definition.get("warmup_iterations", 0)
    expected = {(worker, iteration) for worker in range(definition["concurrency"])
                for iteration in range(definition["iterations"] + warmups)}
    actual = [(sample["worker"], sample["iteration"]) for sample in samples]
    if len(actual) != len(set(actual)) or set(actual) != expected:
        raise ValueError("missing or duplicate query sample")
    refused = [sample for sample in samples if sample["status"] == "resource_refused"]
    allowed = {"completed", "resource_refused"} if allow_resource_refusals else {"completed"}
    if any(sample["status"] not in allowed for sample in samples):
        raise ValueError("failed or semantically mismatched query")
    if report["all_results_match"] is not (not refused):
        raise ValueError("inconsistent completion flag")
    for sample in refused:
        refusal = sample.get("refusal")
        if not sample.get("error") or not isinstance(refusal, dict) or refusal.get("kind") not in {
                "resource_budget", "memory_admission", "elastic_capacity", "elastic_hard_limit"}:
            raise ValueError("missing typed resource refusal")
    if report["resource_error"] is not None or not report.get("resources"):
        raise ValueError("missing resource interval")
    for sample in samples:
        mapping = definition.get("worker_queries", [])
        index = mapping[sample["worker"]] if mapping else (sample["worker"] + sample["iteration"]) % len(definition["queries"])
        if sample["query"] != index or (sample["status"] == "completed"
                and sample["sha256"] != definition["expected_sha256"][index]):
            raise ValueError("query/result identity mismatch")
        if sample["warmup"] != (sample["iteration"] < warmups) or sample["elapsed_ns"] <= 0:
            raise ValueError("invalid warmup or latency sample")
    measured = [sample for sample in samples if not sample["warmup"]]
    resources = report["resources"]
    wall = resources["wall_ns"]
    if wall <= 0:
        raise ValueError("invalid phase wall time")
    if refused:
        return {"attempts": len(measured),
                "completed_queries": sum(sample["status"] == "completed" for sample in measured),
                "refused_queries": sum(sample["status"] == "resource_refused" for sample in measured),
                "refused_attempts_including_warmup": len(refused),
                "allocator_instrumented": report["allocator_instrumented"],
                "timing_qualification": "excluded: resource refusals are not completed work"}
    summary = {"queries": len(measured), "phase_throughput": len(measured) * 1e9 / wall,
               "allocator_instrumented": report["allocator_instrumented"], "per_query": {}}
    before, after = resources["usage_before"], resources["usage_after"]
    if before is not None and after is not None:
        cpu = sum(after[key] - before[key] for key in ("user_us", "system_us"))
        if cpu <= 0:
            raise ValueError("invalid phase CPU delta")
        summary.update(phase_cpu_us_per_query=cpu / len(measured), lifetime_peak_rss=after["peak_rss_bytes"])
        validation = [sample.get("validation_cpu_ns") for sample in measured]
        if all(isinstance(value, int) and value >= 0 for value in validation):
            adjusted = cpu * 1000 - sum(validation)
            if adjusted <= 0:
                raise ValueError("validation CPU exceeds process CPU interval")
            summary["cpu_excluding_validation_us_per_query"] = adjusted / (1000 * len(measured))
    for query in range(len(definition["queries"])):
        values = [sample["elapsed_ns"] for sample in measured if sample["query"] == query]
        if not values:
            raise ValueError("query has no measured samples")
        summary["per_query"][str(query)] = {
            "samples": len(values), "p50_ns": percentile(values, .5),
            "p95_ns": percentile(values, .95), "p99_ns": percentile(values, .99),
            "p99_sample_floor_met": len(values) >= 1000,
        }
    return summary


def comparisons(records, modes):
    results = []
    cells = sorted({record["manifest"] for record in records})
    for cell in cells:
        groups = {mode: sorted([record for record in records if record["manifest"] == cell
                                and record["label"] == mode], key=lambda record: record["round"])
                  for mode in modes}
        for reference in ("baseline", "fixed"):
            for candidate in modes:
                if candidate in ("baseline", reference):
                    continue
                left, right = groups[reference], groups[candidate]
                if len(left) < 10 or len(left) != len(right):
                    continue
                if any("summary" not in record for record in left + right):
                    continue
                if any(record["summary"].get("refused_attempts_including_warmup", 0)
                       for record in left + right):
                    continue
                if any(record["summary"]["allocator_instrumented"] for record in left + right):
                    continue
                metrics = {}
                for metric in ("phase_throughput", "phase_cpu_us_per_query", "cpu_excluding_validation_us_per_query", "lifetime_peak_rss"):
                    if all(metric in record["summary"] for record in left + right):
                        metrics[metric] = paired_change([r["summary"][metric] for r in left],
                                                       [r["summary"][metric] for r in right])
                for query in left[0]["summary"]["per_query"]:
                    for metric in ("p50_ns", "p95_ns", "p99_ns"):
                        metrics[f"query_{query}_{metric}"] = paired_change(
                            [r["summary"]["per_query"][query][metric] for r in left],
                            [r["summary"]["per_query"][query][metric] for r in right])
                results.append({"manifest": cell, "reference": reference, "candidate": candidate,
                                "metrics": metrics,
                                "p99_sample_floor_met": all(
                                    q["p99_sample_floor_met"] for r in left + right
                                    for q in r["summary"]["per_query"].values())})
    return results


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--baseline", type=pathlib.Path, required=True)
    parser.add_argument("--candidate", type=pathlib.Path, required=True)
    parser.add_argument("--baseline-mode", default="fixed",
                        choices=("fixed", "elastic", "v2-benefit", "v2-graph", "v2-cache", "v2-full"),
                        help="record the actual baseline policy for same-policy optimization comparisons")
    parser.add_argument("--manifest", type=pathlib.Path, action="append", required=True)
    parser.add_argument("--output", type=pathlib.Path, required=True)
    parser.add_argument("--rounds", type=int, default=10)
    parser.add_argument("--timeout", type=int, default=600)
    parser.add_argument("--mode", action="append", choices=("fixed", "elastic", "v2-benefit", "v2-graph", "v2-cache", "v2-full"))
    parser.add_argument("--allow-resource-refusals", action="store_true",
                        help="retain typed refusals separately; exclude affected cells from timing comparisons")
    args = parser.parse_args()
    if args.rounds < 10 or args.timeout <= 0:
        parser.error("at least ten rounds and a positive timeout are required")
    modes = args.mode or ["fixed", "elastic", "v2-benefit", "v2-graph", "v2-cache", "v2-full"]
    if "fixed" not in modes or len(modes) != len(set(modes)):
        parser.error("include fixed exactly once; modes must be unique")
    manifests = [path.resolve(strict=True) for path in args.manifest]
    if len(manifests) != len(set(manifests)):
        parser.error("duplicate manifest")
    binaries = {"baseline": args.baseline.resolve(strict=True),
                **{mode: args.candidate.resolve(strict=True) for mode in modes}}
    args.output.mkdir()
    receipt = {"protocol": "elastic-query-campaign-v1", "platform": platform.platform(),
               "machine": platform.machine(), "rounds": args.rounds,
               "allow_resource_refusals": args.allow_resource_refusals,
               "baseline_mode": args.baseline_mode,
               "binaries": {str(path): sha256(path) for path in set(binaries.values())},
               "manifests": {str(path): json.loads(path.read_text()) for path in manifests},
               "manifest_sha256": {str(path): sha256(path) for path in manifests},
               "records": [], "complete": False, "comparisons": []}

    def save():
        temporary = args.output / "receipt.json.tmp"
        temporary.write_text(json.dumps(receipt, indent=2) + "\n")
        temporary.replace(args.output / "receipt.json")

    save()
    try:
        for cell, manifest in enumerate(manifests):
            for round_index in range(args.rounds):
                order = list(binaries)
                shift = round_index % len(order)
                for label in order[shift:] + order[:shift]:
                    mode = args.baseline_mode if label == "baseline" else label
                    fixture = args.output / f"fixture-{cell}-{round_index}-{label}"
                    command = [str(binaries[label]), str(manifest), str(fixture), mode]
                    record = {"manifest": str(manifest), "label": label, "round": round_index,
                              "command": command}
                    receipt["records"].append(record)
                    try:
                        if sha256(binaries[label]) != receipt["binaries"][str(binaries[label])] or sha256(manifest) != receipt["manifest_sha256"][str(manifest)]:
                            raise RuntimeError("binary or manifest changed during campaign")
                        result = subprocess.run(command, capture_output=True, text=True,
                                                timeout=args.timeout, check=False)
                        record.update(exit_code=result.returncode, stdout=result.stdout, stderr=result.stderr)
                        if sha256(binaries[label]) != receipt["binaries"][str(binaries[label])] or sha256(manifest) != receipt["manifest_sha256"][str(manifest)]:
                            raise RuntimeError("binary or manifest changed during process execution")
                        if result.returncode != 0 and not (args.allow_resource_refusals and result.returncode == 1):
                            raise RuntimeError("query probe failed; raw output retained")
                        report = json.loads(result.stdout)
                        record["summary"] = summarize(report, manifest, mode, args.allow_resource_refusals)
                        refused = record["summary"].get("refused_attempts_including_warmup", 0) > 0
                        if result.returncode != int(refused):
                            raise RuntimeError("probe exit code contradicts query outcomes")
                    except subprocess.TimeoutExpired as error:
                        record.update(error="timeout", stdout=error.stdout.decode() if isinstance(error.stdout, bytes) else error.stdout,
                                      stderr=error.stderr.decode() if isinstance(error.stderr, bytes) else error.stderr)
                        raise
                    except Exception as error:
                        record["error"] = str(error)
                        raise
                    finally:
                        save()
        receipt["comparisons"] = comparisons(receipt["records"], list(binaries))
        receipt["complete"] = True
    finally:
        save()
    print(args.output / "receipt.json")


if __name__ == "__main__":
    main()
