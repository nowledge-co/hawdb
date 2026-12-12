# Copyright 2026 Nowledge
# SPDX-License-Identifier: Apache-2.0

"""Sequential fresh-process probe comparison; no compilation or CI registration."""

import argparse
import hashlib
import json
from pathlib import Path
import platform
import random
import resource
import statistics
import subprocess


def paired_change(reference, candidate, resamples=2000, seed=42):
    """Percent change of medians with paired-round percentile bootstrap."""
    if len(reference) != len(candidate) or len(reference) < 10:
        raise RuntimeError("paired comparison requires at least ten complete rounds")
    if any(value <= 0 for value in reference) or any(value < 0 for value in candidate):
        raise RuntimeError("paired timing comparison requires valid positive reference times")
    rng = random.Random(seed)
    changes = []
    for _ in range(resamples):
        indices = rng.choices(range(len(reference)), k=len(reference))
        changes.append(100 * (statistics.median(candidate[i] for i in indices)
                             / statistics.median(reference[i] for i in indices) - 1))
    quantiles = statistics.quantiles(changes, n=40, method="inclusive")
    return {
        "paired_rounds": len(reference), "resamples": resamples, "seed": seed,
        "median_change_percent": 100 * (statistics.median(candidate)
                                         / statistics.median(reference) - 1),
        "percentile_95_interval": [quantiles[0], quantiles[-1]],
    }


def parse_metrics(stdout, scenario):
    metrics = {}
    for word in stdout.split():
        if "=" not in word:
            continue
        key, value = word.split("=", 1)
        if key in metrics:
            raise RuntimeError("duplicate probe metric: " + key)
        try:
            value = int(value)
        except ValueError:
            pass
        metrics[key] = value
    if metrics.get("scenario") != scenario:
        raise RuntimeError("probe scenario does not match requested scenario")
    for key in ("checksum", "elapsed_us"):
        if not isinstance(metrics.get(key), int):
            raise RuntimeError("missing or invalid probe metric: " + key)
    if metrics["elapsed_us"] < 0:
        raise RuntimeError("negative elapsed time")
    if {"mode", "iteration", "cpu_us", "command", "stdout", "stderr"} & metrics.keys():
        raise RuntimeError("probe metric conflicts with receipt metadata")
    return metrics


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--baseline", type=Path, required=True)
    parser.add_argument("--candidate", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--iterations", type=int, default=20)
    parser.add_argument("--include-baseline-elastic", action="store_true",
                        help="also measure an older elastic implementation")
    parser.add_argument("--scenario", action="append", choices=[
        "small", "in-memory", "wide", "many", "concurrent",
    ])
    args = parser.parse_args()
    if args.iterations < 10:
        parser.error("at least ten measured iterations are required")
    scenarios = args.scenario or ["small", "in-memory", "wide", "many", "concurrent"]
    if len(set(scenarios)) != len(scenarios):
        parser.error("each scenario must be selected only once")
    binaries = {"baseline": args.baseline.resolve(), "fixed": args.candidate.resolve(),
                "elastic": args.candidate.resolve()}
    if args.include_baseline_elastic:
        binaries["baseline-elastic"] = args.baseline.resolve()
    receipt = {"binary_sha256": {str(p): hashlib.sha256(p.read_bytes()).hexdigest()
                                 for p in set(binaries.values())}, "records": [],
               "platform": platform.platform(), "machine": platform.machine(),
               "iterations": args.iterations, "scenarios": scenarios}
    args.output.parent.mkdir(parents=True, exist_ok=True)

    def save():
        temporary = args.output.with_suffix(args.output.suffix + ".tmp")
        temporary.write_text(json.dumps(receipt, indent=2) + "\n")
        temporary.replace(args.output)

    try:
        for scenario in scenarios:
            for iteration in range(-2, args.iterations):
                order = list(binaries)
                shift = iteration % len(order)
                for mode in order[shift:] + order[:shift]:
                    command = [str(binaries[mode]), scenario]
                    if mode in ("elastic", "baseline-elastic"):
                        command.append("--elastic")
                    receipt["in_progress"] = {"mode": mode, "iteration": iteration,
                                              "scenario": scenario, "command": command}
                    save()
                    before = resource.getrusage(resource.RUSAGE_CHILDREN)
                    result = subprocess.run(command, text=True, capture_output=True,
                                            timeout=60, check=True)
                    after = resource.getrusage(resource.RUSAGE_CHILDREN)
                    receipt["in_progress"].update(stdout=result.stdout, stderr=result.stderr)
                    metrics = parse_metrics(result.stdout, scenario)
                    receipt["records"].append({"mode": mode, "iteration": iteration,
                        "command": command, "stdout": result.stdout, "stderr": result.stderr,
                        "cpu_us": round((after.ru_utime + after.ru_stime - before.ru_utime
                                         - before.ru_stime) * 1e6), **metrics})
                    del receipt["in_progress"]
                    save()
            save()
            print("finished", scenario, flush=True)
        receipt["summary"] = {}
        receipt["paired_comparisons"] = {}
        for scenario in scenarios:
            rows = [r for r in receipt["records"]
                    if r["scenario"] == scenario and r["iteration"] >= 0]
            if len({r["checksum"] for r in rows}) != 1:
                raise RuntimeError("result checksum changed in " + scenario)
            summary = {}
            for mode in binaries:
                selected = [r for r in rows if r["mode"] == mode]
                summary[mode] = {key: statistics.median(r[key] for r in selected)
                    for key in ["elapsed_us", "cpu_us", "heap_growth_bytes", "allocations",
                                "spill_bytes", "spill_runs", "ledger_peak_bytes", "worker_elapsed_us"]
                    if all(key in r for r in selected)}
            receipt["summary"][scenario] = summary
            comparisons = {}
            for reference, candidate in (("baseline", "fixed"), ("fixed", "elastic")):
                left = sorted((r for r in rows if r["mode"] == reference),
                              key=lambda r: r["iteration"])
                right = sorted((r for r in rows if r["mode"] == candidate),
                               key=lambda r: r["iteration"])
                for metric in ("worker_elapsed_us", "elapsed_us", "cpu_us"):
                    if all(metric in r for r in left + right):
                        comparisons[f"{candidate}_vs_{reference}:{metric}"] = paired_change(
                            [r[metric] for r in left], [r[metric] for r in right])
            receipt["paired_comparisons"][scenario] = comparisons
        save()
        print(json.dumps(receipt["summary"], indent=2))
    except (subprocess.SubprocessError, RuntimeError, OSError, KeyboardInterrupt) as error:
        receipt["failure"] = repr(error)
        stderr = getattr(error, "stderr", None)
        receipt["failure_stderr"] = stderr.decode(errors="replace") if isinstance(stderr, bytes) else stderr
        stdout = getattr(error, "stdout", None)
        receipt["failure_stdout"] = stdout.decode(errors="replace") if isinstance(stdout, bytes) else stdout
        save()
        raise


if __name__ == "__main__":
    main()
