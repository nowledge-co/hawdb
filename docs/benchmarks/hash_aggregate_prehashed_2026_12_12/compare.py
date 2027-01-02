# Copyright 2026 Nowledge
# SPDX-License-Identifier: Apache-2.0

import argparse
import hashlib
import json
import pathlib
import statistics
import subprocess

parser = argparse.ArgumentParser()
parser.add_argument("--rounds", type=int, default=21)
parser.add_argument("--binary-dir", type=pathlib.Path, required=True)
parser.add_argument("--output", type=pathlib.Path, required=True)
args = parser.parse_args()
root = args.binary_dir
executables = {name: root / name for name in ("baseline", "candidate")}
metadata = {
    name: hashlib.sha256(path.read_bytes()).hexdigest()
    for name, path in executables.items()
}
samples = []
expected = {}
for round_index in range(args.rounds + 2):
    order = (
        ("baseline", "candidate") if round_index % 2 == 0 else ("candidate", "baseline")
    )
    for variant in order:
        output = subprocess.run(
            [str(executables[variant])], check=True, capture_output=True, text=True
        )
        for line in output.stdout.splitlines():
            row = json.loads(line)
            workload = row["workload"]
            expected.setdefault(workload, row["digest"])
            assert row["digest"] == expected[workload], (variant, row)
            if round_index >= 2:
                samples.append({"round": round_index - 2, "variant": variant, **row})
report = {
    "binary_sha256": metadata,
    "rounds": args.rounds,
    "samples": samples,
    "summary": [],
}
for workload in expected:
    timings = {
        variant: [
            row["ns_per_iter"]
            for row in samples
            if row["variant"] == variant and row["workload"] == workload
        ]
        for variant in executables
    }
    baseline = statistics.median(timings["baseline"])
    candidate = statistics.median(timings["candidate"])
    ratios = [new / old for old, new in zip(timings["baseline"], timings["candidate"])]
    report["summary"].append(
        {
            "workload": workload,
            "baseline_median_ns": baseline,
            "candidate_median_ns": candidate,
            "median_change_percent": 100 * (candidate / baseline - 1),
            "paired_median_change_percent": 100 * (statistics.median(ratios) - 1),
            "candidate_faster_pairs": sum(ratio < 1 for ratio in ratios),
            "pairs": len(ratios),
            "digest": expected[workload],
        }
    )
args.output.write_text(json.dumps(report, indent=2) + "\n")
print(json.dumps(report["summary"], indent=2))
