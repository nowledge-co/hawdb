#!/usr/bin/env bash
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

set -euo pipefail

python3 - "$@" <<'PY'
import os
import json
import re
from pathlib import Path
import subprocess
import sys
import tempfile

checker = str(Path(sys.argv[1]).resolve())
protocol_source = Path(sys.argv[2])
separator = sys.argv.index("--")
selected = sys.argv[3:separator]
manifest = sys.argv[separator + 1:]
expected = [
    "index_restart_cost",
    "integrity_checksum",
    "relational_index_access",
    "relational_index_page_cache",
    "relational_monotonic_append",
    "relational_oltp_mix",
]
assert selected == expected, (selected, expected)
assert manifest[7:13] == expected, "legacy group coverage must remain identical"
assert len(manifest) == len(set(manifest)), "benchmark manifest contains duplicates"

with tempfile.TemporaryDirectory(
    prefix="benchmark dispatch ", dir=os.environ.get("TEST_TMPDIR")
) as directory:
    root = Path(directory)
    # Validate producer/consumer protocol parity through the actual checker,
    # without paying for a complete fuzz campaign to discover report drift.
    protocols = re.findall(r'^pub const CAMPAIGN_PROTOCOL: &str = "([^"\n]+)";', protocol_source.read_text(encoding="utf-8"), re.M)
    assert len(protocols) == 1, "the actual producer must declare one campaign protocol"
    validator = Path(checker).read_text(encoding="utf-8").split("<<'PY'\n", 1)[1].split("\nPY", 1)[0]
    append = {"protocol":"hawdb-append-state-machine-fuzz-v1", "campaign_seed":7,
              "case_count":8, "steps_per_case":64, "success":True}
    storage = {"protocol":"hawdb-storage-parser-fuzz-v1", "seed":7,
               "requested_case_count":32, "failed_case_count":0, "success":True}
    optimizer = {"protocol":protocols[0], "seed":7, "requested_case_count":13,
        "failed_case_count":0, "success":True,
        "capability_coverage":{"protocol":"shiro-capabilities-v1", "complete":True,
            "power_loss_qualification":False, "families":{
                name:{"executed":count,"verified":count} for name,count in zip(
                    ["decimal_arithmetic","cypher_pipeline","cypher_binding_set","temporal_case","keyless_bag"],
                    [3,3,3,2,2])}},
        "sql_maintenance_coverage":{"attempted":13,"passed":13,"failed":0,
            "index_range_plans":1,"operations":{"overflow_rejection":13},
            "storage_profiles":{"memory":5,"disk_shadow":4,"disk_demand_paged":4},
            "recovery":{"initial_wal_replays":8,"checkpoint_reopens":24,"checkpoint_wal_replays":8}}}
    reports = [root / name for name in ("append.json","storage.json","optimizer.json")]
    def validate_report():
        for path,value in zip(reports,(append,storage,optimizer)):
            path.write_text(json.dumps(value),encoding="utf-8")
        return subprocess.run([sys.executable,"-",*map(str,reports)],input=validator,
            text=True,capture_output=True,timeout=10,check=False)
    checked = validate_report()
    assert checked.returncode == 0, checked.stderr
    optimizer["protocol"] = "unsupported-campaign-protocol"
    assert validate_report().returncode != 0, "unknown protocols must still fail"
    optimizer["protocol"] = protocols[0]
    optimizer["capability_coverage"]["complete"] = False
    assert validate_report().returncode != 0, "incomplete coverage must still fail"
    optimizer["capability_coverage"]["complete"] = True
    optimizer["sql_maintenance_coverage"]["failed"] = 1
    assert validate_report().returncode != 0, "failed maintenance must still fail"
    optimizer["sql_maintenance_coverage"]["failed"] = 0
    assert validate_report().returncode == 0

    calls = root / "calls.txt"
    runner = root / "runner"
    runner.write_text(
        '#!/usr/bin/env bash\n'
        'name="$(basename "$0")"\n'
        'echo "$name" >> "$HAWDB_SMOKE_TEST_CALLS"\n'
        'echo "output:$name"\n'
        'if [[ "$name" == "${HAWDB_SMOKE_TEST_FAIL:-}" ]]; then exit 17; fi\n',
        encoding="utf-8",
    )
    runner.chmod(0o755)
    executables = []
    for name in manifest:
        executable = root / f"hawdb_bench_{name}"
        executable.symlink_to(runner)
        executables.append(str(executable))

    def run(smoke, benchmarks=executables, fail=""):
        calls.write_text("", encoding="utf-8")
        env = dict(os.environ)
        env.update(
            TEST_TMPDIR=str(root / "tmp"),
            TEST_UNDECLARED_OUTPUTS_DIR=str(root / "outputs"),
            HAWDB_SMOKE_TEST_CALLS=str(calls),
            HAWDB_SMOKE_TEST_FAIL=fail,
        )
        result = subprocess.run(
            ["bash", checker, smoke, *([str(runner)] * 6), *benchmarks],
            env=env,
            text=True,
            capture_output=True,
            timeout=10,
            check=False,
        )
        return result, calls.read_text(encoding="utf-8").splitlines()

    result, legacy_calls = run("optimizer_group_2")
    assert result.returncode == 0, result.stderr
    assert legacy_calls == [f"hawdb_bench_{name}" for name in expected]
    individual_calls = []
    for name in selected:
        # Named dispatch must not depend on the positional group layout.
        result, observed = run(f"benchmark:{name}", list(reversed(executables)))
        assert result.returncode == 0, result.stderr
        assert observed == [f"hawdb_bench_{name}"], observed
        assert f"benchmark started: hawdb_bench_{name}" in result.stderr
        assert f"benchmark completed: hawdb_bench_{name}" in result.stderr
        outputs = list((root / "outputs").glob(f"*/hawdb_bench_{name}.txt"))
        assert outputs and all(
            path.read_text().strip() == f"output:hawdb_bench_{name}"
            for path in outputs
        )
        individual_calls.extend(observed)
    assert individual_calls == legacy_calls, "split must neither omit nor repeat benchmarks"

    result, observed = run("benchmark:not_in_manifest")
    assert result.returncode == 2 and not observed
    assert "unknown optimizer benchmark" in result.stderr
    result, observed = run(
        "benchmark:index_restart_cost", executables + [executables[7]]
    )
    assert result.returncode == 2 and not observed
    assert "duplicate optimizer benchmark" in result.stderr

    for name in selected:
        executable = f"hawdb_bench_{name}"
        result, observed = run(f"benchmark:{name}", fail=executable)
        assert result.returncode == 17, result.stderr
        assert observed == [executable]
        assert f"output:{executable}" in result.stderr
        assert f"benchmark failed: {executable} (exit 17)" in result.stderr
        assert "benchmark completed:" not in result.stderr
    result, observed = run("optimizer_group_2", fail="hawdb_bench_integrity_checksum")
    assert result.returncode == 17
    assert observed == [
        "hawdb_bench_index_restart_cost", "hawdb_bench_integrity_checksum"
    ]

print(
    "Benchmark dispatch: all six workloads preserved; "
    "selection, diagnostics and failures verified"
)
PY
