#!/usr/bin/env python3
# Copyright 2026 Nowledge
# SPDX-License-Identifier: Apache-2.0

r"""Reject Rust (libtest) test output that is incomplete.

A test process can stop printing and still exit 0 (#2060), so a zero exit
status alone does not qualify a Rust test run. Every top-level libtest block

    running N tests
    ...
    test result: ok. P passed; F failed; I ignored; M measured; X filtered out

must be closed by a summary with F == 0 and P + I + M == N, and a Rust test log
with no `running N tests` line is a failure.

Tests may re-run their own binary (for example `--exact <name> --nocapture`),
so child blocks can appear, interleave or be garbled inside an outer block, and
a deliberately killed child never prints its summary. Summaries close the most
recent open block with the same test count (stack-style); blocks still open
when an enclosing block closes are nested children and are discarded. Only the
outer blocks qualify the run, and their counts are what the --require-passed
and --expect-passed options use. A remaining limit: an outer block of one test
whose one-test child printed a summary just before truncation is
indistinguishable from a complete run.

Modes (stdlib only; Linux, macOS and Windows):

  run [OPTIONS] -- COMMAND...   Run COMMAND (e.g. `cargo test ...`), tee its
                                combined output, preserve a non-zero exit and
                                otherwise check the output as one run. Cargo's
                                `Running`/`Doc-tests` lines delimit binaries.
  files [OPTIONS] LOG...        Check LOG files together as one run.
  dir [OPTIONS] DIRECTORY...    Offline: check every matching log (default
                                test.log) independently and print a per-file
                                report. Logs without libtest output are
                                reported as SKIP unless --strict.
  bazel --bep FILE [OPTIONS]    Check the test.log of every Rust test result in
                                a Bazel --build_event_json_file. Rust targets
                                are those whose BEP kind is rust_test plus any
                                --rust-target/--rust-targets-file labels (for
                                example sh_test wrappers of Rust binaries).
                                Each shard/attempt log is checked on its own;
                                --require-passed/--expect-passed apply to the
                                sum over the shards of each target run.
  bazel --testlogs DIR --rust-target LABEL...
                                The same without BEP, from bazel-testlogs.

Cached Bazel results are still checked when their test.log is available
locally: a cached PASSED result may have been produced by a run that never
applied this check (another job sharing the cache, or a run from before this
check existed), and re-reading a log is cheap. A cached result whose log is
not available locally fails: a truncated run that exited 0 is a cached PASS
that would otherwise be skipped forever. With a remote cache, download the
logs (e.g. --remote_download_regex='.*/test\.log$'). Only local/offline use
should pass --allow-missing-cached-logs, which reports and skips them; the
final line counts how many were skipped.
"""

import argparse
import json
import os
from pathlib import Path
import re
import subprocess
import sys
import urllib.parse
import urllib.request

ANSI = re.compile(r"\x1b(?:\[[0-9;?]*[A-Za-z]|[()][A-Z0-9])")
# Interleaved child output can glue blocks together ("...testrunning 1 test").
RUNNING = re.compile(r"(?:^|(?<=\s)|(?<=test))running (\d+) tests?(?=\s*$|running )")
RESULT = re.compile(
    r"test result: (ok|FAILED)\. (\d+) passed; (\d+) failed;"
    r"(?: (\d+) ignored;)?(?: (\d+) measured;)?"
)
# Cargo starts each test binary with one of these status lines.
CARGO_BINARY = re.compile(r"^\s+(?:Running|Doc-tests) \S")


class Summary:
    def __init__(self, line, status, passed, failed, ignored, measured):
        self.line = line
        self.status = status
        self.passed = passed
        self.failed = failed
        self.ignored = ignored
        self.measured = measured

    @property
    def total(self):
        return self.passed + self.failed + self.ignored + self.measured


class Block:
    def __repr__(self):
        return f"'running {self.count} test{'' if self.count == 1 else 's'}'"

    def __init__(self, line, count, top_level):
        self.line = line
        self.count = count
        self.top_level = top_level
        self.summary = None


class Report:
    """Outcome of checking one log (or one combined run)."""

    def __init__(self, name):
        self.name = name
        self.blocks = []  # closed or open top-level blocks
        self.errors = []
        self.libtest = False

    @property
    def passed(self):
        return sum(b.summary.passed for b in self.blocks if b.summary)

    @property
    def ignored(self):
        return sum(b.summary.ignored for b in self.blocks if b.summary)

    @property
    def tests(self):
        return sum(b.count for b in self.blocks)


def _segment_end(report, stack, last):
    if not stack:
        return
    outer = stack[0]
    # A deliberately killed child with the parent's test count can claim the
    # parent's summary; the last summary of a binary belongs to its outer block.
    if (last is not None and last[1].total == outer.count
            and last[0].top_level is False and last[2] is outer):
        outer.summary = last[1]
        _check_closed(report, outer)
        return
    report.errors.append(
        f"line {outer.line}: {outer!r} has no "
        "'test result:' summary (output truncated or the process stopped)")


def _check_closed(report, block):
    summary = block.summary
    if summary.status != "ok" or summary.failed:
        report.errors.append(
            f"line {summary.line}: test result {summary.status} with "
            f"{summary.failed} failed")
    elif summary.total != block.count:
        report.errors.append(
            f"line {summary.line}: summary accounts for {summary.total} tests "
            f"(passed+failed+ignored+measured) but line {block.line} announced "
            f"{block!r}")


def check_text(text, name="<output>"):
    """Check libtest output. Returns a Report."""
    report = Report(name)
    stack = []
    last = None  # (block, summary, outer) of the latest summary in a segment
    for number, raw in enumerate(text.splitlines(), 1):
        line = ANSI.sub("", raw).rstrip("\r")
        if CARGO_BINARY.match(line):
            _segment_end(report, stack, last)
            stack, last = [], None
            continue
        events = [(m.start(), "run", m) for m in RUNNING.finditer(line)]
        events += [(m.start(), "result", m) for m in RESULT.finditer(line)]
        for _, kind, match in sorted(events, key=lambda event: event[0]):
            if kind == "run":
                report.libtest = True
                block = Block(number, int(match.group(1)), not stack)
                if block.top_level:
                    report.blocks.append(block)
                stack.append(block)
                continue
            status, passed, failed, ignored, measured = match.groups()
            summary = Summary(number, status, int(passed), int(failed),
                              int(ignored or 0), int(measured or 0))
            if not stack:
                report.errors.append(
                    f"line {number}: 'test result:' without a preceding "
                    "'running N tests' line")
                continue
            index = len(stack) - 1
            for candidate in range(len(stack) - 1, -1, -1):
                if stack[candidate].count == summary.total:
                    index = candidate
                    break
            block = stack[index]
            outer = stack[0]
            del stack[index:]
            block.summary = summary
            last = (block, summary, outer)
            if block.top_level:
                _check_closed(report, block)
                last = None
    _segment_end(report, stack, last)
    if not report.libtest:
        report.errors.append("no 'running N tests' line: not a complete Rust test log")
    return report


def read_text(path):
    return Path(path).read_bytes().decode("utf-8", errors="replace")


def require_counts(errors, name, passed, ignored, args):
    if args.expect_passed is not None:
        if passed != args.expect_passed or ignored:
            errors.append(
                f"{name}: expected exactly {args.expect_passed} passed and 0 "
                f"ignored, got {passed} passed and {ignored} ignored")
    elif args.require_passed and passed < 1:
        errors.append(f"{name}: no test passed (required selection executed nothing)")


def print_report(report, verbose=True):
    if report.errors:
        print(f"FAIL {report.name}", flush=True)
        for error in report.errors:
            print(f"  {error}", flush=True)
    elif verbose:
        print(f"PASS {report.name}: {len(report.blocks)} libtest block(s), "
              f"{report.tests} tests, {report.passed} passed")


def check_run(text, name, args):
    report = check_text(text, name)
    if not report.errors:
        require_counts(report.errors, name, report.passed, report.ignored, args)
    print_report(report)
    return 1 if report.errors else 0


def command_run(args):
    command = args.command
    if command and command[0] == "--":
        command = command[1:]
    if not command:
        print("run: missing command", file=sys.stderr)
        return 64
    try:
        process = subprocess.Popen(command, stdout=subprocess.PIPE, stderr=subprocess.STDOUT)
    except OSError as error:
        print(f"run: cannot start {command[0]}: {error}", file=sys.stderr)
        return 127
    chunks = []
    sys.stdout.flush()
    out = sys.stdout.buffer
    log = open(args.log, "wb") if args.log else None
    try:
        while True:
            chunk = process.stdout.read1(65536)
            if not chunk:
                break
            chunks.append(chunk)
            out.write(chunk)
            out.flush()
            if log:
                log.write(chunk)
    finally:
        if log:
            log.close()
    status = process.wait()
    if status != 0:
        return status if 0 < status < 256 else 1
    text = b"".join(chunks).decode("utf-8", errors="replace")
    return check_run(text, " ".join(command), args)


def command_files(args):
    text = "\n".join(read_text(path) for path in args.logs)
    return check_run(text, ", ".join(args.logs), args)


def command_dir(args):
    failures = checked = skipped = 0
    for directory in args.directories:
        for path in sorted(Path(directory).rglob(args.name)):
            if not path.is_file():
                continue
            report = check_text(read_text(path), str(path))
            if not report.libtest and not args.strict:
                skipped += 1
                print(f"SKIP {path}: no libtest output")
                continue
            checked += 1
            if not report.errors:
                require_counts(report.errors, str(path), report.passed, report.ignored, args)
            print_report(report)
            failures += bool(report.errors)
    print(f"checked {checked} log(s), {failures} failed, {skipped} skipped without libtest output")
    if checked == 0 and not skipped:
        print("no logs found", file=sys.stderr)
        return 1
    return 1 if failures else 0


def uri_path(uri):
    parsed = urllib.parse.urlparse(uri)
    if parsed.scheme != "file":
        return None
    return Path(urllib.request.url2pathname(parsed.path))


def label_directory(label):
    """//pkg:name -> pkg/name; @repo//pkg:name -> external/repo/pkg/name."""
    repository, _, rest = label.partition("//")
    package, _, name = rest.partition(":")
    if not name:
        name = package.rsplit("/", 1)[-1]
    parts = []
    repository = repository.lstrip("@")
    if repository:
        parts += ["external", repository]
    if package:
        parts.append(package)
    parts.append(name)
    return Path(*parts)


def normalize_label(label):
    label = label.strip()
    if label.startswith("@@//") or label.startswith("@//"):
        label = label[label.index("//"):]
    if ":" not in label.partition("//")[2]:
        label = label + ":" + label.rsplit("/", 1)[-1]
    return label


def load_rust_targets(args):
    targets = {normalize_label(label) for label in args.rust_target}
    for file in args.rust_targets_file:
        for line in Path(file).read_text().splitlines():
            if line.strip() and not line.startswith("#"):
                targets.add(normalize_label(line.split()[-1]))
    return targets


def bep_results(path, kinds):
    """Return (rust labels, results) from a BEP JSON file.

    results: list of dicts with label, run, shard, attempt, status, cached, log.
    """
    labels = set()
    results = []
    with open(path, encoding="utf-8") as stream:
        for line in stream:
            if not line.strip():
                continue
            event = json.loads(line)
            identifier = event.get("id", {})
            if "targetConfigured" in identifier:
                kind = event.get("configured", {}).get("targetKind", "")
                if kind.split(" ")[0] in kinds:
                    labels.add(normalize_label(identifier["targetConfigured"]["label"]))
            elif "testResult" in identifier:
                key = identifier["testResult"]
                result = event.get("testResult", {})
                log = None
                for output in result.get("testActionOutput", []):
                    if output.get("name") == "test.log":
                        log = output.get("uri")
                execution = result.get("executionInfo", {})
                results.append({
                    "label": normalize_label(key["label"]),
                    "run": key.get("run", 1),
                    "shard": key.get("shard", 1),
                    "attempt": key.get("attempt", 1),
                    "status": result.get("status", "NO_STATUS"),
                    "cached": bool(result.get("cachedLocally") or execution.get("cachedRemotely")),
                    "log": log,
                })
    return labels, results


def testlogs_results(testlogs, labels):
    results = []
    for label in sorted(labels):
        directory = Path(testlogs) / label_directory(label)
        shards = sorted(directory.glob("shard_*_of_*/test.log"))
        logs = shards or [directory / "test.log"]
        for index, log in enumerate(logs, 1):
            results.append({"label": label, "run": 1, "shard": index, "attempt": 1,
                            "status": "PASSED",
                            "cached": False, "log": log.as_uri() if log.is_file() else None,
                            "missing": str(log)})
    return results


def command_bazel(args):
    explicit = load_rust_targets(args)
    if args.bep:
        bep_labels, results = bep_results(args.bep, set(args.rust_kind))
        labels = bep_labels | explicit
        # Listed wrappers that this invocation did not build are not missing.
        expected = bep_labels | (explicit & {r["label"] for r in results})
        results = [r for r in results if r["label"] in labels]
        if args.testlogs:
            seen = {r["label"] for r in results}
            results += testlogs_results(args.testlogs, explicit - seen)
    elif args.testlogs:
        labels = explicit
        if not labels:
            print("bazel: --testlogs needs --rust-target or --rust-targets-file", file=sys.stderr)
            return 64
        results = testlogs_results(args.testlogs, labels)
        expected = labels
    else:
        print("bazel: needs --bep or --testlogs", file=sys.stderr)
        return 64

    errors = []
    totals = {}
    skipped_cached = 0
    for result in sorted(results, key=lambda r: (r["label"], r["run"], r["shard"], r["attempt"])):
        name = result["label"]
        if result.get("shard", 1) > 1 or any(
                r["label"] == name and r["shard"] > 1 for r in results):
            name += f" shard {result['shard']}"
        if result["attempt"] > 1:
            name += f" attempt {result['attempt']}"
        if result["status"] != "PASSED":
            # Bazel already fails the command; flaky earlier attempts are
            # superseded by the passing attempt checked here.
            print(f"SKIP {name}: Bazel status {result['status']}")
            continue
        path = uri_path(result["log"]) if result["log"] else None
        if path is None or not path.is_file():
            message = f"{name}: test.log not available locally ({result['log'] or result.get('missing')})"
            if result["cached"] and args.allow_missing_cached_logs:
                skipped_cached += 1
                print(f"SKIP {message}; cached result")
                continue
            errors.append(message)
            print(f"FAIL {message}", flush=True)
            continue
        report = check_text(read_text(path), f"{name}{' (cached)' if result['cached'] else ''}")
        print_report(report)
        errors += [f"{name}: {e}" for e in report.errors]
        key = (result["label"], result["run"])
        passed, ignored = totals.get(key, (0, 0))
        totals[key] = (passed + report.passed, ignored + report.ignored)

    for (label, run), (passed, ignored) in sorted(totals.items()):
        before = len(errors)
        require_counts(errors, label + (f" run {run}" if run > 1 else ""), passed, ignored, args)
        for error in errors[before:]:
            print(f"FAIL {error}", flush=True)
    missing = expected - {r["label"] for r in results}
    for label in sorted(missing):
        print(f"WARN {label}: Rust test target has no test result in this invocation")
    print(f"checked {sum(1 for _ in totals)} Rust test target run(s), {len(errors)} error(s), "
          f"{skipped_cached} cached result(s) skipped without a local test.log")
    return 1 if errors else 0


def main(argv=None):
    parser = argparse.ArgumentParser(
        description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    commands = parser.add_subparsers(dest="mode", required=True)

    def counts(sub):
        group = sub.add_mutually_exclusive_group()
        group.add_argument("--require-passed", action="store_true",
                           help="require at least one passed test (per target for bazel)")
        group.add_argument("--expect-passed", type=int, metavar="N",
                           help="require exactly N passed and 0 ignored tests")

    run = commands.add_parser("run", help="run a command and check its output")
    counts(run)
    run.add_argument("--log", help="also write the combined output to this file")
    run.add_argument("command", nargs=argparse.REMAINDER)

    files = commands.add_parser("files", help="check log files as one run")
    counts(files)
    files.add_argument("logs", nargs="+")

    directory = commands.add_parser("dir", help="check every log below directories")
    counts(directory)
    directory.add_argument("--name", default="test.log", help="file name glob (default test.log)")
    directory.add_argument("--strict", action="store_true",
                           help="fail logs without libtest output instead of skipping them")
    directory.add_argument("directories", nargs="+")

    bazel = commands.add_parser("bazel", help="check Rust test logs of a Bazel invocation")
    counts(bazel)
    bazel.add_argument("--bep", help="--build_event_json_file output")
    bazel.add_argument("--testlogs", help="bazel-testlogs directory")
    bazel.add_argument("--rust-kind", action="append", default=["rust_test"],
                       help="BEP rule kind treated as Rust (default rust_test)")
    bazel.add_argument("--rust-target", action="append", default=[], metavar="LABEL")
    bazel.add_argument("--rust-targets-file", action="append", default=[], metavar="FILE",
                       help="labels, one per line (bazel query output is accepted)")
    bazel.add_argument("--allow-missing-cached-logs", action="store_true",
                       help="SKIP (instead of FAIL) cached results whose test.log is not "
                            "available locally; for local/offline use only")
    bazel.add_argument("--require-cached-logs", action="store_true",
                       help="deprecated no-op: missing cached logs fail by default")

    args = parser.parse_args(argv)
    return {"run": command_run, "files": command_files, "dir": command_dir,
            "bazel": command_bazel}[args.mode](args)


if __name__ == "__main__":
    sys.exit(main())
