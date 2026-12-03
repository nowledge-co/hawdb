#!/usr/bin/env python3
# Copyright 2026 Nowledge
# SPDX-License-Identifier: Apache-2.0

import contextlib
import importlib.util
import io
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile
import textwrap
import unittest

SCRIPTS = Path(__file__).absolute().parent
CHECKER = SCRIPTS / "check-rust-test-summaries.py"
spec = importlib.util.spec_from_file_location("summaries", CHECKER)
summaries = importlib.util.module_from_spec(spec)
spec.loader.exec_module(summaries)


def log(text):
    return textwrap.dedent(text).lstrip("\n")


COMPLETE = log("""
    running 3 tests
    test a ... ok
    test b ... ok
    test c ... ignored

    test result: ok. 2 passed; 0 failed; 1 ignored; 0 measured; 7 filtered out; finished in 0.01s
""")

# The #2060 Windows excerpt: 6 of 26 tests printed, no summary, exit 0.
TRUNCATED = log("""
    exec ${PAGER:-/usr/bin/less} "$0" || exit 1
    Executing tests from //:hawdb_unit_test_binary
    -----------------------------------------------------------------------------

    running 26 tests
    test api::retained_query::node::tests::cancelled_consumed_snapshot_refuses_before_retained_admission_and_releases_its_pin ... ok
    test api::retained_query::node::tests::a ... ok
    test api::retained_query::node::tests::b ... ok
    test api::retained_query::node::tests::c ... ok
    test api::retained_query::node::tests::d ... ok
    test api::retained_query::node::tests::e ... ok
    test api::retained_query::node::tests::consumed_snapshot_preserves_old_indexed_row_and_releases_the_reader_pin ... ==========
""")

# Real output of `cargo test -p hawdb-storage --lib -- publication_lock_contract
# --nocapture`: four parents each re-run the binary with `--exact <child>
# --nocapture`, so child blocks interleave and two child summaries are garbled.
NESTED_INTERLEAVED = log("""
        Finished `test` profile [optimized] target(s) in 0.03s
         Running unittests src/lib.rs (target/debug/deps/hawdb_storage-92bc606c753f3db5)

    running 4 tests

    running 1 test

    running 1 test

    running 1 test

    running 1 test
    test file_lock_tests::child_contends_for_publication_lock ... oktest file_lock_tests::child_contends_for_publication_lock ...
    ok


    test result: test result: okok. 1 passed; 0 failed; 0 ignored; 0 measured; 2565 filtered out. 1 passed; 0 failed; 0 ignored; 0 measured; 2565 filtered out; finished in 0.00s; finished in 0.00s



    test file_lock_tests::child_contends_for_publication_lock ... ok
    test file_lock_tests::child_contends_for_publication_lock ...
    test result: okok
    . 1 passed; 0 failed; 0 ignored; 0 measured; 2565 filtered out; finished in 0.00s


    test result: ok. 1 passed; 0 failed; 0 ignored; 0 measured; 2565 filtered out; finished in 0.00s

    test relational::overflow::publication::publisher::lock_tests::publication_lock_contract ... ok
    test relational::row_page::delta::builder::lock_tests::publication_lock_contract ... ok
    test relational::index_shadow::lock_tests::publication_lock_contract ... ok
    test relational::row_page::publication::publisher::lock_tests::publication_lock_contract ... ok

    test result: ok. 4 passed; 0 failed; 0 ignored; 0 measured; 2562 filtered out; finished in 0.04s
""")

# Real output of `cargo test -p hawdb-storage --lib --
# ownership::tests::rejects_lease_held_by_another_process
# ownership::tests::child_holds --nocapture` (ordered child block).
NESTED_ORDERED = log("""
         Running unittests src/lib.rs (target/debug/deps/hawdb_storage-92bc606c753f3db5)

    running 2 tests
    test ownership::tests::child_holds_database_directory_lease ... ok

    running 1 test
    test ownership::tests::child_holds_database_directory_lease ... ok

    test result: ok. 1 passed; 0 failed; 0 ignored; 0 measured; 2565 filtered out; finished in 0.01s

    test ownership::tests::rejects_lease_held_by_another_process ... ok

    test result: ok. 2 passed; 0 failed; 0 ignored; 0 measured; 2564 filtered out; finished in 0.01s
""")

FILTERED_EMPTY = log("""
    running 0 tests

    test result: ok. 0 passed; 0 failed; 0 ignored; 0 measured; 12 filtered out; finished in 0.00s
""")


def errors(text):
    return summaries.check_text(text).errors


def quiet(function, *args):
    with contextlib.redirect_stdout(io.StringIO()) as output:
        status = function(*args)
    return status, output.getvalue()


class TextTests(unittest.TestCase):
    def test_complete_run_passes(self):
        report = summaries.check_text(COMPLETE)
        self.assertEqual(report.errors, [])
        self.assertEqual((report.passed, report.ignored, report.tests), (2, 1, 3))

    def test_truncated_mid_test_fails(self):
        self.assertIn("has no 'test result:' summary", errors(TRUNCATED)[0])

    def test_missing_summary_and_missing_block_fail(self):
        self.assertTrue(errors("running 5 tests\ntest a ... ok\n"))
        self.assertIn("no 'running N tests' line", errors("Finished\n")[0])
        self.assertIn("no 'running N tests' line", errors("")[0])
        self.assertIn("without a preceding", errors(
            "test result: ok. 1 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out\n")[0])

    def test_failed_tests_fail(self):
        failed = COMPLETE.replace("test result: ok. 2 passed; 0 failed",
                                  "test result: FAILED. 1 passed; 1 failed")
        self.assertIn("FAILED with 1 failed", errors(failed)[0])

    def test_counts_must_account_for_the_announced_tests(self):
        short = COMPLETE.replace("1 ignored", "0 ignored")
        self.assertIn("accounts for 2 tests", errors(short)[0])

    def test_last_of_multiple_harness_blocks_truncated_fails(self):
        cargo = (
            "     Running unittests src/lib.rs (target/debug/deps/a-1)\n" + COMPLETE
            + "     Running tests/b.rs (target/debug/deps/b-2)\n" + COMPLETE
            + "   Doc-tests a\n\nrunning 3 tests\ntest src/lib.rs - x (line 3) ... ok\n")
        self.assertEqual(len(errors(cargo)), 1)
        self.assertIn("has no 'test result:'", errors(cargo)[0])
        # Without cargo's binary delimiters (concatenated Bazel output), the
        # truncated block is still detected.
        self.assertTrue(errors(COMPLETE + COMPLETE + "running 3 tests\ntest a ... ok\n"))
        # An earlier truncated binary is not rescued by a later summary.
        self.assertTrue(errors(
            "     Running a\nrunning 3 tests\ntest a ... ok\n     Running b\n" + COMPLETE))

    def test_filtered_empty_run_is_complete(self):
        report = summaries.check_text(FILTERED_EMPTY)
        self.assertEqual(report.errors, [])
        self.assertEqual(report.passed, 0)

    def test_real_nested_child_runs_pass(self):
        for text in (NESTED_INTERLEAVED, NESTED_ORDERED):
            report = summaries.check_text(text)
            self.assertEqual(report.errors, [])
            self.assertEqual(len(report.blocks), 1)
        self.assertEqual(summaries.check_text(NESTED_INTERLEAVED).passed, 4)

    def test_nested_outer_block_without_summary_fails(self):
        cut = NESTED_ORDERED[:NESTED_ORDERED.rindex("test result:")]
        self.assertIn("'running 2 tests' has no", errors(cut)[0])
        cut = NESTED_INTERLEAVED[:NESTED_INTERLEAVED.rindex("test result:")]
        self.assertIn("'running 4 tests' has no", errors(cut)[0])

    def test_killed_or_failing_children_do_not_qualify_the_parent(self):
        killed = log("""
            running 1 test
            test parent ...
            running 1 test
            test child ...
            ok

            test result: ok. 1 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out
        """)
        self.assertEqual(errors(killed), [])
        expected_child_failure = log("""
            running 2 tests
            test parent ...
            running 1 test
            test child ... FAILED

            test result: FAILED. 0 passed; 1 failed; 0 ignored; 0 measured; 9 filtered out
            ok
            test other ... ok

            test result: ok. 2 passed; 0 failed; 0 ignored; 0 measured; 8 filtered out
        """)
        self.assertEqual(errors(expected_child_failure), [])

    def test_windows_line_endings_and_colors(self):
        colored = COMPLETE.replace("test result: ok.", "test result: \x1b[32mok\x1b(B\x1b[m.")
        self.assertEqual(errors(colored.replace("\n", "\r\n")), [])

    def test_glued_child_blocks(self):
        glued = ("running 2 tests\nrunning 1 testrunning 1 test\n"
                 "test result: ok. 2 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out\n")
        report = summaries.check_text(glued)
        self.assertEqual(report.errors, [])
        self.assertEqual(len(report.blocks), 1)

    def test_single_test_wording(self):
        self.assertEqual(errors(
            "running 1 test\ntest a ... ok\n\ntest result: ok. 1 passed; 0 failed; "
            "0 ignored; 0 measured; 0 filtered out\n"), [])


def write(directory, name, text):
    path = Path(directory) / name
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(text)
    return path


class CommandTests(unittest.TestCase):
    def test_files_count_requirements(self):
        with tempfile.TemporaryDirectory() as directory:
            empty = str(write(directory, "empty.log", FILTERED_EMPTY))
            complete = str(write(directory, "complete.log", COMPLETE))
            self.assertEqual(quiet(summaries.main, ["files", empty])[0], 0)
            self.assertEqual(quiet(summaries.main, ["files", "--require-passed", empty])[0], 1)
            self.assertEqual(quiet(summaries.main, ["files", "--require-passed", empty, complete])[0], 0)
            # Exact mode rejects ignored tests, like the Windows exact selections.
            self.assertEqual(quiet(summaries.main, ["files", "--expect-passed", "2", complete])[0], 1)
            exact = str(write(directory, "exact.log", COMPLETE.replace("1 ignored", "0 ignored")
                              .replace("running 3 tests", "running 2 tests")))
            self.assertEqual(quiet(summaries.main, ["files", "--expect-passed", "2", exact])[0], 0)
            self.assertEqual(quiet(summaries.main, ["files", "--expect-passed", "3", exact])[0], 1)

    def test_run_preserves_failure_and_checks_success(self):
        python = sys.executable

        def run(code, *options):
            return subprocess.run(
                [python, str(CHECKER), "run", *options, "--", python, "-c", code],
                stdout=subprocess.DEVNULL).returncode

        self.assertEqual(run("import sys; sys.exit(42)"), 42)
        self.assertEqual(run(f"print({COMPLETE!r})"), 0)
        self.assertEqual(run(f"print({TRUNCATED!r})"), 1)
        self.assertEqual(run(f"print({FILTERED_EMPTY!r})"), 0)
        self.assertEqual(run(f"print({FILTERED_EMPTY!r})", "--require-passed"), 1)

    def test_offline_directory_report(self):
        with tempfile.TemporaryDirectory() as directory:
            write(directory, "a/test.log", COMPLETE)
            write(directory, "b/shard_1_of_2/test.log", TRUNCATED)
            write(directory, "c/test.log", "shell test output\n")
            status, output = quiet(summaries.main, ["dir", directory])
            self.assertEqual(status, 1)
            self.assertIn("PASS " + str(Path(directory, "a/test.log")), output)
            self.assertIn("FAIL " + str(Path(directory, "b/shard_1_of_2/test.log")), output)
            self.assertIn("SKIP " + str(Path(directory, "c/test.log")), output)
            self.assertIn("checked 2 log(s), 1 failed, 1 skipped", output)
            self.assertEqual(quiet(summaries.main, ["dir", str(Path(directory, "a"))])[0], 0)
            self.assertEqual(quiet(summaries.main, ["dir", "--strict", str(Path(directory, "c"))])[0], 1)


class BazelTests(unittest.TestCase):
    def setUp(self):
        self.directory = tempfile.TemporaryDirectory()
        self.root = Path(self.directory.name)
        self.events = []

    def tearDown(self):
        self.directory.cleanup()

    def target(self, label, kind):
        self.events.append({"id": {"targetConfigured": {"label": label}},
                            "configured": {"targetKind": f"{kind} rule"}})

    def result(self, label, text, shard=1, attempt=1, status="PASSED", cached=False,
               shards=1):
        package, name = label[2:].split(":")
        relative = Path(package, name)
        if shards > 1:
            relative /= f"shard_{shard}_of_{shards}"
        if attempt > 1:
            relative /= f"attempt_{attempt}"
        outputs = []
        if text is not None:
            path = write(self.root / "testlogs", str(relative / "test.log"), text)
            outputs.append({"name": "test.log", "uri": path.as_uri()})
        result = {"testActionOutput": outputs, "status": status}
        if cached:
            result["cachedLocally"] = True
        self.events.append({"id": {"testResult": {"label": label, "run": 1, "shard": shard,
                                                  "attempt": attempt}},
                            "testResult": result})

    def check(self, *options):
        bep = self.root / "bep.json"
        bep.write_text("".join(json.dumps(event) + "\n" for event in self.events))
        return quiet(summaries.main, ["bazel", "--bep", str(bep), *options])

    def test_only_rust_targets_are_checked(self):
        self.target("//pkg:rust_tests", "rust_test")
        self.target("//pkg:shell_test", "sh_test")
        self.result("//pkg:rust_tests", COMPLETE)
        self.result("//pkg:shell_test", "no libtest output\n")
        status, output = self.check()
        self.assertEqual(status, 0, output)
        self.assertNotIn("shell_test", output)

    def test_truncated_rust_log_fails_although_bazel_passed(self):
        self.target("//:hawdb_unit_test_binary", "rust_test")
        self.result("//:hawdb_unit_test_binary", TRUNCATED)
        status, output = self.check()
        self.assertEqual(status, 1)
        self.assertIn("'running 26 tests' has no", output)

    def test_explicit_wrapper_targets_are_checked(self):
        self.target("//pkg:wrapper_tests", "sh_test")
        self.result("//pkg:wrapper_tests", TRUNCATED)
        self.assertEqual(self.check()[0], 0)
        self.assertEqual(self.check("--rust-target", "//pkg:wrapper_tests")[0], 1)
        targets = self.root / "targets.txt"
        targets.write_text("sh_test rule //pkg:wrapper_tests\n")
        self.assertEqual(self.check("--rust-targets-file", str(targets))[0], 1)

    def test_shards_are_checked_independently_and_counted_together(self):
        self.target("//pkg:sharded", "rust_test")
        self.result("//pkg:sharded", FILTERED_EMPTY, shard=1, shards=2)
        self.result("//pkg:sharded", COMPLETE, shard=2, shards=2)
        self.assertEqual(self.check("--require-passed")[0], 0)
        self.assertEqual(self.check("--expect-passed", "3")[0], 1)

    def test_every_shard_may_not_be_empty_when_passes_are_required(self):
        self.target("//pkg:sharded", "rust_test")
        self.result("//pkg:sharded", FILTERED_EMPTY, shard=1, shards=2)
        self.result("//pkg:sharded", FILTERED_EMPTY, shard=2, shards=2)
        self.assertEqual(self.check()[0], 0)
        self.assertEqual(self.check("--require-passed")[0], 1)

    def test_truncated_shard_fails(self):
        self.target("//pkg:sharded", "rust_test")
        self.result("//pkg:sharded", COMPLETE, shard=1, shards=2)
        self.result("//pkg:sharded", "exec ${PAGER:-/usr/bin/less}\n", shard=2, shards=2)
        status, output = self.check()
        self.assertEqual(status, 1)
        self.assertIn("shard 2", output)

    def test_flaky_failed_attempt_is_superseded_by_the_checked_pass(self):
        self.target("//pkg:flaky", "rust_test")
        self.result("//pkg:flaky", TRUNCATED, attempt=1, status="FAILED")
        self.result("//pkg:flaky", COMPLETE, attempt=2)
        self.assertEqual(self.check()[0], 0)

    def test_cached_logs_are_checked_and_missing_cached_logs_are_reported(self):
        self.target("//pkg:cached", "rust_test")
        self.result("//pkg:cached", TRUNCATED, cached=True)
        self.assertEqual(self.check()[0], 1)
        self.events = []
        self.target("//pkg:remote", "rust_test")
        self.result("//pkg:remote", None, cached=True)
        # A cached PASS without a local log fails by default (#2060: a
        # truncated exit-0 run is cached as PASSED) ...
        status, output = self.check()
        self.assertEqual(status, 1)
        self.assertIn("FAIL //pkg:remote", output)
        # ... and is skipped, and counted, only when explicitly allowed.
        status, output = self.check("--allow-missing-cached-logs")
        self.assertEqual(status, 0)
        self.assertIn("SKIP //pkg:remote", output)
        self.assertIn("1 cached result(s) skipped", output)
        self.events = []
        self.target("//pkg:uncached", "rust_test")
        self.result("//pkg:uncached", None)
        self.assertEqual(self.check()[0], 1)

    def test_testlogs_without_bep(self):
        testlogs = self.root / "testlogs"
        write(testlogs, "pkg/plain/test.log", COMPLETE)
        write(testlogs, "pkg/sharded/shard_1_of_2/test.log", FILTERED_EMPTY)
        write(testlogs, "pkg/sharded/shard_2_of_2/test.log", TRUNCATED)

        def check(*labels):
            options = [item for label in labels for item in ("--rust-target", label)]
            return quiet(summaries.main, ["bazel", "--testlogs", str(testlogs), *options])[0]

        self.assertEqual(check("//pkg:plain"), 0)
        self.assertEqual(check("//pkg:sharded"), 1)
        self.assertEqual(check("//pkg:missing"), 1)


@unittest.skipUnless(shutil.which("bash"), "bash is required for the wrappers")
class WrapperTests(unittest.TestCase):
    def test_bazel_wrapper_checks_rust_logs_and_preserves_failure(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            log_path = write(root, "testlogs/test.log", TRUNCATED)
            fake = write(root, "fake-bazel.py", textwrap.dedent(f"""
                import json, sys
                if sys.argv[1] != "test":
                    sys.exit(70)
                bep = next(a.split("=", 1)[1] for a in sys.argv if a.startswith("--build_event_json_file="))
                with open(bep, "w") as stream:
                    stream.write(json.dumps({{"id": {{"targetConfigured": {{"label": "//:t"}}}},
                                             "configured": {{"targetKind": "rust_test rule"}}}}) + "\\n")
                    stream.write(json.dumps({{"id": {{"testResult": {{"label": "//:t", "run": 1, "shard": 1, "attempt": 1}}}},
                                             "testResult": {{"status": "PASSED", "testActionOutput": [
                                                 {{"name": "test.log", "uri": {log_path.as_uri()!r}}}]}}}}) + "\\n")
                sys.exit(int(sys.argv[-1]))
            """))
            bazel = write(root, "bazel", f'#!/usr/bin/env bash\nexec "{Path(sys.executable).as_posix()}" "{fake.as_posix()}" "$@"\n')
            bazel.chmod(0o755)
            environment = dict(os.environ, BAZEL=bazel.as_posix(), PYTHON=Path(sys.executable).as_posix())

            def wrapper(status):
                # Resolve bash through PATH: Windows' CreateProcess searches
                # System32 first, where bash.exe is the WSL launcher, not the
                # Git Bash that runs the workflow (#2061).
                return subprocess.run(
                    [shutil.which("bash"), (SCRIPTS / "run-bazel-test-checked.sh").as_posix(),
                     "//:t", str(status)],
                    env=environment, capture_output=True, text=True)

            self.assertEqual(wrapper(5).returncode, 5)
            truncated = wrapper(0)
            self.assertEqual(truncated.returncode, 1, truncated.stdout + truncated.stderr)
            self.assertIn("'running 26 tests' has no", truncated.stdout)
            log_path.write_text(COMPLETE)
            complete = wrapper(0)
            self.assertEqual(complete.returncode, 0, complete.stdout + complete.stderr)


if __name__ == "__main__":
    unittest.main()
