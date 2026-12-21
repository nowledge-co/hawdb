# Linux CI on GitHub Actions

Owner: [Linux CI](../../.github/workflows/linux-ci.yml) and [scripts/linux-ci](../../scripts/linux-ci/)
Lane: HawDB Linux CI on pull requests and merge groups, Linux run summary for main, schedules and dispatch
Replay: `python3 -B scripts/linux-ci/test_plan.py` then on Linux `export ARTIFACTS="$(mktemp -d)" && scripts/linux-ci/run.sh root`

## Selection

Every PR against main, feat/**, fix/**, release/** or a version branch runs
the build, root, analytics-dense, checkpoint-growing-table, checkpoint-large-commit,
checkpoint-controls, checkpoint-lifecycle, crates and search jobs. Search runs
separately from the other crates. The lifecycle job includes sustained, floor
and interrupted large commits. The build includes minimal metadata. The
checked test profile, compression support, exclusive tags and test deadlines
remain in the repository. Each matrix entry has its own hosted runner. Cold
compilation, disk usage and RSS can differ from historical cluster results.

The planner compares the merge commit to its first parent. It includes both
paths of renames. Cargo manifests and locks, Cargo settings, deny policy and
toolchain changes select supply chain checks. Rust and Bazel changes also
select crash recovery. See plan.py for the complete selectors. Changes to the
workflow or its helpers, merge groups and unavailable push bases select all
applicable checks. Main runs the same partitions, plus TLA+ evidence and
change-selected Rust lint. Forks use read-only checkout without cloud credentials.

The existing independent platform, binding and release workflows retain their
triggers. The scheduled Linux contracts below retain their UTC times and
workloads. In particular, the fixed nightly compiler and Bazel synthetic soak
are separate from the floating nightly and Cargo runs in Scheduled Quality.

| UTC | Dispatch lane | Scope |
| --- | --- | --- |
| Saturday 02:17 | supply | pinned cargo-deny, advisories and licenses |
| Saturday 03:17 | asan | pinned nightly vector kernels with ASan |
| Saturday 04:17 | soak | synthetic mixed runtime, spill and checkpoint evidence |
| Daily 19:23 | daily | existing seven Make campaigns, date seed, JUnit and failure logs |
| Daily 17:17 | perf | locked 10k benchmark with three rounds |

Use Run workflow on the desired branch with lane perf for optional measurements.
The all option replays main checks. Scheduled and manual summaries have a
different name so a single benchmark cannot satisfy the PR gate. Evidence
artifacts include the checked-out SHA, command transcript and applicable Bazel
events, profile, test logs or workload reports. Check the SHA before replaying.
The check wrapper rejects incomplete Rust test output even on a zero exit.

## Cutover and rollback

1. Land the workflow under the existing gate. Verify the required summary on
   a fresh PR, the separate platform checks, main and the manual replays.
2. While the old checks are still available, require HawDB Linux CI from
   GitHub Actions in the main ruleset. Preserve review, hold and applicable
   platform requirements when replacing the previous merge controller.
   Inspect open PRs for holds and refresh missing checks before switching.
3. Replace the tide requirement only after the new checks have reported.
   Keep deletion and non-fast-forward protections. Use GitHub reviews and
   merge controls. Then roll out the test-infra retirement and confirm that
   no duplicate jobs launch. Retain old evidence.
4. To roll back, restore the previous infrastructure and verify its status
   on a fresh head before restoring the previous required context and
   removing the replacement. Never leave main without a working gate.
