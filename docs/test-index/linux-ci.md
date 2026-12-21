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

The crates partition includes `//crates/optimizer:hawdb_optimizer_tests`.
Its facade test checks public cost re-exports, default and alternate scoring,
cardinality and scalar round-trip. Replay with
`cargo test --locked -p hawdb-optimizer --lib`. An empty Rust test target
fails the same required-selection check as other crates.

## Tide handoff and rollback

1. Land this workflow under the existing Tide gate. Verify the PR summary,
   platform checks and main run. Refresh open PRs missing the summary.
2. Keep the GitHub `tide` requirement, approval, hold and work-in-progress
   handling. Deploy [test-infra #743](https://github.com/nowledge-co/test-infra/pull/743)
   only after `HawDB Linux CI` reports on PR heads. Tide requires this
   context and remains the merge controller. Manual runs cannot supply it.
3. Check that a missing or failed summary blocks Tide, an approved green PR
   enters the merge pool and no duplicate native jobs launch. The former
   native Bazel batch jobs are retired. Keep historical evidence.
4. To roll back, restore the previous infrastructure and verify native status
   delivery before removing the replacement workflow. Keep Tide required.
