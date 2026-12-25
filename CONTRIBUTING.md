# Contributing to HawDB

HawDB is an embedded Rust database. Contributions should improve a concrete
host workload while preserving query correctness, bounded resource use, and
recoverable storage. Start with the [architecture](docs/ARCHITECTURE.md),
[development plan](docs/EMBEDDED_DEVELOPMENT_PLAN.md), and [open work](TODO.md).
[AGENTS.md](AGENTS.md) records the repository's architecture and integration
constraints and also applies to code produced with an assistant.

## Website and playground

The public site and browser playground are [hawdb.ai](https://hawdb.ai). Landing
page copy, the deployed playground, and the wasm-bindgen bridge that consumes
this engine live in
[nowledge-co/hawdb-website](https://github.com/nowledge-co/hawdb-website).
Change those there. This repository keeps the engine and the in-tree
development playground under `examples/wasm-playground/`.

That website pins a specific HawDB git revision. A pull request that changes
the facade it binds — `Database::new`, `query`, `query_with_params`,
`query_sql`, and `Value` — should say so in the description, so the website
repository can bump the pin and re-check the playground. The in-tree WASM
contract is [docs/WASM.md](docs/WASM.md).

## Opening an issue

Search open and closed issues before filing a new one. Choose the closest form:

| Form | Evidence that makes it actionable |
| --- | --- |
| Bug report | Minimal reproduction, expected and actual behavior, version/commit, environment, and relevant configuration. |
| Performance issue | Reproducible workload and data shape, baseline or observed limitation, exact commands, measurements, and resource configuration. |
| Feature request | A concrete host use case, desired behavior, acceptance criteria, and alternatives. |
| Enhancement or maintenance | Current limitation, bounded scope, preserved invariants, and completion criteria. |

Use an issue title such as `storage: duplicate key survives a rejected batch`.
Include the crate version or commit, OS/architecture, toolchain, build profile,
Cargo features, and relevant `DatabaseConfig` values when reporting behavior.
Distinguish an in-memory database from persistent storage and state the
configured residency mode (`Auto`, `Materialized`, or `OutOfCore`). Include the
observed mode when available. Unknown details can be marked as unknown.

For query issues, include schema/index setup, a small fixture, query parameters,
and expected rows or errors. For persistence issues, include transaction,
checkpoint, crash/cancellation, and reopen order, plus whether a write was
acknowledged. A suspected root cause is helpful but is not required to report a
bug. Use synthetic fixtures and sanitize logs; do not upload real user databases
or credentials. Preserve minimized fuzz inputs, seeds, and replay commands.

Use the same sections when filing through `gh` or an API; the web forms cannot
enforce the content of those submissions. Maintainers assign severity from
observed impact rather than from the amount of code involved.

## Preparing a pull request

1. Fork the repository if needed and create a branch from current `main`.
   Every PR targets `main` directly. Keep sequential work in one coherent PR,
   or land each independent piece before starting its dependent PR.
2. Every PR must link at least one existing issue that describes the problem
   or requested change, including documentation-only and mechanical maintenance
   PRs. Search existing issues and create one before opening the PR if none fits.
   The PR description must include an `Issue Number:` line:

   - Use `Issue Number: close #123` only when the PR fully resolves the issue
     and completes all of its acceptance criteria.
   - Use `Issue Number: ref #123` for partial or related work that leaves the
     issue open. Explain the remaining work in the PR description.
   - For multiple issues, choose the relationship for each explicitly, for
     example `Issue Number: close #123, ref #456`.

   `None`, missing references, and unreplaced placeholders are not accepted.
3. Keep changes focused. Before creating or updating a PR body, read and fill in
   the current [PR template](.github/PULL_REQUEST_TEMPLATE.md) directly. It is
   the source of truth for the body structure, including assistant-generated
   bodies and explicit CLI/API submissions. Preserve its headings and order,
   replace placeholders, and follow its inline guidance. PR-body prompts should
   reference this file rather than duplicate its sections or define another format.
   Explain the problem, mechanism, important tradeoffs, tests, and compatibility
   impact (explicitly checking all affected `bindings/*` packages and C ABI
   surfaces, whether the PR edits bindings directly or changes core engine
   behavior). Large public API or persistent-format proposals should be discussed
   in the issue before implementation.
4. Use `type(scope): concise change` for PR titles and commit subjects, for
   example `fix(storage): reject duplicate keys before WAL append` or
   `docs(contributing): describe recovery test evidence`. Common types are
   `feat`, `fix`, `perf`, `refactor`, `test`, `docs`, `build`, `ci`, and `chore`.
   Use the affected component as the scope, such as `api`, `cypher`, `sql`,
   `optimizer`, `storage`, or `search`. Write repository content and PR/commit
   text in English.
5. Keep the PR description current when the implementation changes. Explain
   unresolved risks and link any agreed follow-up; do not mark work complete
   merely because one test suite passes.

## Dependency update pull requests

Dependabot checks Cargo, Python, Bazel, GitHub Actions and the `/doc` npm
dependencies weekly on Monday at 09:00 Asia/Shanghai. Minor and patch updates
are grouped by ecosystem;
major updates remain separate. Each update configuration allows at most five
open version-update PRs. The independent Python and Cypher experiment Cargo
workspaces have their own manifests; the root entry covers all workspace crates.
The consumer-profile fixture has only a local path dependency and needs no
separate registry update entry.

The metadata workflow adds `Issue Number: ref #845` to same-repository Dependabot
PRs targeting main, preserving an existing issue reference and the bot's release
notes. [#845](https://github.com/nowledge-co/hawdb/issues/845) remains open as the
dependency-maintenance tracker. Replace or supplement that reference with a
specific issue when an upgrade addresses a separate behavioral problem. Review
and verification requirements apply to bot PRs too.

Before approving an update, synchronize any dependency declared in both Cargo
and Bazel, including generated Python hash locks and custom crate-universe locks
when present. Use the relevant lock-refresh commands rather than editing hashes
by hand. The pinned Rust toolchain across Cargo, Bazel and CI, and the locally
maintained `rules_tla` module, require coordinated manual updates.

## HawDB design boundaries

- Keep `hawdb` as the host-facing embedded facade. Add crates only for a clear
  ownership, dependency, compile-time isolation, or reuse boundary. CLI tools
  should remain thin developer/fixture/preflight wrappers over library APIs.
- Express graph behavior through readable parameterized Cypher, and relational
  behavior through SQL. Reserve typed APIs for reusable kernel contracts such
  as transactions, recovery, bounded retrieval, and maintenance; follow the
  [query-first API contract](docs/specs/QUERY_FIRST_PUBLIC_API_SPEC.md).
- Connect indexing, optimizer, and storage features to an active workload.
  Keep limits and fallback behavior explicit. Report incomplete or sampled
  evidence accurately, and preserve fail-closed contracts where completion is
  required.
- Describe API and persistent-format changes separately. Follow the current
  greenfield schema and Mem release/full-verification rules in [AGENTS.md](AGENTS.md).
  Development database recreation is not permission to destroy authoritative
  legacy or Cloud data. A HawDB crate release does not authorize inclusion or
  activation in stable Mem artifacts.

## Validation and evidence

Start with the [test ownership and slow-path index](docs/TEST_INDEX.md) to find
which target covers a problem and where it runs. Update that index whenever a
test family's scope, execution lane, build profile or known cost changes.

Compilation policy is repository-wide: Cargo reads `.cargo/config.toml`, and
Bazel's default `.bazelrc` profile uses low optimization with checks retained.
Use `--config=release` only for explicit release-mode regression verification;
do not add per-target optimization or assertion overrides. Independent tool
workspaces share the same Cargo configuration when invoked within the repo.

Install [prek](https://prek.j178.dev/installation/) and enable the repository's
pre-commit hooks once in your clone:

```console
prek install
prek run --all-files
```

The hooks in `prek.toml` first check staged license headers using HawkEye 7.2.0
and `licenserc.toml` through `scripts/check-license-headers.py`, then check
formatting and run strict Clippy for the whole workspace with all targets and features. The Rust checks run on every commit,
including documentation-only commits; a failure blocks the commit. They use
the repository's pinned Rust toolchain and do not rewrite files. Fix formatting
with `cargo fmt --all`, resolve Clippy diagnostics (including existing ones),
and stage the fixes before retrying. Target-specific checks such as browser
WASM Clippy and the regression/fuzz checks below remain required when applicable.

HawkEye is pinned by commit in an isolated prek environment; it does not require
upgrading a globally installed binary. The hook checks files without rewriting
them. Full Apache headers and canonical `Copyright 2026 Nowledge` plus
`SPDX-License-Identifier: Apache-2.0` short headers are accepted using the same
HawkEye file/style rules. The wrapper retries rejected files with the short
template; only a clean alternative passes. Missing, foreign, or incomplete
headers fail. `prek run hawkeye-format --files path/to/file.rs` checks an explicit set.
Markdown has no built-in rule and is unsupported (not checked); Python and
Shell are checked, including their shebangs. Go uses line-comment headers;
keep a blank line before any build constraints. MoonBit `.mbt`, `.mbti`,
`moon.mod` and `moon.pkg` files use the same line-comment header rules.
Only files named `pkg.generated.mbti` are exempt from the MoonBit header check:
`moon info` and `moon check` regenerate these public interface snapshots.
Other `.mbti` files and `.mbt` sources still require headers, even if they carry
a generated-file notice.
TOML/YAML/JSON/lock/SQL/BUILD/bzl exclusions remain defined by `licenserc.toml`.
Generated build output, downloaded MoonBit dependencies and historical
`docs/benchmarks/` evidence are excluded. Historical evidence must retain its
recorded bytes, including reproduction snapshots and generated JUnit XML.
Run `python scripts/check-license-headers.test.py` with pinned HawkEye on PATH
for the positive/negative read-only fixture checks. The `License Headers`
GitHub Actions workflow runs these fixtures and the full-tree wrapper check
on pull requests to `main` and pushes to `main`, using the same HawkEye version.
Use `prek run hawkeye-format --all-files` to audit all tracked files under
this policy. A staged-file pass covers only the selected files. Preserve
existing copyright notices and separate the license header from ordinary
comments with a blank line.

Use the toolchain pinned in [rust-toolchain.toml](rust-toolchain.toml), locked
dependencies, and the default Bazel configuration. The [README](README.md#build)
documents the build and feature surfaces. Register new tests in the appropriate
existing Cargo/Bazel target; a source file alone does not prove test discovery.

Keep action/disk caches and repository caches in disjoint directories. Bazel's
[disk-cache garbage collector](https://github.com/bazelbuild/bazel/blob/9.2.0/src/main/java/com/google/devtools/build/lib/remote/disk/DiskCacheGarbageCollector.java)
recursively scans its root; sharing that root with `--repository_cache` can
delete extracted dependency sources whose archive timestamps exceed the GC age.
Repeatedly fetching a missing `rules_rust` BUILD file cannot repair that layout.
Separate the cache roots first, then refetch the affected repositories; preserve
complete content-addressed downloads when possible. Do not work around missing
dependencies by changing rule versions, skipping checks or extending timeouts.

Choose coverage by the behavior changed:

| Change | Relevant coverage |
| --- | --- |
| Bug fix | Reproduction that fails before the fix; assert the observable result or invariant through the affected path. |
| Parser, query, or optimizer | Query results as well as plans; parameters, NULL/type boundaries, errors, and relevant differential cases. |
| Statistics or cache policy | Refresh/invalidation boundaries, schema and snapshot changes, exact versus sampled/incomplete evidence, and unchanged query results. |
| Storage, constraints, or transactions | Successful and rejected operations, multi-record batches, unchanged state on rejection, and relevant WAL/checkpoint/reopen/crash boundaries. |
| Resource or performance optimization | Same workload before/after; small and bulk/skewed cases, limits, and both benefits and regressions. |
| Public API, features, or dependencies | Host-facing integration and affected default/minimal/optional-feature builds. |
| Documentation or templates only | Syntax, links, referenced commands/targets, and consistency with repository policy; explain why runtime tests are unnecessary. |

For a new fast path, test the path-selection boundary and fallback behavior.
For a resource cap, ensure the fixture actually reaches the cap and asserts its
defined failure or fallback behavior. For delta validation, compare with the
full/reference path from a valid starting state. Reuse existing test helpers
and fuzz oracles where possible. Apply recovery and concurrency checks where
the change affects those boundaries rather than adding unrelated test matrices.

Examples of focused commands (select the targets relevant to your change):

```console
bazel test --//:compression_test_support=true //crates/storage:hawdb_storage_tests
bazel test --//:compression_test_support=true //:hawdb_unit_fast_tests --test_arg=plan_cache
cargo test --locked -p hawdb-storage
cargo check --locked -p hawdb --no-default-features
```

With Rust Bazel tests, pass a libtest name filter using `--test_arg` and inspect
the executed/filtered test counts. A successful command that selected zero
tests is not coverage. Cargo checks do not replace the affected Bazel tests.

Routine local code verification includes the repository's fuzz regression
command, also available as `make fuzz-test`:

```console
bazel test --//:compression_test_support=true //tools/shiro:shiro_tests //tools/shiro:shiro_cli_tests //:hawdb_linux_ci_fuzz_smoke_test
```

Fuzz remains local-only; do not add default, dedicated, or scheduled CI fuzz
jobs. Use [the fuzz guide](tools/shiro/README.md) for targeted campaigns and
reproduction artifacts. If a required check cannot run, record it as not run,
with the blocker and remaining risk, for the maintainer to assess. For a
documentation-only change, record documentation validation instead of claiming
runtime or fuzz coverage. After finishing with a temporary worktree, run
`bazel clean` there before removing it.

In the PR, record the tested commit (and any uncommitted test probes), exact
commands, features/profile, environment, outcome, and useful counts or logs.
Distinguish local tests, CI, source inspection, and planned checks. Include the
seed and replay command for fuzz findings. Benchmarks should name both revisions,
data shape, batch size, repetitions, cache state, durability settings, and
CPU/memory/I/O measurements as applicable; debug timings and operation counts
are supporting evidence, not interchangeable with release workload measurements.

Keep checked-in benchmark material focused on the experimental procedure,
measurements, and conclusions. Keep compilation/test run logs and build
troubleshooting outside the repository; summarize validation in the PR instead
of storing its console output under `docs/benchmarks/`.

### TLA+ model changes

CI checks the TLA+ models (`docs/tla/`) only after merge, in the `Linux / tla`
job on main. A PR that adds or changes
a `.tla` or `.cfg` file under `docs/tla/` must therefore carry its own TLC
result for **every check target affected by the change**, not only the changed
model's own check:

- a module that other models `EXTENDS` is a Bazel dependency of their checks
  (for example `HawDBAgedWriterProgress.tla` extends
  `HawDBGovernedWriterProgress`, so changing the latter also affects
  `HawDBAgedWriterProgress_check`);
- a mutant configuration under `docs/tla/mutants/` has its own check target
  (`<Mutant>_check`), which expects a violation rather than success.

List the affected targets with a reverse-dependency query over the changed
files, then build each one and read its evidence:

```bash
changed=$(git diff --name-only --diff-filter=d origin/main...HEAD -- docs/tla \
  | grep -E '\.(tla|cfg)$' | sed 's|^docs/tla/|//docs/tla:|' | paste -sd' ')
bazel query "kind('_tla_check.*|.*_test', rdeps(//docs/tla/..., set($changed)))" \
  | grep '_check\.run$'
bazel build <each listed //docs/tla:<Check>_check.run target>
cat bazel-bin/docs/tla/<Check>_check.run.tlc-evidence/result.txt
grep -E 'Model checking completed|states generated|^Error:' \
  bazel-bin/docs/tla/<Check>_check.run.tlc-evidence/tlc.log
```

The action is keyed by the model, its configuration, its TLA dependencies and
the pinned TLC JAR, so an affected check always reruns, and a cache hit reuses
the log of a run with the same inputs. Paste into the PR's evidence section,
per affected target:

- **positive checks** (`docs/tla/<Model>.cfg`): the `Model checking
  completed. No error has been found.` line, the generated and distinct state
  counts, and `result.txt` (`ok`, exit `0`);
- **mutant checks** (`docs/tla/mutants/<Mutant>.cfg`): `result.txt` showing
  the expected outcome declared in `docs/tla/BUILD.bazel` (for example
  `invariant_violation` with TLC's exit code) and the first `Error:` line
  naming the expected invariant or property. A mutant is registered with its
  expected invariant in `docs/tla/mutants/mutants.txt`, which is not a Bazel
  input; when it changes, also run `scripts/check-storage-tla.sh --check-mutants`
  and paste its result.

When the change adds a new property or invariant, also name it and confirm it
is listed in the `.cfg`.

## Local macOS verification

Run affected macOS checks on a development Mac before requesting review. Use the
owning workflow and test index to select the commands, features and build profile.
For example, Python bindings use `bazel build //bindings/python:hawdb` and
`bazel test //bindings/python/...`. With MoonBit on `PATH`, run
`bazel test --test_output=errors --test_env=PATH --test_env=HOME //bindings/moonbit:hawdb_moonbit_tests`.
For Swift/iOS, follow the device and simulator replay in `bindings/swift/README.md`.

## Review and merge

For macOS changes, verify the local commands and results against the reviewed
revision, OS, architecture and SDK. Replay them locally if needed. Record any
missing coverage and use manual dispatch when another runner is needed.

Before approving a PR, verify that its `Issue Number:` line references an
existing, relevant issue and that each `close` or `ref` relationship matches
the delivered scope. Request an issue or a corrected relationship when this
requirement is not met; documentation and maintenance PRs follow the same rule.

Apply the [backward compatibility policy](docs/COMPATIBILITY.md) from v0.56.0.
Compare against the baseline and the last stable release. Record the old
consumer or database tested, the result, and any remaining coverage gaps.
A release note alone cannot replace a working upgrade path.

On every PR, verify binding compatibility across all affected packages under
`bindings/` (C ABI, Python, Node, Bun, Go, Swift, MoonBit, and compression
adapters), including exported types, struct-literal and pattern-matching
contracts, function/method signatures, ABI symbols, wire/error envelopes, and
observable runtime behavior. Treat unapproved breaking changes to existing
binding contracts as merge-blocking until preserved or explicitly approved with
concrete compatibility/migration coverage.

For a PR that changes `docs/tla/`, verify that the evidence section contains
the TLC result described in [TLA+ model changes](#tla-model-changes) for every
affected check target (including models that extend a changed module and
mutant checks, with their expected outcome), at the current head; request it
when missing.

Reviewers explain findings with the trigger, violated invariant or measurable
impact, relevant source path, and a focused correction or validation request.
Inspect bounded analogous paths when they share the same cause. Separate
merge-blocking correctness, recovery, compatibility, or demonstrated resource
regressions from optional refactors and additional coverage suggestions.

Maintainers may accept an explicit tradeoff or defer a non-blocking improvement.
Record that decision and its scope in the review, and track material follow-up
work in an issue. A suggestion is not automatically a merge blocker, and an
approval does not mean all suggested improvements were implemented.

First-time external contributions may require maintainer approval in GitHub Actions. Do not weaken CI trust controls to start checks.
Source review, CI authorization, approval, required checks, and merge are
separate states. GitHub Actions runs [Linux CI](docs/test-index/linux-ci.md).
Tide still requires `approved` and the `HawDB Linux CI` summary. Use `/approve`
or `/lgtm` for approval and `/hold` to block merging. Drafts stay out of Tide.
An approval does not waive required checks or establish that the PR has merged.
Recheck the current head after updates and resolve review threads only once the
change or agreed disposition actually addresses them.

For CLI submissions, prepare the body as a Markdown file and use
`gh issue create --body-file ...` or `gh pr create --base main --body-file ...`.
Check remote results with `gh pr checks <number> | cat`.
