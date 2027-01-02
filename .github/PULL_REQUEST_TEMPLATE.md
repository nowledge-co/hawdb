<!--
Thank you for contributing to HawDB!
Target main directly and keep one coherent change per PR.
Title: type(scope): concise change, e.g. perf(storage): bound path statistics work.
See CONTRIBUTING.md for scope, evidence, and review expectations.
-->

### What problem does this PR solve?

<!--
Every PR must link an existing, relevant issue, including documentation and
mechanical maintenance PRs. Search existing issues and create one first if needed.
Use close #123 only when this PR fully resolves the issue and completes all of
its acceptance criteria. Otherwise use ref #123 and explain the remaining work.
For multiple issues, choose each relationship explicitly: close #123, ref #456.
Replace the placeholder below. None, missing references, and placeholders are
not accepted. Reviewers must verify the issue and relationship before approval.
-->

Issue Number: ref #xxx

Problem Summary:

<!-- Describe the concrete trigger, current behavior, and intended outcome.
Name the affected component and link the governing design/spec when relevant. -->

### What changed and how does it work?

<!-- Explain the approach, root cause for a fix, invariants preserved, and
alternatives that matter. Identify any bounded analogue paths affected by the
same cause. For optimizations, discuss small/bulk workloads and resource costs. -->

### Check List

#### Tests

<!-- Check only evidence obtained for this change. Give exact commands, tested
revision, features/profile, outcome, and relevant counts or artifact links.
Record not-run checks and their reasons. A planned test is not a passing test.
Review CONTRIBUTING.md for change-specific coverage and local fuzz commands.
If this PR changes a .tla/.cfg under docs/tla/, paste the TLC result of every
affected check target (models extending a changed module and mutant checks
included; mutants show their expected violation); CI model-checks only after
merge (CONTRIBUTING.md, TLA+ model changes). -->

- [ ] Unit or regression tests
- [ ] Embedded API / query integration tests
- [ ] Persistence / recovery / concurrency tests
- [ ] Differential or local fuzz tests
- [ ] Benchmark or resource measurements
- [ ] Affected macOS checks run locally (revision, commands, OS/architecture, results and any coverage gaps below)
- [ ] Manual verification (steps and results below)
- [ ] Documentation / template validation only (reason below)

Evidence and remaining gaps:

#### Side effects and compatibility

<!-- Check applicable impacts and explain the risks and mitigations below.
Write None with a reason if none apply. Unchecked items are not validation evidence.
Every PR must explicitly check compatibility across affected bindings (`bindings/*`:
C ABI, Python, Node, Bun, Go, Swift, MoonBit, compression adapters), covering both
direct binding changes and core engine changes that surface through bindings.
For a Mem integration change, follow the release and full-verification contract
in AGENTS.md. Publishing HawDB crates does not authorize stable Mem activation.
-->

- [ ] Public Rust API, Cypher/SQL behavior, errors, or configuration/default changes
- [ ] Binding compatibility (C ABI, Python, Node, Bun, Go, Swift, MoonBit, or compression adapter APIs, struct/signature contracts, ABI/wire envelopes, or runtime behavior)
- [ ] WAL/checkpoint/on-disk format, reopen/replay, or migration and rollback
- [ ] CPU, memory, I/O, lock duration, batch scaling, or resource-budget impact
- [ ] Cargo features, dependencies, crate ownership, or host integration changes

<!-- Apply docs/COMPATIBILITY.md from v0.56.0. Name affected stable versions,
old-client and database fixtures, migration and rollback checks. Link any
advance notice and explicit approval. Explain non-applicable checks. -->
Impact and remaining risks:

#### Documentation

<!-- Check the applicable items and link updated documentation or explain why
no update is needed. Cover observable behavior and compatibility changes. -->

- [ ] User-facing documentation or examples updated
- [ ] API, query syntax, configuration, or storage-format documentation updated
- [ ] No documentation update needed (reason below)

### Release note

<!-- State the externally observable change. Use None for internal-only or
documentation changes. Call out compatibility changes explicitly. -->

```release-note
None
```
