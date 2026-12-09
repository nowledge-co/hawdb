# Complete pinned graph folds (#2119)

Owner: `api::graph_fold::tests`; `batch::tests::boundaries::byte_admission_checks_the_entire_batch_before_any_output`
Lane: `//:hawdb_unit_general_tests`; `//crates/executor:hawdb_executor_unit_tests` (existing native checked owners)
Replay: `cargo test --locked -p hawdb --lib graph_fold -- --test-threads=1`; `bazel test //:hawdb_unit_general_tests --test_arg=graph_fold`

Protects the additive parameterized Cypher reduction contract on a retained
read transaction and the admitted embedded handle. One-row delivery batches
must not become a cumulative result-row allowance. Execution work remains
independently bounded and shares enclosing runtime context limits.

Fixtures include 100,026 Memory records with string source fields, a million-row
filtered COUNT returning one row, a three-row snapshot with a commit during its
callback, retained row copies, variable-width output, tiny execution buffers,
callback decoding failure, cancellation and deadlines. The persistent fixture
checkpoints/reopens 100,026 records in an OutOfCore branch, then interleaves
a writer while folding. Ordinary bounded result APIs retain
their refusal behavior. State is returned only on terminal success; failures
release read/admission ownership and a subsequent fold succeeds.

Memory evidence uses execution ledger peaks, not process RSS or a performance
claim. Already resident source/cache ownership is separate; callback transient
allocations must be bounded by the host. Accepted state includes declared
reachable heap/capacity and retained row copies. State validation is after the
callback and cannot preflight opaque callback allocations. Plans without batch
execution are refused rather than collecting the full result as a fallback.
Oversized intermediate rows retain their diagnostic text and now carry a
typed memory/Operator refusal through the common batch buffer and byte-split
boundaries; the existing no-partial-prefix test asserts its fields.
No new execution lane, profile, timeout or CI/fuzz job is introduced.

Embedded admission regressions also cover ordinary payload ceilings of 1 KiB
and None with a 16 KiB fold batch. An 8 MiB governor admits only the fold's
explicit working/result reservation (not the ordinary 256 MiB workspace),
refuses while 6 MiB is held by a real competing permit before any callback,
and succeeds after release with no leaked admission. The ordinary read API
keeps its existing payload contract. Root integration case
`api::tests::row_bound_pattern_properties::unwind_read_source_enforces_payload_and_result_budgets`
asserts the typed intermediate-memory refusal's resource, scope and configured
limit while retaining its diagnostic check.

Dynamically admitted graph folds (`fold_graph_query_admitted_context`,
`GraphReadFoldMemoryLease`, `GraphReadFoldAdmittedOutput`) extend the contract
with preflight host reservations before allocation, dynamic growth/release
during the fold without reserving `state_bytes` upfront, post-callback
reconciliation against `state.retained_bytes()`, live `RuntimeRetainedMemory`
retention through post-fold serialization (`map_state` / `into_parts`) after
execution CPU/I/O slots drop (verified on a 1-CPU governor with
`ProcessMemoryPolicy`), strict state-before-lease drop ordering, and zero-leak
cleanup across cancellation, deadline, work-budget, callback, and serialization
failures. Matching QoS retained-memory dynamic growth/shrink tests live in
`hawdb_qos::runtime::retained_memory::tests`.
