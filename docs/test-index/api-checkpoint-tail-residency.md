# Caught-up checkpoint tail: resident heap vs released charge vs delta estimate (#2124)

Owner: `api::automatic_checkpoint::tests::tail_release`; `api::automatic_checkpoint::tests::tail_residency`; `api::automatic_checkpoint::tests::delta_limit_refusal`; `store::graph_checkpoint_candidate::decoded_tail_release_tests`; `background::checkpoint::served::tests`
Lane: `//:hawdb_unit_general_tests` (existing required native general lane); `//:hawdb_unit_test_support_tests` for `delta_limit_refusal`, which needs `test-support`; `//crates/storage:hawdb_storage_tests` (existing storage unit lane); `tail_residency` is `#[ignore]` evidence, run manually
Replay: `cargo test --locked -p hawdb --lib automatic_checkpoint::tests::tail_release`; `cargo test --locked -p hawdb --features test-support --lib automatic_checkpoint::tests::delta_limit_refusal`; `cargo test --locked -p hawdb-storage --lib decoded_tail_release`; `cargo test --locked -p hawdb-storage --lib served::`; `cargo test --locked -p hawdb --lib tail_residency -- --ignored --nocapture --test-threads 1`

A checkpoint round's caught-up tail is governor-charged while its candidate
is private and released when the frontend adopts it (#2124): from then on it
is resident delta, bounded by `max_out_of_core_delta_bytes` (graph) or the
relational row envelope (rows), not by the governor.

`tail_release` runs three automatic rounds with writes overlapping each one
and requires admitted memory back at zero after every adoption (it fails on
the code before #2124: 4,542,182 B stayed admitted after round 1).
`decoded_tail_release_tests` cover adoption with a held snapshot, a refused
adoption, the direct publication and the typed over-limit publication
refusal; `delta_limit_refusal` forces consecutive refusals on the automatic
path and checks the stall, the typed code and recovery. The served-charges
unit test refuses any reservation outside the `CatchUp` stage in debug
builds, so round or base-building memory cannot be released at adoption.
Since #2163 small catch-up allocations draw on one pooled lease; see
[the catch-up pool entry](api-checkpoint-catch-up-pool-and-capacity-progress.md).

`tail_residency` is measurement evidence, not a regression gate. It pauses
one automatic round before catch-up, writes a tail, holds the published round
at the idle handoff, then adopts it with every older store and the owner's
parked source dropped, and subtracts an identical run with an empty tail. It
uses the lib test binary's process-wide heap counter (`crate::test_heap`), so
it must run alone (`--test-threads 1`). Small shapes (64 rows) vary by tens
of KB between runs; use the larger shapes. It prints real resident heap,
foreground-written heap, transient heap at the handoff (both copies live),
released charge, `delta_bytes` and the relational overlay/recovery delta, and
asserts only that nothing stays admitted after adoption.
