# Bounded pre-open Search metadata inspection

Owner: `embedded_store::search_metadata::tests`; `out_of_core::manifest_version::tests`
Lane: `//:hawdb_unit_general_tests`; `//crates/search:hawdb_search_tests` (existing required native lanes)
Replay: `cargo test --locked -p hawdb --lib embedded_store::search_metadata::tests::`; `cargo test --locked -p hawdb-search --lib out_of_core::manifest_version::tests::`

The facade family uses private real three-document projections and explicit
one-slot governors. It inspects a selector after removing all artifact payloads,
asserts no Graph/process-lock/projection creation, complete summaries, fresh CPU
admission while the result lives, encoded/decode/entry refusals and refunds,
foreign-governor/expired-task refusal, nested Graph FD-policy inheritance,
independent sibling and pre-existing more-specific domain policy, and shared funding until the observation's
final drop. A real delta tests entry refusal without damaging the readable
projection; corruption/new-version cases preserve typed refusal. Native directory
replacement keeps the original capture distinct from its replacement.

The selector family retains all prior format/version/checksum cases and adds
controlled cancellation after the scan has entered its chunked malformed-envelope
path, both at the metadata probe and the existing governed decoder entry point. Cancellation injection is confined to the current test thread's actual
cooperative checkpoints and restored on unwind. No timing sleep or retry is used.

The nested-domain and premature-funding-drop cases were observed failing against
the initial implementation before repair; the malformed-envelope scan likewise
returned Ok before cooperative splitting was added. The initial facade and
selector fixtures run in under a second, apart from compilation. No new target,
profile, timeout, fixture download or CI universe. Full maintenance estimates,
artifact-closure custody and serving/activation are outside these tests; see
[the runtime spec](../specs/EMBEDDED_RUNTIME_SPEC.md#bounded-pre-open-search-metadata-inspection).

The existing `//:hawdb_linux_ci_benchmark_dispatch_tests` script carrier also
checks a minimal valid fuzz report against the actual Shiro producer protocol
source, rejecting unknown protocols, incomplete capability coverage and failed
maintenance counts. Its six benchmark dispatch/diagnostic/failure assertions are
retained. This fast source-bound check reproduced the baseline v7-producer versus
v6-validator drift before the validator was updated; the real fuzz smoke remains
required. Replay: `bazel test --//:compression_test_support=true //:hawdb_linux_ci_benchmark_dispatch_tests`.
