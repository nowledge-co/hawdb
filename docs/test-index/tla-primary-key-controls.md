# Primary-key predicate negative-control diagnostics (#2228)

Owner: `HawDBPrimaryKeyPredicate`; `HawDBPrimaryKeyPredicateExtractOr`; `HawDBPrimaryKeyPredicateDropAbsent`; `scripts/check-storage-tla.sh --check-mutants`
Lane: `//docs/tla:storage_models` (post-merge TLA+ lane); manually verify affected models and the complete strict mutant manifest before review
Replay: `bazel test //docs/tla:HawDBPrimaryKeyPredicate_check //docs/tla:HawDBPrimaryKeyPredicateExtractOr_check //docs/tla:HawDBPrimaryKeyPredicateDropAbsent_check`; `scripts/check-storage-tla.sh --check-mutants`

Protects the exact invariant-name contract for invalid key extraction through
OR. That mutation can violate either the extracted key bound or stable replay
first. Its config checks `PredicateReplaySafe`, the conjunction of both original
obligations, and the registry requires that exact diagnostic. The positive config
keeps both predicates individually; dropping absent intents still requires
`ReplayStable`.

Scope remains two keys, two non-NULL values, absent rows and the complete
original predicate enumeration (14,904 initial cases). Inspect all three
`result.txt` and `tlc.log` files: positive completion and the two exact expected
violations are required. No worker, timeout, profile or runtime-engine changes.
See [the proof](../tla/PRIMARY_KEY_PREDICATE_MVCC_PROOF.md) for model limits.
