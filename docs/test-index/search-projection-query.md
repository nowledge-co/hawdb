# Bounded projection queries

Owner: `embedded_store::tests::search_projection_document_lookup_tests`
Lane: `//:hawdb_unit_general_tests` (native embedded library)
Replay: `cargo test --locked -p hawdb --lib search_projection_document_lookup_tests`

Two graph-maintained rows exercise resident and incremental out-of-core
lookup, complete scans, count-only results, exclusive ID pages, exact case,
missing and deleted keys, duplicate elimination, residuals and budget errors.
Compare logical examined rows with the scan control. This does not measure
physical bytes or elapsed latency. No external fixture or timing threshold.

The incremental fixture has two additional bootstrap rows. A scan control
uses a redundant disjunction to compare the same count against ID lookup.
Before catch-up, the test feeds a bounded SQL page to Cypher UNWIND and
OPTIONAL MATCH in the same snapshot. A deleted graph node still has a
projection row and a null graph match. After catch-up that ID disappears.

## Text key probe planning

Owner: `relational_sargability::tests::text_key_probes_require_a_complete_conjunct_and_obey_admission`
Lane: `//crates/optimizer-relational:hawdb_optimizer_relational_tests`
Replay: `cargo test --locked -p hawdb-optimizer-relational text_key_probes`

The optimizer test uses ASTs with parameters to check deduplication,
probe admission, the smaller conjunct and fallback for OR or another key.
The embedded family above exercises the relational executor against both
storage providers and validates the resulting access evidence.
