# Search private-stage cleanup dispositions (#867, #846)

Owner: `hawdb-search` generation-writer spool `stage_tests` and `tests::io_waves`
Lane: existing `//crates/search:hawdb_search_tests` and feature-profile unit variants; isolated `//crates/search:hawdb_search_io_wave_tests` and its feature-profile variants
Replay: `cargo test --locked -p hawdb-search --lib spool::`; `cargo test --locked -p hawdb-search --lib io_waves:: -- --test-threads=1`; repeat with `--no-default-features` for the minimal library

Protects public cleanup reports when a writer drops behind an occupied I/O
wave, a retry lacks fresh admission, or an admitted retry is cancelled while
awaiting that wave. Exhaustive Rust literals and patterns pin the original report fields.
The detailed API counts pending I/O saturation as a subset of the original
blocked total and distinguishes it from persistent or unknown failures. Pre-effect memory/I/O refusal preserves the previous
pending disposition, native evidence, retained memory and disk reservation;
`admission_refusals` counts only the current call's refused attempts. Cancellation
remains typed. A later admitted retry removes the stage and releases accounting.
The persistent-unlink regression also proves that an unadmitted retry neither
hides that failure nor touches the retained evidence.

Reuse the existing complete feature matrices and exclusive I/O-wave runner;
there is no new CI lane, timeout or compilation profile. Other spool regressions
retain descriptor-change reopen, flat-stage refusal, root-capacity isolation,
round-robin progress and unwind custody. This does not qualify crashed-stage
discovery, same-root capacity abandonment, native alias safety or operator
remediation; those remain separate #867/#392 acceptance requirements.
