# Composite key mutation candidates (#2163)

Owner: `crates/storage/src/relational.rs`
Lane: Existing native hawdb-storage unit suite, ordinary checked profile.
Replay: `cargo test --locked -p hawdb-storage --lib relational::`

Check that a bound parent equality visits only the contiguous child keys and retains residual filtering. An OR must fall back and honor early stop. Resident page and index tests cover in-place value replacement, including split accounting and unchanged keys.

No external fixture, new CI lane, or timeout change. The separate manual
OLTP workload is documented in [the laboratory README](../../tools/oltp/README.md).
