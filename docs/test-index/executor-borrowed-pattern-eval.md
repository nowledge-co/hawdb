# Inline correlated pattern evaluation and zero-alloc graph match fast paths (#2341/#1615/#2163)

Owner: `expression::value::borrowed::pattern::tests::inline_pattern_buffers_preserve_small_and_heap_fallbacks` (hawdb-executor)
Lane: `//crates/executor:hawdb_executor_tests`
Replay: `cargo test --locked -p hawdb-executor --lib -- inline_pattern_buffers_preserve_small_and_heap_fallbacks`

## Covered invariants

- `borrowed/pattern.rs`: `SmallIdentities` (`0..=2` inline), `SmallRuns` (`0..=1` inline), and `SmallSeen` (`0..=1` inline) avoid per-row heap `Vec`/`BTreeSet` allocations for unseeded and single-seed correlated pattern evaluations while preserving exact deduplication and heap fallback past inline capacity.
- `graph_match.rs`: `PlacedPredicate::new` allocates zero `early`/`edge` vectors when `predicate_steps.is_empty()` (with safe `.get(...)` reads everywhere), `precompute_correlated_labels` resolves up to 2 single-ID labels (including unknown labels as `Some(&[])`) inline with zero heap allocation while keeping `precompute_match_labels` accounting byte-identical, and `UsedRelationships` avoids `BTreeSet<RelId>` allocation on 1-hop patterns while falling back seamlessly on multi-hop trails.
