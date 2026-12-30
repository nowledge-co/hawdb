# Analytics Streaming Double-Buffer and Louvain Membership (#2341)

Owner: `crates/analytics/src/streaming.rs`
Lane: `//crates/analytics:hawdb_analytics_tests`
Replay: `cargo test --locked -p hawdb-analytics --all-targets`

## Purpose & Failure Modes

Verifies the allocation reductions in `crates/analytics/src/streaming.rs` for `#2341`:

- **Double-buffered `page_rank`**: `page_rank` reuses one lazily allocated `next: Vec<f64>` across iterations via `fill` + `std::mem::swap`, preserving the exact IEEE-754 addition order (`(1.0 - damping) * initial_rank` then `+= share`), periodic checkpoints, and zero-iteration behavior (`page_rank_double_buffer_is_bit_exact_and_handles_zero_iterations`).
- **Intrusive `CommunityMembers` in `single_level_louvain_internal`**: replaces `Vec<BTreeSet<NodeId>>` with flat `head`/`prev`/`next` intrusive doubly-linked lists plus cached `min_node: Vec<NodeId>` with lazy recomputation when the departing node equals the current minimum (`community_members_matches_btreeset_on_min_removal_empty_and_repopulate`, `louvain_equal_gain_tie_break_matches_btreeset_oracle`).
- Covers emptying a community, re-inserting a node larger than the emptied community's fallback ID, removing the active minimum, and equal-gain `Ordering::Equal` tie-breaking in both weighted and unweighted modes against a `BTreeSet` reference oracle.

## Scope

- Default-feature unit tests in `hawdb-analytics` (`streaming::tests`).
- No `pub` API, memory-estimate (`lib.rs`), `Cargo.*`, or `BUILD.bazel` changes.
