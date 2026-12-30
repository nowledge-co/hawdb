# Borrowed Projection Preparation Without Temporary BTreeMap (#2341)

Owner: `crates/executor/src/expression/projection.rs`, `crates/executor/src/expression/projection/tests.rs`
Lane: `//:hawdb_executor_unit_tests`
Replay: `cargo test --locked -p hawdb-executor --lib expression::projection`

## Purpose & Failure Modes

Verifies that `prepare_borrowed_projection` avoids allocating a temporary `BTreeMap<String, ProjectedValue<'a>>` and per-column `String` clones for unique projections without seed annotations while keeping exact `BTreeMap` lexicographical column ordering, evaluation order, memory admission, and duplicate/annotation semantics:

- **Inline-2 `Small` and flat `Vec` fast paths**: `prepare_borrowed_projection_sorts_small_and_flat_and_falls_back_for_dups_or_annotations` verifies that unsorted unique projections of `<= 2` columns use `PreparedProjectionValues::Small`, `> 2` columns use `PreparedProjectionValues::Flat`, both emit keys in strict lexicographical order matching `BTreeMap`, and ledger usage returns to `0` on release.
- **Duplicate aliases and seed annotations**: verifies both fall back to `PreparedProjectionValues::Map` preserving `"value#2#2"` suffixing and seed-annotation overwrite behavior.
- **Declaration-order evaluation**: `prepare_borrowed_projection_evaluates_unsorted_items_in_declaration_order` verifies that unsorted items are evaluated in declaration order before sorting, so an earlier item's error short-circuits subsequent evaluations and releases the working lease cleanly.

## Scope

- Default-feature unit tests in `hawdb-executor` (`expression::projection::tests`).
- No `pub` API, wire-format, `Cargo.*`, or `BUILD.bazel` changes.
