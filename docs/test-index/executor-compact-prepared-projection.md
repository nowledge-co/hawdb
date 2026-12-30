# `SmallBorrowedProjection::new_unique` for 1–8 computed projections in `crates/executor/src/expression/projection.rs`

Owner: `expression::projection::tests::small_unique_projection_accepts_computed_up_to_8_and_rejects_dups_and_9` (`hawdb-executor`)
Lane: `//crates/executor:hawdb_executor_tests` (existing executor unit lane)
Replay: `cargo test --locked -p hawdb-executor --lib -- expression::projection`

Previously, `SmallBorrowedProjection::new` only accepted `Property`, `Id`, and
`Literal` items, so computed Cypher projections with 3 to 8 columns (such as
`CASE`, arithmetic, `size()`, or string concatenation) fell back to
`prepare_borrowed_projection`, which only inlined `<= 2` slots and
heap-allocated a `Vec<(&'a str, ProjectedValue<'a>)>` (`240-320 B`) on every
row.

Expanding `PreparedProjectionValues::Small` directly to 8 slots triggered
`clippy::large_enum_variant` (`544 B` vs `24 B` `Flat`, `552 B` vs `72 B`
`Map` because `ProjectedValue<'a>` is `64 B`) and regressed 2-column, 9-column,
and duplicate-alias controls on the stack by `+1.2%..+6.9%`.

Instead, this change leaves `PreparedProjectionValues` compact at 2 slots and
adds `SmallBorrowedProjection::new_unique` reusing the existing 8-slot
`SmallProjectionValues` struct (no enum bloat, zero `clippy::large_enum_variant`,
zero `#[allow]`, zero `expression.rs` changes). `crates/executor/src/scan.rs`
dispatches unique computed `1..=8`-column projections through
`SmallBorrowedProjection::new_unique` while keeping simple projections on
`SmallBorrowedProjection::new`, and `9+`-column or duplicate-alias projections
on `PreparedProjectionValues`.

The regression test verifies `SmallBorrowedProjection::new_unique` accepts
computed unique projections for widths `1..=8`, rejects empty, duplicate-alias,
and 9-column lists, preserves `projection_preparation_bytes` admission, emits
exact values for 8 unsorted columns, and short-circuits declaration-order
evaluation errors at column 4 with zero ledger leak.

No lane, profile, or persistent format changes.
