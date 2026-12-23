# Column-group codecs, decoded footprint bounds, and multi-group splitting (#2266)

Owner: `hawdb_storage::column_group::encoding::tests`; `hawdb_storage::column_group::group::tests`; `hawdb_storage::store::graph_columnar_shadow::tests`
Lane: `//crates/storage:hawdb_storage_tests` (in `//:hawdb_presubmit_crate_tests`)
Replay: `cargo test --locked -p hawdb-storage column_group`; `cargo test --locked -p hawdb-storage graph_columnar_shadow`; `bazel test //crates/storage:hawdb_storage_tests --test_filter=column_group`

Protects cost-based column-group encoding selection (`Const`, `StringRaw`,
`HexString`, `StringDiff`, `StringPrefix`, `FloatByteSplit`, `DeltaIntByteSplit`,
`StringTableSplit`, `ByteTableSplit`, `RunLength`, `Dictionary`, `BitPackedInt`,
`Plain`), bit-packing round-trips, zstd context reuse, configurable qualified
Zstd compression levels (default `3` and archive profile `12`, plus fail-closed
rejection of unqualified levels), `MAX_CHUNK_DECODED_BYTES`
(`256 MiB`) decoded-amplification enforcement across all codecs,
`ColumnGroupWriter::write_split` multi-group partitioning by decoded budget, and
`GraphStore` columnar-shadow checkpoint/reopen equivalence and corruption
rejection.

The two full-limit (`> 256 MiB`) decoded-budget regressions
(`column_group::encoding::tests::encode_chunk_auto_enforces_decoded_footprint_consistently_across_all_codecs`
and
`column_group::group::tests::large_repeated_value_dataset_splits_by_decoded_budget_and_round_trips`)
share a process-wide mutex (`lock_large_decoded_budget_test`), build a single
`260 x 1 MiB` (~260 MiB) vector at a time without cloning, and drop the input
vector before decoding and checking one split `.colgrp` file at a time so peak
heap stays bounded near ~260 MiB under concurrent `libtest` execution. No
compilation profile, feature, or timeout override is added.
