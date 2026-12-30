# Stack-inline WAL OpFields decode fast path (#2161)

Owner: `wal::binary::tests::op_fields_inline_and_overflow_preserve_order_and_duplicate_semantics` (hawdb-storage)
Lane: `//crates/storage:hawdb_storage_tests`
Replay: `cargo test --locked -p hawdb-storage --lib -- wal::binary::tests::op_fields_inline_and_overflow_preserve_order_and_duplicate_semantics`

Protects the zero-allocation inline storage (`OP_INLINE_STRINGS = 4`,
`OP_INLINE_VARINTS = 4`, `OP_INLINE_MESSAGES = 8`) and `Vec` overflow paths
in `wal::binary::OpFields::parse` used by `OrdinaryOpDecoder`.

Verifies:
- `required_varint` and `required_string` preserve first-wins semantics
  (including repeated reads consuming the first slot) across inline and
  overflow boundaries.
- `strings_for` preserves wire order across inline and overflow slots.
- `properties_for` preserves last-wins `BTreeMap` insertion across inline and
  overflow slots.
- Unknown length-delimited fields with invalid UTF-8 bytes are safely skipped,
  while declared string fields with invalid UTF-8 fail closed.
No lane, profile, or persistent format changes.