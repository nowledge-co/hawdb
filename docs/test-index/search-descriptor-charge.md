# Search descriptor reader memory charge (#3242)

Owner: `document_encoding::descriptor::decode::tests::descriptor_charge_covers_the_live_allocation_of_each_shape` (hawdb-search, `crates/search/src/document_encoding/descriptor/decode/tests.rs`)
Lane: existing `hawdb-search` unit lane
Replay: `cargo test --locked -p hawdb-search --features vector-search --lib -- document_encoding::descriptor::decode`

The reader charges a decoded segment descriptor by B-tree node sizes. The charge
must never be below the live allocation of the decoded records, across many
fields, empty columns, long keys, many distinct values, one-row segments and
sparse segments. No persistent format changes.
