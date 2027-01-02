# Search mapped-page release

Owner: `embedded_store::tests::release_mapped_pages_tests`
Lane: `Linux / root` via `//:hawdb_unit_general_tests` with vector search
Replay: `cargo test --locked -p hawdb --all-features --lib release_mapped_pages_tests`

Compare ordered hit IDs and exact score bits across four concurrent readers
and four rounds with release enabled against a serial disabled baseline.
Both use four CPU and four foreground I/O slots with a simulated 4 GiB
memory budget and 256 MiB result budget so host disk depth cannot
refuse a reader before the comparison. The separate Linux RSS test retains
host detection and checks file-backed mappings through `/proc/self/smaps`.
