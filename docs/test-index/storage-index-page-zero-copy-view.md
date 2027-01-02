# Zero-copy IndexPageView and verified directory caching (#2201)

Owner: hawdb_storage::index_page::view_tests
Lane: `//crates/storage:hawdb_storage_tests` (existing required storage lane)
Replay: `cargo test --locked -p hawdb-storage --lib index_page::view_tests`

Verifies that `IndexPageDirectory` and zero-copy `IndexPageView` round-trip all
four immutable index page kinds (`Root`, `Interior`, `Leaf`, `Posting`) with
exact parity against `ImmutableIndexPage::decode_slot`, enforce every stricter
caller `ImmutableIndexPageLimits` field in O(1), skip redundant cryptographic
and trailing-padding validation only on `page_integrity_verified()` cache
entries, and fail closed on trailing-byte, forged-CRC/SHA-256, and unverified
cache entry corruption while releasing all `SegmentCache` pins.
