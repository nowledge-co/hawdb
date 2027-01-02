# Chunked COW row-page directory (`SKRPGM06` + `SKRPDB01`) (#3081)

Owner: `relational::row_page::publication::tests::chunked_dir` (hawdb-storage), `row_page_dir::tests` (hawdb-storage-codec)
Lane: `//crates/storage:hawdb_storage_tests`
Replay: `cargo test --locked -p hawdb-storage --lib -- relational::row_page::publication::tests::chunked_dir`

Protects the `SKRPGM06` chunked COW row-page directory format and pure zero-I/O
`SKRPDB01` block codec introduced for B1 Phase 3 (`ref #3081`), alongside full
`SKRPGM02..=SKRPGM05` backward compatibility.

Verifies:
- `SKRPDB01` leaf and interior block encoding/decoding round-trips, tamper
  rejection (CRC32C + SHA-256), unsupported version refusal, and strict
  non-overlapping bound validation.
- Lossless upgrade from `SKRPGM05` to `SKRPGM06` reuses existing physical
  `.pages.hawdb` files without rewriting row data and emits no `.descriptors.hawdb`
  or `.keys.hawdb` files.
- Incremental updates reuse unchanged tables verbatim (`0 B`) and disjoint
  subtrees from prior `dir_gen` files, maintaining exact `physical_generations`
  occupancy and snapshot isolation for pinned readers.
- Interrupted migration stops (`CandidatePagesDurable`, `CandidateRootDurable`,
  `CandidateManifestDurable`) leave the prior `SKRPGM05` root cleanly readable.
- Deleted page IDs, forced directory compaction (`dir_generations` shrinking to
  the current generation), gap/boundary lookup parity, and fail-closed `Corrupt`
  rejection on a flipped directory-block bit.
- Mixed same-generation table deletion (`alpha`) + incremental update (`beta`)
  retains historical `dir_gen` files via transitive external-reference closure,
  survives G1 pin release + GC + reopen + backup/restore closure copy with the
  untouched `beta` key range intact, and catches 1-bit flips inside historical
  blocks.
- Overlapping distinct `logical_page_id` rejection, shifted `logical_page_id`
  deduplication, cross-subtree dirty boundary rejection, schema-mismatch
  rejection, and `start_ordinal > 0` read-count/bounds checks.
- Physical page rewrite (`persist_generation_compacting`) under `SKRPGM06`
  propagates `CheckpointWorkContext` and updates `relocated_page_count` and
  `physical_generations`.
No default-format break; `SKRPGM02..=05` remain directly readable and writable.
