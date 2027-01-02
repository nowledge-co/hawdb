// Copyright 2026 Nowledge
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//! The engine-wide persistent format version.
//!
//! A database directory is written in many independently versioned codecs
//! (manifests, WAL envelopes, row pages, segments; see docs/STORAGE.md).
//! Each codec refuses versions it does not support. This single integer
//! summarizes all of them for embedding hosts: two HawDB releases with the
//! same value read each other's databases; a different value means the host
//! must carry its data across with a logical dump (docs/LOGICAL_DUMP.md).
//!
//! Bump it in the same change as any persistent codec, magic, version or
//! layout change that makes an existing database unreadable, and regenerate
//! `docs/persistent-format.lock` with
//! `python3 scripts/check-persistent-format.py --update`. CI fails while the
//! lock and the persistent codec constants disagree.

/// Engine-wide persistent format version (docs/STORAGE.md, "Persistent
/// format version").
///
/// Version 6 (#1737): checkpoints no longer write the legacy full-row
/// `relational.N.hawdb` file; the canonical row-page and overflow roots carry
/// the relational state. Version 6 reads every database version 5 reads.
/// Version 5 releases (HawDB 0.37) open version 6 databases only with
/// OutOfCore residency and Authoritative relational indexes and refuse every
/// other configuration with `RELATIONAL_CHECKPOINT_LAYOUT_FORMAT`.
///
/// Version 7 (#1641): outer manifest v2 explicitly binds carried graph
/// generations. Earlier binaries reject that manifest revision.
/// Version 8 (#1960): outer manifest v3 separates adjacency origins from the
/// canonical graph bundle while preserving one checkpoint replay boundary.
/// Version 9 (#2161/#2221): canonical adjacency entries reference canonical
/// relationships without copying inline payloads.
/// Version 10 (#2161): compact CSR adjacency blocks (~16 KiB) with varint-delta
/// neighbor lists and last-keyed descriptors, plus compact varint canonical
/// records with persisted segment offset indexes. Earlier stores are refused
/// with `HawDBError::UnsupportedStorageFormat`.
/// Version 11 (#2251): outer manifest v4 separates property-projection origin
/// (`property_projection_generation` / `property_projection_source_commit_epoch`)
/// from the canonical graph bundle so index-only DDL checkpoints reuse canonical,
/// spill, and adjacency artifacts. Reads v1-v3 manifests; earlier binaries
/// refuse v4 manifests with `HawDBError::UnsupportedStorageFormat` (code
/// `"unsupported_storage_format"`, non-retryable).
/// Version 12 (#3081): new databases write `SKRPGM06` chunked COW row-page
/// directories (`SKRPDB01`) by default and existing writable `SKRPGM02..=05`
/// databases are automatically migrated in the background. Earlier binaries
/// supporting only up to `SKRPGM05` refuse migrated/new stores with
/// `HawDBError::UnsupportedStorageFormat` (`found: 6, supported: 5`) before
/// any mutation.
pub const PERSISTENT_FORMAT_VERSION: u32 = 12;
