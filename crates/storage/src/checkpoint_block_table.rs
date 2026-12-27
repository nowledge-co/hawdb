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

//! Ordered block table for block-level COW checkpoint generations.
//!
//! The pure zero-I/O table codec lives in
//! `hawdb_storage_codec::checkpoint_block_table` and is transparently
//! re-exported here; cooperative preparation and streaming stay in
//! `hawdb-storage`.

#[cfg(test)]
use crate::checkpoint_block::{
    CheckpointBlockKind, BLOCK_FORMAT_VERSION, MAX_CHECKPOINT_BLOCK_BYTES,
    MIN_CHECKPOINT_BLOCK_BYTES,
};
#[cfg(test)]
use hawdb_integrity::{Sha256Digest, SHA256_BYTES};
pub use hawdb_storage_codec::checkpoint_block_table::*;
#[cfg(test)]
use hawdb_storage_contracts::{ObjectKind, ObjectReference};

mod preparation;
pub(crate) use preparation::TablePreparation;

mod stream;
pub(crate) use stream::{TableDecoder, TableStream};

#[cfg(test)]
mod tests;
