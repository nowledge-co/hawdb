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

//! Pure, zero-I/O immutable storage wire and block codecs (Stage 4a of #2262).
//!
//! This crate contains byte-only format primitives shared by the embedded
//! storage engine and storage-neutral consumers. It performs no filesystem or
//! OS handle I/O and forbids `unsafe` code.

#![deny(unsafe_code)]

pub mod checkpoint_block;
pub mod checkpoint_block_descriptor;
pub mod checkpoint_block_manifest;
pub mod checkpoint_block_table;
pub mod row_page_dir;
pub mod wire;
