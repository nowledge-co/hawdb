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

#![deny(unsafe_code)]

//! Storage-neutral data contracts extracted from `hawdb-storage`.
//!
//! This crate is intentionally free of OS filesystem APIs, directory locks,
//! local WAL layouts, and platform-specific I/O so upper crates (such as
//! `hawdb-explain`) can depend on shared scan and immutable-object value types
//! without pulling in the embedded filesystem storage engine.

pub mod object;
pub mod scan;

pub use object::{identity_digest, identity_hasher, ObjectKind, ObjectReference};
#[doc(hidden)]
pub use scan::scan_pruning_report_value;
pub use scan::{GraphScanControl, ScanPruningReport, ScanPruningStrategy, ScanPruningTargetKind};
