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

//! Storage-neutral contracts shared across embedded HawDB and HawDB Cloud.
//!
//! This crate is intentionally free of OS filesystem APIs, directory locks,
//! local WAL layouts, and platform-specific I/O so upper layers (`explain`,
//! optimizers, executors, planners, and Cloud adapters) can depend on stable
//! storage/consensus/CRDT contracts without pulling in the embedded filesystem
//! storage engine.

pub mod crdt;
pub mod object;
pub mod ports;
pub mod scan;
pub mod snapshot;

pub use crdt::{
    CausalRowClock, ColumnLwwState, CrdtMergeError, GraphEndpointVisibility, Hlc, HlcClockError,
    RowCompactionDisposition, SiteId,
};
pub use object::{
    identity_digest, identity_hasher, BlockIoBudget, BlockReader, BlockReaderError, BlockRequest,
    ConditionalPut, ObjectKind, ObjectMetadata, ObjectReference, ObjectStoreError, ObjectStorePort,
    VerifiedBlock,
};
pub use ports::{
    CommitPublicationPort, ControlCoordinationPort, EmptyTailOverlay, LogicalCommitEnvelope,
    ProgressStore, ProjectionWatermark, ReadBarrier, TailOverlay,
};
pub use scan::{GraphScanControl, ScanPruningReport, ScanPruningStrategy, ScanPruningTargetKind};
pub use snapshot::{
    CommitToken, DatabaseId, DurabilityHint, LogStreamId, SnapshotIdentity, TableGroupId, TabletId,
    TenantId,
};
