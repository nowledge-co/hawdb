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
//! `hawdb-explain` and `hawdb-executor`) can depend on shared graph,
//! relational, scan, mutation, predicate, read-admission, and immutable-object
//! value types without pulling in the embedded filesystem storage engine.

#![cfg_attr(not(test), warn(clippy::print_stdout, clippy::print_stderr))]

pub mod adjacency;
pub mod crdt;
pub mod mutation;
pub mod object;
pub mod ports;
pub mod predicate;
pub mod projection;
pub mod read_view;
pub mod relational;
pub mod scan;
pub mod snapshot;
#[doc(hidden)]
pub mod spill_io;

pub use adjacency::{AdjacencyDirection, OrderedAdjacencyEntry};
pub use crdt::{
    CausalOrder, CrdtError, CrdtMerge, CrdtResult, HybridLogicalClock, LwwRegister, LwwTombstone,
    ReplicaId, VersionVector, MAX_REPLICAS,
};
pub use hawdb_core::ids::{NodeId, NodeRecord, ProjectedNodeRecord, RelId, RelRecord};
pub use object::{identity_digest, identity_hasher, ObjectKind, ObjectReference};
pub use ports::{
    verify_object_reference, BlockReader, CommitPublicationPort, ConsumerProgress,
    ControlCoordinationPort, FencingToken, LeaseState, ObjectMetadata, ObjectStorePort,
    ObjectValue, ObjectVersion, ProgressStore, ProgressUpdate, PutCondition, StoragePortError,
    StoragePortResult, TailDeltaEntry, TailOverlay,
};
pub use projection::{ProjectedGraphDefinition, ProjectedRelationshipPredicate};
pub use relational::{
    RelationalKey, RelationalOverflowRef, RelationalScalarType, RelationalValue, RelationalValueRef,
};
#[doc(hidden)]
pub use scan::scan_pruning_report_value;
pub use scan::{
    EndpointCandidates, GraphScanControl, RangeBound, RelationshipEndpoints,
    RelationshipSeedConstraints, ScanPredicate, ScanPruningReport, ScanPruningStrategy,
    ScanPruningTargetKind, ScanSegmentFallback, SegmentReadExecutionReport,
};
pub use snapshot::SnapshotIdentity;
