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

//! Storage-neutral immutable object identity contracts.

use hawdb_integrity::{IntegrityHasher, Sha256Digest};

const IDENTITY_DOMAIN: &[u8] = b"HAWDB-IMMUTABLE-OBJECT-V1\0";

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
#[repr(u8)]
pub enum ObjectKind {
    Checkpoint = 1,
    SealedWal = 2,
    SealedRoot = 3,
    CheckpointArtifact = 4,
    DurableManifest = 5,
    CheckpointBlock = 6,
    CheckpointBlockTable = 7,
    CheckpointBlockManifest = 8,
    CheckpointBlockDescriptor = 9,
}

impl ObjectKind {
    pub const fn current_format_version(self) -> u16 {
        match self {
            Self::SealedRoot
            | Self::CheckpointBlock
            | Self::CheckpointBlockTable
            | Self::CheckpointBlockManifest => 2,
            Self::Checkpoint
            | Self::SealedWal
            | Self::CheckpointArtifact
            | Self::DurableManifest
            | Self::CheckpointBlockDescriptor => 1,
        }
    }

    pub const fn directory(self) -> &'static str {
        match self {
            Self::Checkpoint => "checkpoint",
            Self::SealedWal => "sealed-wal",
            Self::SealedRoot => "sealed-root",
            Self::CheckpointArtifact => "checkpoint-artifact",
            Self::DurableManifest => "durable-manifest",
            Self::CheckpointBlock => "checkpoint-block",
            Self::CheckpointBlockTable => "checkpoint-block-table",
            Self::CheckpointBlockManifest => "checkpoint-block-manifest",
            Self::CheckpointBlockDescriptor => "checkpoint-block-descriptor",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct ObjectReference {
    pub kind: ObjectKind,
    pub format_version: u16,
    pub byte_length: u64,
    pub sha256: Sha256Digest,
}

impl ObjectReference {
    #[inline]
    pub fn for_bytes(kind: ObjectKind, format_version: u16, bytes: &[u8]) -> Self {
        Self {
            kind,
            format_version,
            byte_length: bytes.len() as u64,
            sha256: identity_digest(kind, format_version, bytes),
        }
    }

    pub fn path_component(self) -> String {
        self.sha256.to_string()
    }
}

#[inline]
pub fn identity_hasher(kind: ObjectKind, format_version: u16, byte_length: u64) -> IntegrityHasher {
    let mut hasher = IntegrityHasher::new();
    hasher.update(IDENTITY_DOMAIN);
    hasher.update(&[kind as u8]);
    hasher.update(&format_version.to_le_bytes());
    hasher.update(&byte_length.to_le_bytes());
    hasher
}

#[inline]
pub fn identity_digest(kind: ObjectKind, format_version: u16, bytes: &[u8]) -> Sha256Digest {
    let mut hasher = identity_hasher(kind, format_version, bytes.len() as u64);
    hasher.update(bytes);
    hasher.finish().sha256
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn object_reference_domain_separates_kind_and_format_version() {
        let payload = b"immutable-payload";
        let checkpoint_v1 = ObjectReference::for_bytes(ObjectKind::Checkpoint, 1, payload);
        let checkpoint_v2 = ObjectReference::for_bytes(ObjectKind::Checkpoint, 2, payload);
        let wal_v1 = ObjectReference::for_bytes(ObjectKind::SealedWal, 1, payload);

        assert_eq!(checkpoint_v1.byte_length, payload.len() as u64);
        assert_ne!(checkpoint_v1.sha256, checkpoint_v2.sha256);
        assert_ne!(checkpoint_v1.sha256, wal_v1.sha256);
        assert_eq!(
            checkpoint_v1.path_component(),
            checkpoint_v1.sha256.to_string()
        );
        assert_eq!(ObjectKind::SealedRoot.current_format_version(), 2);
        assert_eq!(ObjectKind::CheckpointBlock.current_format_version(), 2);
        assert_eq!(ObjectKind::CheckpointBlock.directory(), "checkpoint-block");
    }
}
