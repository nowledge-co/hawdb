// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

use super::*;
use hawdb_storage_contracts::spill_io::{SpillDescriptorReservation, SpillIoContext};

pub(super) struct Buffers {
    pub files: SpillIoContext,
    memory: spill::workspace::SpillWorkspaceMemory,
}

impl std::ops::Deref for Buffers {
    type Target = spill::workspace::SpillWorkspaceMemory;
    fn deref(&self) -> &Self::Target {
        &self.memory
    }
}

pub(super) struct Workspace {
    buffers: Buffers,
    descriptors: SpillDescriptorReservation,
}

impl std::ops::Deref for Workspace {
    type Target = Buffers;
    fn deref(&self) -> &Buffers {
        &self.buffers
    }
}

impl Workspace {
    fn metadata_bytes(readers: usize) -> usize {
        readers.saturating_mul(
            size_of::<Entry>()
                .saturating_add(size_of::<spill::SpillReader>())
                .saturating_add(size_of::<&spill::SpillRun>()),
        )
    }

    pub fn minimum_bytes(readers: usize) -> usize {
        Self::metadata_bytes(readers).saturating_add(readers.saturating_add(1))
    }

    /// Preferred I/O workspace giving at least 512 B per stream so merges do
    /// not degenerate into 1-byte syscall storms when a narrower fan-in fits.
    pub fn preferred_bytes(readers: usize) -> usize {
        Self::metadata_bytes(readers).saturating_add(readers.saturating_add(1).saturating_mul(512))
    }

    pub fn into_parts(self) -> (Buffers, SpillDescriptorReservation) {
        (self.buffers, self.descriptors)
    }

    pub fn new(
        spill: &SpillBudgetTracker,
        account: Option<&QueryMemoryAccount>,
        readers: usize,
        headroom: usize,
        writer: bool,
        limit: Option<usize>,
    ) -> Result<Self> {
        let streams = readers.saturating_add(usize::from(writer)).max(1);
        let headroom = headroom.saturating_add(if writer {
            spill.merge_metadata_headroom()?
        } else {
            0
        });
        let memory = spill::workspace::SpillWorkspaceMemory::reserve(
            account,
            streams,
            Self::metadata_bytes(readers),
            headroom,
            limit,
            if limit.is_some() { 1 } else { 4 },
        )?;
        let (descriptors, files) = spill.reserve_merge_descriptors(streams)?;
        Ok(Self {
            buffers: Buffers { files, memory },
            descriptors,
        })
    }
}

pub(super) use spill::workspace::is_capacity_error;

#[cfg(test)]
mod tests {
    use super::*;
    use hawdb_qos::unstable::{ElasticMemoryPolicy, ElasticMemoryPool};
    use std::num::NonZeroU64;

    #[test]
    fn elastic_workspace_shrinks_buffers_but_protects_heads_and_live_custody() {
        let n = |bytes| NonZeroU64::new(bytes).unwrap();
        let pool =
            ElasticMemoryPool::new(n(16 * 1024), n(1), NonZeroUsize::new(4).unwrap()).unwrap();
        let owner = pool
            .request(ElasticMemoryPolicy::new(n(1), n(1), n(16 * 1024)).unwrap())
            .unwrap()
            .try_admit()
            .unwrap()
            .unwrap();
        let other = pool
            .request(ElasticMemoryPolicy::new(n(6 * 1024), n(6 * 1024), n(16 * 1024)).unwrap())
            .unwrap()
            .try_admit()
            .unwrap()
            .unwrap();
        let task = owner
            .bind_task_context(RuntimeTaskContext::default())
            .unwrap();
        let memory = ExecutionMemoryConfig::default();
        let ledger = QueryMemoryLedger::for_query(&memory, Some(&task)).unwrap();
        let spill = SpillBudgetTracker::with_ledger("phase test", &memory, &ledger);
        let account = spill.merge_io_account().unwrap();
        let workspace = Workspace::new(&spill, Some(&account), 2, 2048, true, None).unwrap();
        assert!(workspace.buffer.get() < spill::SPILL_IO_BUFFER_BYTES);
        assert_eq!(ledger.snapshot().used_bytes, workspace.bytes);
        assert_eq!(owner.snapshot().used_bytes, workspace.bytes as u64);
        assert_eq!(owner.release_unused(), 0);
        assert_eq!(
            owner.snapshot().granted_bytes,
            1 + workspace.bytes as u64 + 2048 + spill.merge_metadata_headroom().unwrap() as u64
        );
        pool.set_growth_paused(true);
        assert_eq!(task.reclaim_unused_memory(), 0);
        drop(workspace);
        assert_eq!(ledger.snapshot().used_bytes, 0);
        assert_eq!(owner.snapshot().granted_bytes, 1);
        pool.set_growth_paused(false);
        // Mandatory heads cannot be shrunk into a successful partial merge.
        assert!(Workspace::new(&spill, Some(&account), 2, 16 * 1024, true, None).is_err());
        assert_eq!(owner.snapshot().granted_bytes, 1);
        assert_eq!(ledger.snapshot().used_bytes, 0);
        drop((owner, other));
        assert_eq!(pool.snapshot().granted_bytes, 0);
    }
}
