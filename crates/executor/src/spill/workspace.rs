// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

use crate::{QueryMemoryAccount, QueryMemoryLease};
use hawdb_core::{HawDBError, Result, RuntimeMemoryPhase};
use std::num::NonZeroUsize;

pub(crate) struct SpillWorkspaceMemory {
    pub buffer: NonZeroUsize,
    pub bytes: usize,
    _memory: Option<QueryMemoryLease>,
    _phase: Option<Box<dyn RuntimeMemoryPhase>>,
}

impl SpillWorkspaceMemory {
    pub(crate) fn reserve(
        account: Option<&QueryMemoryAccount>,
        streams: usize,
        metadata: usize,
        headroom: usize,
        limit: Option<usize>,
        share: usize,
    ) -> Result<Self> {
        debug_assert!(streams > 0 && share > 0);
        // Leave room for output/parent batches; buffer size is a throughput
        // choice, while record and key admission remain independent hard limits.
        let available = account
            .map_or(usize::MAX, |account| {
                account
                    .available_bytes()
                    .min(account.query_available_bytes().saturating_sub(headroom))
            })
            .min(limit.unwrap_or(usize::MAX))
            .saturating_sub(metadata);
        // Planned groups already reserve their complete head set. Shared-account
        // pair/output merges leave room for incremental decoded/output batches.
        let mut buffer =
            NonZeroUsize::new((available / streams / share).clamp(1, super::SPILL_IO_BUFFER_BYTES))
                .unwrap();
        let (bytes, memory, phase) = loop {
            let bytes = metadata.saturating_add(streams.saturating_mul(buffer.get()));
            // Serial merges still need head/key/output workspace. Parallel
            // groups pass zero because their child accounts prepaid that state.
            let phase = account
                .map(|account| {
                    account.enter_phase(NonZeroUsize::new(bytes.saturating_add(headroom)).unwrap())
                })
                .transpose();
            let phase = match phase {
                Ok(phase) => phase.flatten(),
                Err(error) if buffer.get() > 1 && is_capacity_error(&error) => {
                    buffer = NonZeroUsize::new((buffer.get() / 2).max(1)).unwrap();
                    continue;
                }
                Err(error) => return Err(error),
            };
            match account.map(|account| account.reserve(bytes)).transpose() {
                Ok(memory) => break (bytes, memory, phase),
                Err(error) if phase.is_some() && buffer.get() > 1 && is_capacity_error(&error) => {
                    // Throughput buffers may shrink; mandatory metadata and
                    // headroom never do. Drop the failed phase before retrying.
                    drop(phase);
                    buffer = NonZeroUsize::new((buffer.get() / 2).max(1)).unwrap();
                }
                Err(error) => return Err(error),
            }
        };
        Ok(Self {
            buffer,
            bytes,
            _memory: memory,
            _phase: phase,
        })
    }
}

pub(crate) fn is_capacity_error(error: &HawDBError) -> bool {
    matches!(error,
        HawDBError::ResourceBudgetExceeded(cause) if cause.resource == hawdb_core::ResourceBudgetKind::MemoryBytes
    ) || matches!(
        error,
        HawDBError::FileDescriptors(hawdb_core::error::FileDescriptorError::BudgetExceeded { .. })
    )
}

/// Elastic ownership for generic merge readers/writers. Fixed execution keeps
/// its existing buffer and descriptor paths. Declare this before the streams so
/// the streams are destroyed before their allocation/descriptor custody.
#[derive(Clone)]
pub(crate) struct MergeBuffers {
    memory: std::sync::Arc<SpillWorkspaceMemory>,
    files: hawdb_storage_contracts::spill_io::SpillIoContext,
}

pub(crate) struct MergeWorkspace {
    buffers: Option<MergeBuffers>,
    descriptors: Option<hawdb_storage_contracts::spill_io::SpillDescriptorReservation>,
}

impl MergeWorkspace {
    pub(crate) fn new<'a>(
        spill: &crate::kernel::SpillBudgetTracker,
        runs: impl ExactSizeIterator<Item = &'a super::SpillRun>,
        writer: bool,
    ) -> Result<Self> {
        if let Some(buffers) = spill.merge_buffers() {
            return Ok(Self {
                buffers: Some(buffers.clone()),
                descriptors: None,
            });
        }
        let Some(account) = spill.elastic_io_account() else {
            return Ok(Self {
                buffers: None,
                descriptors: None,
            });
        };
        let streams = runs.len().saturating_add(usize::from(writer)).max(1);
        let metadata = runs
            .len()
            .saturating_mul(std::mem::size_of::<super::SpillReader>())
            .saturating_add(usize::from(writer) * std::mem::size_of::<super::SpillWriter>());
        let headroom = if spill.has_prepaid_staging() {
            0
        } else {
            runs.fold(0usize, |total, run| {
                total
                    .saturating_add(run.merge_record_bytes())
                    .saturating_add(run.staging_bytes())
            })
        };
        let headroom = headroom.saturating_add(if writer {
            spill.merge_metadata_headroom()?
        } else {
            0
        });
        let memory =
            SpillWorkspaceMemory::reserve(Some(&account), streams, metadata, headroom, None, 4)?;
        let (descriptors, files) = spill.reserve_merge_descriptors(streams)?;
        Ok(Self {
            buffers: Some(MergeBuffers {
                memory: std::sync::Arc::new(memory),
                files,
            }),
            descriptors: Some(descriptors),
        })
    }

    pub(crate) fn into_parts(
        self,
    ) -> (
        Option<MergeBuffers>,
        Option<hawdb_storage_contracts::spill_io::SpillDescriptorReservation>,
    ) {
        (self.buffers, self.descriptors)
    }

    pub(crate) fn reader(&self, run: &super::SpillRun) -> Result<super::SpillReader> {
        match &self.buffers {
            Some(buffers) => run.reader_with_context(buffers.memory.buffer, &buffers.files),
            None => run.reader(),
        }
    }

    pub(crate) fn create_run(
        &self,
        spill: &crate::kernel::SpillBudgetTracker,
        operator: &str,
    ) -> Result<(super::SpillRun, super::SpillWriter)> {
        match &self.buffers {
            Some(buffers) => {
                spill.create_run_with_context(operator, buffers.memory.buffer, Some(&buffers.files))
            }
            None => spill.create_run(operator),
        }
    }
}
