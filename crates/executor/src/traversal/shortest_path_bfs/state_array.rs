// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

//! Append-only graph state with a mutable resident tail. External mode is used
//! only by single-shortest-path discovery, whose older parent links never change.

use super::*;
use crate::kernel::SpillBudgetTracker;
use crate::spill::SpillRun;
use std::io::SeekFrom;
use std::sync::Arc;

const TAIL: usize = 256;
const LEVELS: usize = 32;

pub(super) trait Record: Copy {
    const WIDTH: usize;
    fn encode(self, bytes: &mut [u8]);
    fn decode(bytes: &[u8]) -> Self;
}

pub(super) enum StateArray<T> {
    Memory(Vec<T>),
    External(Box<External<T>>),
}

impl<T> Default for StateArray<T> {
    fn default() -> Self {
        Self::Memory(Vec::new())
    }
}

pub(super) struct External<T> {
    tail: Vec<T>,
    tail_start: usize,
    runs: [Option<Chunk>; LEVELS],
    spill: Arc<SpillBudgetTracker>,
}

struct Chunk {
    run: SpillRun,
    start: usize,
    len: usize,
}

impl<T: Record> StateArray<T> {
    pub(super) fn external_memory_bytes() -> usize {
        External::<T>::memory_bytes()
    }

    pub(super) fn external(
        spill: Arc<SpillBudgetTracker>,
        tracker: &mut OperatorMemoryTracker,
    ) -> Result<Self> {
        charge(tracker, External::<T>::memory_bytes())?;
        let mut tail = Vec::new();
        tail.try_reserve_exact(TAIL).map_err(|error| {
            HawDBError::or_stop(&error, || {
                HawDBError::Execution(format!("cannot allocate external graph tail: {error}"))
            })
        })?;
        Ok(Self::External(Box::new(External {
            tail,
            tail_start: 0,
            runs: std::array::from_fn(|_| None),
            spill,
        })))
    }

    pub(super) fn len(&self) -> usize {
        match self {
            Self::Memory(values) => values.len(),
            Self::External(values) => values.tail_start + values.tail.len(),
        }
    }

    pub(super) fn memory_bytes(&self) -> usize {
        match self {
            Self::Memory(values) => vector_bytes(values),
            Self::External(_) => External::<T>::memory_bytes(),
        }
    }

    pub(super) fn get(&self, index: usize) -> Result<T> {
        match self {
            Self::Memory(values) => values.get(index).copied().ok_or_else(invalid_index),
            Self::External(values) if index >= values.tail_start => values
                .tail
                .get(index - values.tail_start)
                .copied()
                .ok_or_else(invalid_index),
            Self::External(values) => {
                let chunk = values
                    .runs
                    .iter()
                    .flatten()
                    .find(|chunk| index >= chunk.start && index - chunk.start < chunk.len)
                    .ok_or_else(invalid_index)?;
                let mut reader = chunk.run.random_reader()?;
                reader.seek(SeekFrom::Start(
                    ((index - chunk.start) as u64) * T::WIDTH as u64,
                ))?;
                let mut bytes = [0u8; 32];
                reader.read_exact(&mut bytes[..T::WIDTH])?;
                Ok(T::decode(&bytes[..T::WIDTH]))
            }
        }
    }

    pub(super) fn get_mut(&mut self, index: usize) -> Result<&mut T> {
        match self {
            Self::Memory(values) => values.get_mut(index).ok_or_else(invalid_index),
            Self::External(values) => index
                .checked_sub(values.tail_start)
                .and_then(|index| values.tail.get_mut(index))
                .ok_or_else(invalid_index),
        }
    }

    pub(super) fn push(
        &mut self,
        value: T,
        tracker: &mut OperatorMemoryTracker,
        checkpoint: &mut dyn FnMut() -> Result<()>,
    ) -> Result<()> {
        match self {
            Self::Memory(values) => {
                grow_vec(values, tracker)?;
                values.push(value);
            }
            Self::External(values) => {
                if values.tail.len() == TAIL {
                    values.flush(checkpoint)?;
                }
                values.tail.push(value);
            }
        }
        Ok(())
    }
}

fn invalid_index() -> HawDBError {
    HawDBError::Execution("invalid external graph state index or immutable mutation".into())
}

impl<T: Record> External<T> {
    fn memory_bytes() -> usize {
        size_of::<Self>() + TAIL * size_of::<T>()
    }

    fn flush(&mut self, checkpoint: &mut dyn FnMut() -> Result<()>) -> Result<()> {
        let level = self.runs.iter().position(Option::is_none).ok_or_else(|| {
            HawDBError::Execution("external graph array exceeds its level limit".into())
        })?;
        // The occupied prefix stores contiguous ranges, oldest at the highest
        // level. Append them directly to the final run, one reader at a time.
        let inputs = &self.runs[..level];
        let start = inputs
            .last()
            .and_then(Option::as_ref)
            .map_or(self.tail_start, |chunk| chunk.start);
        let mut next = start;
        let (run, mut writer) = self.spill.create_run("graph-state")?;
        const CHUNK_BYTES: usize = 4096;
        let records_per_chunk = (CHUNK_BYTES / T::WIDTH).max(1);
        let mut buf = [0u8; CHUNK_BYTES];
        for chunk in inputs.iter().rev().flatten() {
            if chunk.start != next {
                return Err(invalid_index());
            }
            let mut reader = chunk.run.random_reader()?;
            let mut remaining = chunk.len;
            while remaining > 0 {
                let take = remaining.min(records_per_chunk);
                for _ in 0..take {
                    checkpoint()?;
                }
                let byte_len = take * T::WIDTH;
                reader.read_exact(&mut buf[..byte_len])?;
                writer.write_fixed(&buf[..byte_len], &self.spill)?;
                remaining -= take;
            }
            next += chunk.len;
        }
        if next != self.tail_start {
            return Err(invalid_index());
        }
        let mut tail_iter = self.tail.iter();
        loop {
            let mut written = 0usize;
            while written < records_per_chunk {
                let Some(value) = tail_iter.next() else {
                    break;
                };
                checkpoint()?;
                value.encode(&mut buf[written * T::WIDTH..(written + 1) * T::WIDTH]);
                written += 1;
            }
            if written == 0 {
                break;
            }
            writer.write_fixed(&buf[..written * T::WIDTH], &self.spill)?;
        }
        writer.finish()?;
        checkpoint()?;

        // No fallible work after publication. A failed copy or cancellation
        // leaves the whole prefix and mutable tail available to the caller.
        let end = self.tail_start + self.tail.len();
        self.runs[level] = Some(Chunk {
            run,
            start,
            len: end - start,
        });
        self.runs[..level].fill_with(|| None);
        self.tail_start = end;
        self.tail.clear();
        Ok(())
    }
}

impl Record for Entry {
    const WIDTH: usize = 20;

    fn encode(self, bytes: &mut [u8]) {
        bytes[..8].copy_from_slice(&self.node.0.to_le_bytes());
        bytes[8..12].copy_from_slice(&self.depth.to_le_bytes());
        bytes[12..16].copy_from_slice(&self.first_link.to_le_bytes());
        bytes[16..20].copy_from_slice(&self.last_link.to_le_bytes());
    }

    fn decode(bytes: &[u8]) -> Self {
        Self {
            node: NodeId(u64::from_le_bytes(bytes[..8].try_into().unwrap())),
            depth: u32::from_le_bytes(bytes[8..12].try_into().unwrap()),
            first_link: u32::from_le_bytes(bytes[12..16].try_into().unwrap()),
            last_link: u32::from_le_bytes(bytes[16..20].try_into().unwrap()),
        }
    }
}

impl Record for Link {
    const WIDTH: usize = 16;

    fn encode(self, bytes: &mut [u8]) {
        bytes[..4].copy_from_slice(&self.parent.to_le_bytes());
        bytes[4..12].copy_from_slice(&self.relationship.0.to_le_bytes());
        bytes[12..16].copy_from_slice(&self.next.to_le_bytes());
    }

    fn decode(bytes: &[u8]) -> Self {
        Self {
            parent: u32::from_le_bytes(bytes[..4].try_into().unwrap()),
            relationship: RelId(u64::from_le_bytes(bytes[4..12].try_into().unwrap())),
            next: u32::from_le_bytes(bytes[12..16].try_into().unwrap()),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::num::NonZeroUsize;

    #[test]
    fn external_parent_io_refusal_preserves_published_length_and_cleans_up() {
        use crate::spill::pool::fault_io::{Fault, FaultIo};
        for fault in [
            Fault::Write,
            Fault::Flush,
            Fault::OpenRead,
            Fault::Read,
            Fault::Seek,
        ] {
            let fixture = external_index::tests::Fixture::new(1 << 24);
            let io = FaultIo::default();
            let ledger = crate::QueryMemoryLedger::new(NonZeroUsize::new(1 << 20).unwrap())
                .with_file_descriptors(Some(io.context()));
            let spill = Arc::new(SpillBudgetTracker::with_ledger(
                "parent-io-test",
                &fixture.memory,
                &ledger,
            ));
            let mut tracker = OperatorMemoryTracker::new(NonZeroUsize::new(1 << 20).unwrap());
            let mut array = StateArray::<Link>::external(spill, &mut tracker).unwrap();
            let record = |index: usize| Link {
                parent: index as u32,
                relationship: RelId(index as u64),
                next: NONE,
            };
            for index in 0..TAIL {
                array
                    .push(record(index), &mut tracker, &mut || Ok(()))
                    .unwrap();
            }
            let error = if matches!(fault, Fault::Write | Fault::Flush) {
                io.arm(fault);
                let error = array
                    .push(record(TAIL), &mut tracker, &mut || Ok(()))
                    .unwrap_err();
                assert_eq!(array.len(), TAIL);
                assert!(array.get(TAIL).is_err());
                error
            } else {
                array
                    .push(record(TAIL), &mut tracker, &mut || Ok(()))
                    .unwrap();
                io.arm(fault);
                let error = array.get(0).err().unwrap();
                assert_eq!(array.len(), TAIL + 1);
                error
            };
            assert!(
                error
                    .to_string()
                    .contains("injected graph spill IO failure"),
                "{error}"
            );
            for index in 0..array.len() {
                let value = array.get(index).unwrap();
                assert_eq!(value.parent, index as u32);
                assert_eq!(value.relationship, RelId(index as u64));
                assert_eq!(value.next, NONE);
            }
            io.assert_fired_and_closed();
            let bytes = array.memory_bytes();
            drop(array);
            tracker.release(bytes);
            fixture.assert_empty();
        }
    }

    #[test]
    fn cancelled_multi_level_flush_keeps_all_chunks_and_retries() {
        use hawdb_core::RuntimeCancellationReason::Cancelled;

        let fixture = external_index::tests::Fixture::new(1 << 24);
        let mut tracker = OperatorMemoryTracker::new(NonZeroUsize::new(64 * 1024).unwrap());
        let mut array = StateArray::<Link>::external(fixture.spill.clone(), &mut tracker).unwrap();
        let record = |i: usize| Link {
            parent: i as u32,
            relationship: RelId(i as u64 * 17),
            next: i as u32 + 1,
        };
        // Two immutable chunks of size 2T and T precede a full mutable tail.
        let count = 4 * TAIL;
        for i in 0..count {
            array.push(record(i), &mut tracker, &mut || Ok(())).unwrap();
        }
        let before = fixture.memory.spill_pool_snapshot().unwrap();
        assert_eq!(before.active_runs, 2);
        let mut copied = 0;
        let error = array
            .push(record(count), &mut tracker, &mut || {
                // Cancel at the publication checkpoint after copying all records.
                if copied == count {
                    return Err(HawDBError::RuntimeTaskStopped(Cancelled));
                }
                copied += 1;
                Ok(())
            })
            .unwrap_err();
        assert!(matches!(error, HawDBError::RuntimeTaskStopped(Cancelled)));
        assert_eq!(array.len(), count);
        let after = fixture.memory.spill_pool_snapshot().unwrap();
        assert_eq!(after.active_runs, before.active_runs);
        assert_eq!(after.active_bytes, before.active_bytes);
        assert_eq!(after.pending_write_bytes, 0);
        for i in 0..count {
            let link = array.get(i).unwrap();
            assert_eq!(link.parent, record(i).parent);
            assert_eq!(link.relationship, record(i).relationship);
            assert_eq!(link.next, record(i).next);
        }
        let runs = fixture.spill.run_count();
        array
            .push(record(count), &mut tracker, &mut || Ok(()))
            .unwrap();
        assert_eq!(fixture.spill.run_count(), runs + 1);
        assert_eq!(array.len(), count + 1);
        assert_eq!(fixture.memory.spill_pool_snapshot().unwrap().active_runs, 1);
        for i in 0..=count {
            assert_eq!(array.get(i).unwrap().relationship, record(i).relationship);
        }
        let bytes = array.memory_bytes();
        drop(array);
        tracker.release(bytes);
        fixture.assert_empty();
    }

    #[test]
    fn external_parent_array_preserves_indexes_and_resident_mutations() {
        let fixture = external_index::tests::Fixture::new(1 << 24);
        let mut tracker = OperatorMemoryTracker::new(NonZeroUsize::new(64 * 1024).unwrap());
        let mut array = StateArray::<Link>::external(fixture.spill.clone(), &mut tracker).unwrap();
        for index in 0..2049 {
            array
                .push(
                    Link {
                        parent: index,
                        relationship: RelId(index as u64 * 17),
                        next: NONE,
                    },
                    &mut tracker,
                    &mut || Ok(()),
                )
                .unwrap();
            array.get_mut(index as usize).unwrap().next = index + 1;
        }
        assert_eq!(array.len(), 2049);
        assert_eq!(fixture.spill.run_count(), 8);
        // The eighth carry copies all eight tails, with no intermediate files.
        assert_eq!(fixture.spill.used_bytes(), (20 * TAIL * Link::WIDTH) as u64);
        assert!(array.get_mut(0).is_err());
        assert!(array.get(2049).is_err());
        for index in (0..2049).rev() {
            let value = array.get(index as usize).unwrap();
            assert_eq!(value.parent, index);
            assert_eq!(value.relationship, RelId(index as u64 * 17));
            assert_eq!(value.next, index + 1);
        }
        fixture.truncate_runs();
        assert!(array.get(0).is_err());
        let bytes = array.memory_bytes();
        assert!(bytes < 16 * 1024);
        drop(array);
        tracker.release(bytes);
        fixture.assert_empty();
    }
}
