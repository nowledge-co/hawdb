// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

//! Exact insert-only visited index. Sorted immutable runs form a binary merge
//! tree; lookup never approximates membership. Traversal order stays in Side.

use super::*;
use crate::kernel::SpillBudgetTracker;
use crate::spill::{SpillRun, SpillWriter};
use hawdb_storage_contracts::spill_io::SpillRandomRead;
use std::io::SeekFrom;
use std::sync::Arc;

const BUFFER_ENTRIES: usize = 256;
const LEVELS: usize = 32;
const RECORD_BYTES: u64 = 12;

pub(super) struct Index {
    buffer: Vec<(NodeId, u32)>,
    runs: [Option<SortedRun>; LEVELS],
    spill: Arc<SpillBudgetTracker>,
}

struct SortedRun {
    run: SpillRun,
    count: u64,
    first: NodeId,
    last: NodeId,
}

impl Index {
    pub(super) fn new(
        spill: Arc<SpillBudgetTracker>,
        tracker: &mut OperatorMemoryTracker,
    ) -> Result<Self> {
        charge(tracker, Self::memory_bytes())?;
        let mut buffer = Vec::new();
        buffer.try_reserve_exact(BUFFER_ENTRIES).map_err(|error| {
            HawDBError::or_stop(&error, || {
                HawDBError::Execution(format!("cannot allocate external visited buffer: {error}"))
            })
        })?;
        Ok(Self {
            buffer,
            runs: std::array::from_fn(|_| None),
            spill,
        })
    }

    pub(super) fn memory_bytes() -> usize {
        size_of::<Self>() + BUFFER_ENTRIES * size_of::<(NodeId, u32)>()
    }

    pub(super) fn get(
        &self,
        node: NodeId,
        checkpoint: &mut dyn FnMut() -> Result<()>,
    ) -> Result<Option<u32>> {
        checkpoint()?;
        if let Some(&(_, value)) = self.buffer.iter().find(|&&(key, _)| key == node) {
            return Ok(Some(value));
        }
        for run in self.runs.iter().flatten() {
            if let Some(value) = run.get(node, checkpoint)? {
                return Ok(Some(value));
            }
        }
        Ok(None)
    }

    pub(super) fn insert(
        &mut self,
        node: NodeId,
        value: u32,
        checkpoint: &mut dyn FnMut() -> Result<()>,
    ) -> Result<()> {
        // The caller has already performed exact membership lookup. A full
        // buffer is flushed before inserting, retaining its bounded capacity.
        if self.buffer.len() == BUFFER_ENTRIES {
            self.flush(checkpoint)?;
        }
        self.buffer.push((node, value));
        Ok(())
    }

    fn flush(&mut self, checkpoint: &mut dyn FnMut() -> Result<()>) -> Result<()> {
        checkpoint()?;
        let level = self.runs.iter().position(Option::is_none).ok_or_else(|| {
            HawDBError::Execution("external visited index exceeds its level limit".into())
        })?;
        self.buffer.sort_unstable_by_key(|&(node, _)| node);
        let (run, mut writer) = self.spill.create_run("graph-visited")?;
        for &(node, value) in &self.buffer {
            checkpoint()?;
            write(&mut writer, &self.spill, node, value)?;
        }
        writer.finish()?;
        checkpoint()?;
        let mut candidate = SortedRun {
            run,
            count: self.buffer.len() as u64,
            first: self.buffer[0].0,
            last: self.buffer[self.buffer.len() - 1].0,
        };
        // A later merge can fail after an earlier one finishes. Keep all
        // published runs until the entire replacement has been flushed.
        for previous in self.runs[..level].iter().flatten() {
            candidate = merge(previous, &candidate, &self.spill, checkpoint)?;
        }
        self.runs[level] = Some(candidate);
        self.runs[..level].fill_with(|| None);
        self.buffer.clear();
        Ok(())
    }
}

impl SortedRun {
    fn get(&self, node: NodeId, checkpoint: &mut dyn FnMut() -> Result<()>) -> Result<Option<u32>> {
        if node < self.first || node > self.last {
            return Ok(None);
        }
        let mut reader = self.run.random_reader()?;
        let mut low = 0;
        let mut high = self.count;
        while low < high {
            checkpoint()?;
            let mid = low + (high - low) / 2;
            reader.seek(SeekFrom::Start(mid * RECORD_BYTES))?;
            let (key, value) = read(&mut *reader)?;
            match key.cmp(&node) {
                std::cmp::Ordering::Less => low = mid + 1,
                std::cmp::Ordering::Greater => high = mid,
                std::cmp::Ordering::Equal => return Ok(Some(value)),
            }
        }
        Ok(None)
    }
}

fn write(
    writer: &mut SpillWriter,
    spill: &SpillBudgetTracker,
    node: NodeId,
    value: u32,
) -> Result<()> {
    let mut bytes = [0u8; RECORD_BYTES as usize];
    bytes[..8].copy_from_slice(&node.0.to_le_bytes());
    bytes[8..].copy_from_slice(&value.to_le_bytes());
    writer.write_fixed(&bytes, spill)
}

fn read(reader: &mut dyn SpillRandomRead) -> Result<(NodeId, u32)> {
    let mut bytes = [0u8; RECORD_BYTES as usize];
    reader.read_exact(&mut bytes)?;
    Ok((
        NodeId(u64::from_le_bytes(bytes[..8].try_into().unwrap())),
        u32::from_le_bytes(bytes[8..].try_into().unwrap()),
    ))
}

fn merge(
    left: &SortedRun,
    right: &SortedRun,
    spill: &SpillBudgetTracker,
    checkpoint: &mut dyn FnMut() -> Result<()>,
) -> Result<SortedRun> {
    let mut left_reader = left.run.random_reader()?;
    let mut right_reader = right.run.random_reader()?;
    let (run, mut writer) = spill.create_run("graph-visited-merge")?;
    let mut left_count = left.count;
    let mut right_count = right.count;
    let mut a = Some(read(&mut *left_reader)?);
    let mut b = Some(read(&mut *right_reader)?);
    while a.is_some() || b.is_some() {
        checkpoint()?;
        let take_left = match (a, b) {
            (Some(a), Some(b)) => {
                if a.0 == b.0 {
                    return Err(HawDBError::Execution(
                        "duplicate external visited key".into(),
                    ));
                }
                a.0 < b.0
            }
            (Some(_), None) => true,
            _ => false,
        };
        let (entry, count, reader) = if take_left {
            (&mut a, &mut left_count, &mut left_reader)
        } else {
            (&mut b, &mut right_count, &mut right_reader)
        };
        let (node, value) = entry.take().unwrap();
        write(&mut writer, spill, node, value)?;
        *count -= 1;
        if *count != 0 {
            *entry = Some(read(&mut **reader)?);
        }
    }
    writer.finish()?;
    checkpoint()?;
    Ok(SortedRun {
        run,
        count: left.count + right.count,
        first: left.first.min(right.first),
        last: left.last.max(right.last),
    })
}

#[cfg(test)]
pub(super) mod tests {
    use super::*;
    use crate::ExecutionMemoryConfig;
    use std::num::{NonZeroU64, NonZeroUsize};
    use std::path::PathBuf;
    use std::sync::atomic::{AtomicU64, Ordering};

    pub(crate) struct Fixture {
        pub memory: ExecutionMemoryConfig,
        pub spill: Arc<SpillBudgetTracker>,
        path: PathBuf,
    }

    impl Fixture {
        pub fn new(max_bytes: u64) -> Self {
            static NEXT: AtomicU64 = AtomicU64::new(0);
            let path = loop {
                let path = std::env::temp_dir().join(format!(
                    "hawdb-external-visited-{}-{}",
                    std::process::id(),
                    NEXT.fetch_add(1, Ordering::Relaxed),
                ));
                match std::fs::create_dir(&path) {
                    Ok(()) => break path,
                    Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => continue,
                    Err(error) => panic!("create visited fixture directory: {error}"),
                }
            };
            let memory = ExecutionMemoryConfig {
                spill_directory: path.clone(),
                min_spill_free_bytes: NonZeroU64::MIN,
                max_spill_bytes: NonZeroU64::new(max_bytes).unwrap(),
                ..ExecutionMemoryConfig::default()
            };
            let spill = Arc::new(SpillBudgetTracker::new("visited-test", &memory));
            Self {
                memory,
                spill,
                path,
            }
        }

        pub fn assert_empty(&self) {
            let snapshot = self.memory.spill_pool_snapshot().unwrap();
            assert_eq!(snapshot.active_runs, 0);
            assert_eq!(snapshot.active_bytes, 0);
            assert_eq!(snapshot.pending_write_bytes, 0);
        }

        pub fn truncate_runs(&self) {
            for entry in std::fs::read_dir(&self.path).unwrap() {
                let path = entry.unwrap().path();
                if path
                    .extension()
                    .is_some_and(|extension| extension == "spill")
                {
                    std::fs::OpenOptions::new()
                        .write(true)
                        .open(path)
                        .unwrap()
                        .set_len(0)
                        .unwrap();
                }
            }
        }
    }

    impl Drop for Fixture {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.path);
        }
    }

    #[test]
    fn sequential_custom_backend_keeps_default_unsupported_capability() {
        let fixture = Fixture::new(1 << 20);
        let descriptors =
            crate::spill::pool::test_descriptors::TestSpillDescriptors::new(&fixture.path, 2)
                .unwrap();
        let context = descriptors.io_context();
        assert!(!context.supports_random_read());
        let error = context
            .open_random_read(&fixture.path.join("absent"))
            .err()
            .unwrap();
        assert_eq!(error.kind(), std::io::ErrorKind::Unsupported);
        assert_eq!(descriptors.metrics().open, 0);
    }

    #[test]
    fn exact_membership_survives_multiple_merge_levels() {
        let fixture = Fixture::new(1 << 24);
        let mut tracker = OperatorMemoryTracker::new(NonZeroUsize::new(1 << 20).unwrap());
        let mut index = Index::new(fixture.spill.clone(), &mut tracker).unwrap();
        let mut expected = std::collections::BTreeMap::new();
        for value in 0..2049 {
            let node = NodeId((value as u64 * 1193) % 4099);
            assert_eq!(index.get(node, &mut || Ok(())).unwrap(), None);
            index.insert(node, value, &mut || Ok(())).unwrap();
            expected.insert(node, value);
        }
        for key in 0..4100 {
            assert_eq!(
                index.get(NodeId(key), &mut || Ok(())).unwrap(),
                expected.get(&NodeId(key)).copied()
            );
        }
        assert!(fixture.spill.run_count() > 8);
        assert!(index.runs.iter().flatten().count() <= LEVELS);
        let mut probes = 0;
        let error = index
            .get(NodeId(0), &mut || {
                probes += 1;
                if probes == 3 {
                    Err(HawDBError::Execution("cancelled visited lookup".into()))
                } else {
                    Ok(())
                }
            })
            .unwrap_err();
        assert_eq!(probes, 3);
        assert!(error.to_string().contains("cancelled visited lookup"));
        drop(index);
        tracker.release(Index::memory_bytes());
        fixture.assert_empty();
    }

    #[test]
    fn io_failures_do_not_publish_partial_index_or_leak_descriptors() {
        use crate::spill::pool::fault_io::{Fault, FaultIo};
        for fault in [
            Fault::Write,
            Fault::Flush,
            Fault::OpenRead,
            Fault::Read,
            Fault::Seek,
        ] {
            let fixture = Fixture::new(1 << 24);
            let io = FaultIo::default();
            let ledger = crate::QueryMemoryLedger::new(NonZeroUsize::new(1 << 20).unwrap())
                .with_file_descriptors(Some(io.context()));
            let spill = Arc::new(SpillBudgetTracker::with_ledger(
                "visited-io-test",
                &fixture.memory,
                &ledger,
            ));
            let mut tracker = OperatorMemoryTracker::new(NonZeroUsize::new(1 << 20).unwrap());
            let mut index = Index::new(spill.clone(), &mut tracker).unwrap();
            for value in 0..BUFFER_ENTRIES {
                index
                    .insert(NodeId(value as u64), value as u32, &mut || Ok(()))
                    .unwrap();
            }
            let error = if matches!(fault, Fault::Write | Fault::Flush) {
                io.arm(fault);
                let error = index
                    .insert(NodeId(1000), 1000, &mut || Ok(()))
                    .unwrap_err();
                assert!(index.runs.iter().all(Option::is_none));
                assert_eq!(index.get(NodeId(1000), &mut || Ok(())).unwrap(), None);
                for value in 0..BUFFER_ENTRIES {
                    assert_eq!(
                        index.get(NodeId(value as u64), &mut || Ok(())).unwrap(),
                        Some(value as u32)
                    );
                }
                error
            } else {
                index.insert(NodeId(1000), 1000, &mut || Ok(())).unwrap();
                io.arm(fault);
                let error = index.get(NodeId(0), &mut || Ok(())).unwrap_err();
                // An IO refusal must not become an approximate "not visited".
                assert_eq!(index.get(NodeId(0), &mut || Ok(())).unwrap(), Some(0));
                error
            };
            assert!(
                error
                    .to_string()
                    .contains("injected graph spill IO failure"),
                "{error}"
            );
            io.assert_fired_and_closed();
            drop(index);
            tracker.release(Index::memory_bytes());
            fixture.assert_empty();
        }
    }

    #[test]
    fn failed_file_removal_retains_quota_and_reports_cleanup_failure() {
        use crate::spill::pool::fault_io::{Fault, FaultIo};
        let fixture = Fixture::new(1 << 24);
        let io = FaultIo::default();
        let ledger = crate::QueryMemoryLedger::new(NonZeroUsize::new(1 << 20).unwrap())
            .with_file_descriptors(Some(io.context()));
        let spill = Arc::new(SpillBudgetTracker::with_ledger(
            "visited-delete-test",
            &fixture.memory,
            &ledger,
        ));
        let mut tracker = OperatorMemoryTracker::new(NonZeroUsize::new(1 << 20).unwrap());
        let mut index = Index::new(spill, &mut tracker).unwrap();
        for value in 0..=BUFFER_ENTRIES {
            index
                .insert(NodeId(value as u64), value as u32, &mut || Ok(()))
                .unwrap();
        }
        let before = fixture.memory.spill_pool_snapshot().unwrap();
        assert_eq!(before.active_runs, 1);
        io.arm(Fault::Delete);
        drop(index);
        tracker.release(Index::memory_bytes());
        io.assert_fired_and_closed();
        let after = fixture.memory.spill_pool_snapshot().unwrap();
        assert_eq!(after.active_runs, before.active_runs);
        assert_eq!(after.active_bytes, before.active_bytes);
        assert_eq!(after.pending_write_bytes, 0);
        assert_eq!(after.run_delete_failures, before.run_delete_failures + 1);
        assert_eq!(std::fs::read_dir(&fixture.path).unwrap().count(), 1);
    }

    #[test]
    fn cancelled_second_merge_retains_every_published_key() {
        let fixture = Fixture::new(1 << 24);
        let mut tracker = OperatorMemoryTracker::new(NonZeroUsize::new(1 << 20).unwrap());
        let mut index = Index::new(fixture.spill.clone(), &mut tracker).unwrap();
        let count = 4 * BUFFER_ENTRIES;
        let key = |i: usize| NodeId((i * 137 % count) as u64);
        for i in 0..count {
            index.insert(key(i), i as u32, &mut || Ok(())).unwrap();
        }
        let before = fixture.memory.spill_pool_snapshot().unwrap();
        assert_eq!(before.active_runs, 2);
        let runs = fixture.spill.run_count();
        let next = NodeId(count as u64);
        let error = index
            .insert(next, count as u32, &mut || {
                // The initial buffer and first merge have both finished.
                if fixture.spill.run_count() == runs + 3 {
                    return Err(HawDBError::RuntimeTaskStopped(
                        hawdb_core::RuntimeCancellationReason::Cancelled,
                    ));
                }
                Ok(())
            })
            .unwrap_err();
        assert!(matches!(
            error,
            HawDBError::RuntimeTaskStopped(hawdb_core::RuntimeCancellationReason::Cancelled)
        ));
        let after = fixture.memory.spill_pool_snapshot().unwrap();
        assert_eq!(after.active_runs, before.active_runs);
        assert_eq!(after.active_bytes, before.active_bytes);
        assert_eq!(after.pending_write_bytes, 0);
        assert_eq!(index.get(next, &mut || Ok(())).unwrap(), None);
        for i in 0..count {
            assert_eq!(index.get(key(i), &mut || Ok(())).unwrap(), Some(i as u32));
        }
        index.insert(next, count as u32, &mut || Ok(())).unwrap();
        assert_eq!(index.get(next, &mut || Ok(())).unwrap(), Some(count as u32));
        for i in 0..count {
            assert_eq!(index.get(key(i), &mut || Ok(())).unwrap(), Some(i as u32));
        }
        drop(index);
        tracker.release(Index::memory_bytes());
        fixture.assert_empty();
    }

    #[test]
    fn merge_cancellation_and_quota_refusal_preserve_inputs_and_release_outputs() {
        for cancel_at in [Some(300), Some(600), None] {
            let fixture = Fixture::new(if cancel_at.is_some() { 1 << 24 } else { 8000 });
            let mut tracker = OperatorMemoryTracker::new(NonZeroUsize::new(1 << 20).unwrap());
            let mut index = Index::new(fixture.spill.clone(), &mut tracker).unwrap();
            for value in 0..2 * BUFFER_ENTRIES {
                index
                    .insert(NodeId(value as u64), value as u32, &mut || Ok(()))
                    .unwrap();
            }
            let before = fixture.memory.spill_pool_snapshot().unwrap();
            assert_eq!(before.active_runs, 1);
            let mut calls = 0;
            let error = index
                .insert(NodeId(1000), 1000, &mut || {
                    calls += 1;
                    if cancel_at == Some(calls) {
                        Err(HawDBError::RuntimeTaskStopped(
                            hawdb_core::RuntimeCancellationReason::Cancelled,
                        ))
                    } else {
                        Ok(())
                    }
                })
                .unwrap_err();
            if let Some(cancel_at) = cancel_at {
                assert_eq!(calls, cancel_at);
                assert!(matches!(
                    error,
                    HawDBError::RuntimeTaskStopped(
                        hawdb_core::RuntimeCancellationReason::Cancelled
                    )
                ));
            } else {
                assert!(matches!(error, HawDBError::ResourceBudgetExceeded(_)));
            }
            assert!(
                fixture.spill.run_count() >= 3,
                "failure must occur inside merge"
            );
            let after = fixture.memory.spill_pool_snapshot().unwrap();
            assert_eq!(after.active_runs, before.active_runs);
            assert_eq!(after.active_bytes, before.active_bytes);
            assert_eq!(after.pending_write_bytes, 0);
            for value in 0..2 * BUFFER_ENTRIES {
                assert_eq!(
                    index.get(NodeId(value as u64), &mut || Ok(())).unwrap(),
                    Some(value as u32)
                );
            }
            drop(index);
            tracker.release(Index::memory_bytes());
            fixture.assert_empty();
        }
    }

    #[cfg(not(all(target_arch = "wasm32", target_os = "unknown")))]
    #[test]
    fn cancelled_stalled_flush_keeps_ownership_until_io_returns() {
        use crate::spill::pool::fault_io::FaultIo;
        use hawdb_core::{RuntimeCancellationReason, RuntimeTaskContext};
        use std::time::Duration;

        let fixture = Fixture::new(1 << 20);
        let io = FaultIo::default();
        let ledger = crate::QueryMemoryLedger::new(NonZeroUsize::new(1 << 20).unwrap())
            .with_file_descriptors(Some(io.context()));
        let spill = Arc::new(SpillBudgetTracker::with_ledger(
            "visited-stalled-flush",
            &fixture.memory,
            &ledger,
        ));
        let mut tracker = OperatorMemoryTracker::new(NonZeroUsize::new(1 << 20).unwrap());
        let mut index = Index::new(spill, &mut tracker).unwrap();
        for value in 0..BUFFER_ENTRIES {
            index
                .insert(NodeId(value as u64), value as u32, &mut || Ok(()))
                .unwrap();
        }
        let (entered, release) = io.pause_next_flush();
        let task = RuntimeTaskContext::default();
        let worker_task = task.clone();
        let (index, error) = std::thread::scope(|scope| {
            let flush_release = release;
            let worker = scope.spawn(move || {
                let result = index.insert(NodeId(1000), 1000, &mut || {
                    worker_task
                        .checkpoint()
                        .map_err(HawDBError::RuntimeTaskStopped)
                });
                (index, result.unwrap_err())
            });
            entered.recv_timeout(Duration::from_secs(30)).unwrap();
            task.cancellation().cancel();
            let stalled = fixture.memory.spill_pool_snapshot().unwrap();
            assert_eq!(stalled.active_runs, 1);
            assert!(stalled.active_bytes > 0);
            assert_eq!(io.open_count(), 1);
            flush_release.send(()).unwrap();
            worker.join().unwrap()
        });
        assert!(matches!(
            error,
            HawDBError::RuntimeTaskStopped(RuntimeCancellationReason::Cancelled)
        ));
        assert!(index.runs.iter().all(Option::is_none));
        assert_eq!(index.get(NodeId(1000), &mut || Ok(())).unwrap(), None);
        for value in 0..BUFFER_ENTRIES {
            assert_eq!(
                index.get(NodeId(value as u64), &mut || Ok(())).unwrap(),
                Some(value as u32)
            );
        }
        assert_eq!(io.open_count(), 0);
        fixture.assert_empty();
        drop(index);
        tracker.release(Index::memory_bytes());
    }

    #[test]
    fn cancellation_and_disk_refusal_return_every_run() {
        for max_bytes in [100, 1 << 24] {
            let fixture = Fixture::new(max_bytes);
            let mut tracker = OperatorMemoryTracker::new(NonZeroUsize::new(1 << 20).unwrap());
            let mut index = Index::new(fixture.spill.clone(), &mut tracker).unwrap();
            for value in 0..BUFFER_ENTRIES {
                index
                    .insert(NodeId(value as u64), value as u32, &mut || Ok(()))
                    .unwrap();
            }
            let mut calls = 0;
            let error = index
                .insert(NodeId(1000), 1000, &mut || {
                    calls += 1;
                    if calls == 32 {
                        Err(HawDBError::Execution("cancelled external index".into()))
                    } else {
                        Ok(())
                    }
                })
                .unwrap_err();
            if max_bytes == 100 {
                assert!(matches!(error, HawDBError::ResourceBudgetExceeded(_)));
            } else {
                assert!(error.to_string().contains("cancelled external index"));
            }
            drop(index);
            tracker.release(Index::memory_bytes());
            fixture.assert_empty();
        }
    }
}
