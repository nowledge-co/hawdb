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

//! Typed, memory-bounded external ordering shared by executor front ends.

use crate::blocking::spill_backed_report;
use crate::kernel::{ensure_operator_item_fits, OperatorMemoryTracker, SpillBudgetTracker};
use crate::pipeline::runtime_checkpoint;
use crate::spill::{SpillReader, SpillRun, SpillWriter};
use crate::{
    BlockingOperatorMemoryReport, ExecutionMemoryConfig, QueryMemoryAccount, QueryMemoryClass,
    QueryMemoryLedger,
};
use hawdb_core::{HawDBError, Result, RuntimeTaskContext};
use std::cmp::Ordering;
use std::collections::BinaryHeap;
use std::num::NonZeroUsize;

const EXTERNAL_ORDER_RECORD_VERSION: u8 = 1;
const EXTERNAL_ORDER_HEADER_BYTES: usize = 1 + std::mem::size_of::<u64>();

/// A compact typed record that can participate in a stable external order.
///
/// Implementations own only comparison and a symmetric payload codec. The
/// executor owns ordinals, memory admission, spill lifecycle, merge fan-in,
/// cancellation, and cleanup.
pub trait ExternalOrderRecord: Sized {
    fn compare(&self, other: &Self) -> Ordering;

    fn memory_bytes(&self) -> usize;

    fn encoded_len(&self) -> Result<usize>;

    fn encode(&self, output: &mut Vec<u8>) -> Result<()>;

    fn decode(input: &[u8]) -> Result<Self>;
}

struct StableOrderRecord<R> {
    ordinal: u64,
    record: R,
}

impl<R: ExternalOrderRecord> StableOrderRecord<R> {
    fn memory_bytes(&self) -> usize {
        std::mem::size_of::<u64>().saturating_add(self.record.memory_bytes())
    }

    fn cmp_key(&self, other: &Self) -> Ordering {
        self.record
            .compare(&other.record)
            .then_with(|| self.ordinal.cmp(&other.ordinal))
    }
}

impl<R: ExternalOrderRecord> PartialEq for StableOrderRecord<R> {
    fn eq(&self, other: &Self) -> bool {
        self.cmp_key(other) == Ordering::Equal
    }
}

impl<R: ExternalOrderRecord> Eq for StableOrderRecord<R> {}

impl<R: ExternalOrderRecord> Ord for StableOrderRecord<R> {
    fn cmp(&self, other: &Self) -> Ordering {
        self.cmp_key(other)
    }
}

impl<R: ExternalOrderRecord> PartialOrd for StableOrderRecord<R> {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

struct MergeEntry<R> {
    row: StableOrderRecord<R>,
    run_index: usize,
}

impl<R: ExternalOrderRecord> PartialEq for MergeEntry<R> {
    fn eq(&self, other: &Self) -> bool {
        self.row == other.row && self.run_index == other.run_index
    }
}

impl<R: ExternalOrderRecord> Eq for MergeEntry<R> {}

impl<R: ExternalOrderRecord> Ord for MergeEntry<R> {
    fn cmp(&self, other: &Self) -> Ordering {
        other
            .row
            .cmp_key(&self.row)
            .then_with(|| other.run_index.cmp(&self.run_index))
    }
}

impl<R: ExternalOrderRecord> PartialOrd for MergeEntry<R> {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

/// Stable TopN/full-sort execution over compact typed records.
///
/// `limit = usize::MAX` gives a full external order. Finite limits retain only
/// `offset + limit` candidates across runs.
pub struct ExternalTopN<'runtime, R: ExternalOrderRecord> {
    operator: &'static str,
    file_operator: &'static str,
    offset: usize,
    retained: usize,
    memory: &'runtime ExecutionMemoryConfig,
    task_context: Option<&'runtime RuntimeTaskContext>,
    blocking_account: QueryMemoryAccount,
    tracker: OperatorMemoryTracker,
    spill_budget: SpillBudgetTracker,
    runs: Vec<SpillRun>,
    heap: BinaryHeap<StableOrderRecord<R>>,
    input_rows: u64,
    spilled_rows: usize,
    merge_peak_bytes: usize,
}

impl<'runtime, R: ExternalOrderRecord> ExternalTopN<'runtime, R> {
    pub fn new(
        operator: &'static str,
        file_operator: &'static str,
        offset: usize,
        limit: usize,
        memory: &'runtime ExecutionMemoryConfig,
        memory_ledger: &QueryMemoryLedger,
        task_context: Option<&'runtime RuntimeTaskContext>,
    ) -> Self {
        let blocking_account = memory_ledger.account(
            QueryMemoryClass::BlockingState,
            operator,
            memory.blocking_operator_bytes,
        );
        Self {
            operator,
            file_operator,
            offset,
            retained: offset.saturating_add(limit),
            memory,
            task_context,
            tracker: OperatorMemoryTracker::with_account(
                memory.blocking_operator_bytes,
                blocking_account.clone(),
            ),
            blocking_account,
            spill_budget: SpillBudgetTracker::with_ledger(operator, memory, memory_ledger),
            runs: Vec::new(),
            heap: BinaryHeap::new(),
            input_rows: 0,
            spilled_rows: 0,
            merge_peak_bytes: 0,
        }
    }

    pub fn push(&mut self, record: R) -> Result<()> {
        if self.retained == 0 {
            return Ok(());
        }
        runtime_checkpoint(self.task_context)?;
        let candidate = StableOrderRecord {
            ordinal: self.input_rows,
            record,
        };
        self.input_rows = self.input_rows.saturating_add(1);
        let bytes = candidate.memory_bytes();
        ensure_operator_item_fits(self.operator, bytes, &self.tracker)?;
        if self.heap.len() < self.retained {
            if self.tracker.would_exceed(bytes) {
                self.spill_heap()?;
            }
            self.tracker.try_charge(bytes)?;
            self.heap.push(candidate);
        } else if self.heap.peek().is_some_and(|worst| candidate < *worst) {
            let worst_bytes = self
                .heap
                .peek()
                .map(StableOrderRecord::memory_bytes)
                .unwrap_or(0);
            if self
                .tracker
                .used_bytes
                .saturating_sub(worst_bytes)
                .saturating_add(bytes)
                > self.tracker.budget_bytes
            {
                self.spill_heap()?;
            } else {
                self.heap.pop();
                self.tracker.release(worst_bytes);
            }
            self.tracker.try_charge(bytes)?;
            self.heap.push(candidate);
        }
        Ok(())
    }

    /// Inserts a candidate into the TopN heap, constructing `R` only when the
    /// candidate enters or displaces the heap top.
    ///
    /// Callers must pass the exact [`ExternalOrderRecord::memory_bytes`] the
    /// constructed record will report and must run any per-row validation that
    /// applies to discarded rows before calling this method.
    pub fn push_lazy(
        &mut self,
        estimated_bytes: usize,
        is_better_than_worst: impl FnOnce(&R) -> bool,
        build: impl FnOnce() -> Result<R>,
    ) -> Result<()> {
        if self.retained == 0 {
            return Ok(());
        }
        runtime_checkpoint(self.task_context)?;
        let ordinal = self.input_rows;
        self.input_rows = self.input_rows.saturating_add(1);
        let bytes = std::mem::size_of::<u64>().saturating_add(estimated_bytes);
        ensure_operator_item_fits(self.operator, bytes, &self.tracker)?;
        if self.heap.len() < self.retained {
            let record = build()?;
            debug_assert_eq!(record.memory_bytes(), estimated_bytes);
            let candidate = StableOrderRecord { ordinal, record };
            let actual_bytes = candidate.memory_bytes();
            if actual_bytes > bytes {
                ensure_operator_item_fits(self.operator, actual_bytes, &self.tracker)?;
            }
            if self.tracker.would_exceed(actual_bytes) {
                self.spill_heap()?;
            }
            self.tracker.try_charge(actual_bytes)?;
            self.heap.push(candidate);
        } else if self
            .heap
            .peek()
            .is_some_and(|worst| is_better_than_worst(&worst.record))
        {
            let record = build()?;
            debug_assert_eq!(record.memory_bytes(), estimated_bytes);
            let candidate = StableOrderRecord { ordinal, record };
            let actual_bytes = candidate.memory_bytes();
            if actual_bytes > bytes {
                ensure_operator_item_fits(self.operator, actual_bytes, &self.tracker)?;
            }
            let worst_bytes = self
                .heap
                .peek()
                .map(StableOrderRecord::memory_bytes)
                .unwrap_or(0);
            if self
                .tracker
                .used_bytes
                .saturating_sub(worst_bytes)
                .saturating_add(actual_bytes)
                > self.tracker.budget_bytes
            {
                self.spill_heap()?;
            } else {
                self.heap.pop();
                self.tracker.release(worst_bytes);
            }
            self.tracker.try_charge(actual_bytes)?;
            self.heap.push(candidate);
        }
        Ok(())
    }

    pub fn finish(
        mut self,
        mut visit: impl FnMut(R) -> Result<bool>,
    ) -> Result<BlockingOperatorMemoryReport> {
        runtime_checkpoint(self.task_context)?;
        if self.runs.is_empty() {
            let mut selected = std::mem::take(&mut self.heap).into_vec();
            selected.sort_unstable();
            for (rank, row) in selected.into_iter().enumerate() {
                runtime_checkpoint(self.task_context)?;
                let bytes = row.memory_bytes();
                let should_visit = rank >= self.offset && rank < self.retained;
                let keep_going = !should_visit || visit(row.record)?;
                self.tracker.release(bytes);
                if !keep_going || rank.saturating_add(1) >= self.retained {
                    break;
                }
            }
            self.tracker.reset();
        } else {
            if !self.heap.is_empty() {
                self.spill_heap()?;
            }
            self.compact_runs()?;
            self.merge_peak_bytes = self.merge_peak_bytes.max(self.merge_runs(&mut visit)?);
        }
        Ok(spill_backed_report(
            self.operator,
            &self.tracker,
            self.tracker.peak_bytes.max(self.merge_peak_bytes),
            self.input_rows as usize,
            &self.spill_budget,
            self.spilled_rows,
        ))
    }

    fn spill_heap(&mut self) -> Result<()> {
        runtime_checkpoint(self.task_context)?;
        let mut rows = std::mem::take(&mut self.heap).into_vec();
        rows.sort_unstable();
        self.spilled_rows = self.spilled_rows.saturating_add(rows.len());
        let (run, mut writer) = self.spill_budget.create_run(self.file_operator)?;
        for row in rows {
            runtime_checkpoint(self.task_context)?;
            write_record(&mut writer, &row, &self.spill_budget)?;
        }
        writer.finish()?;
        self.runs.push(run);
        self.tracker.reset();
        Ok(())
    }

    fn compact_runs(&mut self) -> Result<()> {
        let merge_peak_bytes = std::sync::atomic::AtomicUsize::new(0);
        self.runs = crate::spill::compact_runs_with_memory(
            std::mem::take(&mut self.runs),
            NonZeroUsize::new(2).expect("two-way merge fan-in"),
            crate::spill::CompactionMemory {
                blocking: &self.blocking_account,
                spill: &self.spill_budget,
                worker_limit: crate::spill::default_compaction_worker_limit(),
            },
            self.task_context,
            |left, right, blocking_account, spill_budget| {
                let (run, peak) = merge_run_pair::<R>(
                    left,
                    right,
                    RunPairMergeContext {
                        retained: self.retained,
                        operator: self.operator,
                        file_operator: self.file_operator,
                        memory: self.memory,
                        blocking_account: blocking_account.clone(),
                        spill_budget,
                        task_context: self.task_context,
                    },
                )?;
                merge_peak_bytes.fetch_max(peak, std::sync::atomic::Ordering::Relaxed);
                Ok(run)
            },
        )?;
        self.merge_peak_bytes = self
            .merge_peak_bytes
            .max(merge_peak_bytes.load(std::sync::atomic::Ordering::Relaxed));
        Ok(())
    }

    fn merge_runs(&self, visit: &mut impl FnMut(R) -> Result<bool>) -> Result<usize> {
        let workspace = crate::spill::workspace::MergeWorkspace::new(
            &self.spill_budget,
            self.runs.iter(),
            false,
        )?;
        let mut readers = self
            .runs
            .iter()
            .map(|run| workspace.reader(run))
            .collect::<Result<Vec<_>>>()?;
        let mut tracker = OperatorMemoryTracker::with_account(
            self.memory.blocking_operator_bytes,
            self.blocking_account.clone(),
        );
        let mut heap = BinaryHeap::new();
        for (run_index, reader) in readers.iter_mut().enumerate() {
            if let Some(row) = read_record::<R>(
                reader,
                self.operator,
                self.memory,
                &self.spill_budget,
                &mut tracker,
            )? {
                heap.push(MergeEntry { row, run_index });
            }
        }
        let mut rank = 0usize;
        while let Some(entry) = heap.pop() {
            runtime_checkpoint(self.task_context)?;
            let bytes = entry.row.memory_bytes();
            let run_index = entry.run_index;
            let should_visit = rank >= self.offset && rank < self.retained;
            let keep_going = !should_visit || visit(entry.row.record)?;
            tracker.release(bytes);
            rank = rank.saturating_add(1);
            if !keep_going || rank >= self.retained {
                break;
            }
            if let Some(row) = read_record::<R>(
                &mut readers[run_index],
                self.operator,
                self.memory,
                &self.spill_budget,
                &mut tracker,
            )? {
                heap.push(MergeEntry { row, run_index });
            }
        }
        Ok(tracker.peak_bytes)
    }
}

struct RunPairMergeContext<'a> {
    retained: usize,
    operator: &'static str,
    file_operator: &'static str,
    memory: &'a ExecutionMemoryConfig,
    blocking_account: QueryMemoryAccount,
    spill_budget: &'a SpillBudgetTracker,
    task_context: Option<&'a RuntimeTaskContext>,
}

fn merge_run_pair<R: ExternalOrderRecord>(
    left: &SpillRun,
    right: &SpillRun,
    context: RunPairMergeContext<'_>,
) -> Result<(SpillRun, usize)> {
    let RunPairMergeContext {
        retained,
        operator,
        file_operator,
        memory,
        blocking_account,
        spill_budget,
        task_context,
    } = context;
    let workspace = crate::spill::workspace::MergeWorkspace::new(
        spill_budget,
        [left, right].into_iter(),
        true,
    )?;
    let mut readers = [workspace.reader(left)?, workspace.reader(right)?];
    let mut tracker =
        OperatorMemoryTracker::with_account(memory.blocking_operator_bytes, blocking_account);
    let mut heap = BinaryHeap::new();
    for (run_index, reader) in readers.iter_mut().enumerate() {
        if let Some(row) = read_record::<R>(reader, operator, memory, spill_budget, &mut tracker)? {
            heap.push(MergeEntry { row, run_index });
        }
    }
    let (run, mut writer) = workspace.create_run(spill_budget, file_operator)?;
    let mut written = 0usize;
    while let Some(entry) = heap.pop() {
        runtime_checkpoint(task_context)?;
        let bytes = entry.row.memory_bytes();
        let run_index = entry.run_index;
        write_record(&mut writer, &entry.row, spill_budget)?;
        tracker.release(bytes);
        written = written.saturating_add(1);
        if written >= retained {
            break;
        }
        if let Some(row) = read_record::<R>(
            &mut readers[run_index],
            operator,
            memory,
            spill_budget,
            &mut tracker,
        )? {
            heap.push(MergeEntry { row, run_index });
        }
    }
    writer.finish()?;
    Ok((run, tracker.peak_bytes))
}

fn write_record<R: ExternalOrderRecord>(
    writer: &mut SpillWriter,
    row: &StableOrderRecord<R>,
    spill_budget: &SpillBudgetTracker,
) -> Result<()> {
    let record_len = row.record.encoded_len()?;
    let payload_len = EXTERNAL_ORDER_HEADER_BYTES
        .checked_add(record_len)
        .ok_or_else(|| HawDBError::Execution("external order record size overflow".to_string()))?;
    let _staging_lease = spill_budget.reserve_staging(payload_len)?;
    let mut payload = Vec::with_capacity(payload_len);
    payload.push(EXTERNAL_ORDER_RECORD_VERSION);
    payload.extend_from_slice(&row.ordinal.to_le_bytes());
    row.record.encode(&mut payload)?;
    if payload.len() != payload_len {
        return Err(HawDBError::Execution(format!(
            "external order codec declared {record_len} bytes but encoded {} bytes",
            payload.len().saturating_sub(EXTERNAL_ORDER_HEADER_BYTES)
        )));
    }
    writer.write_record_payload(&payload, spill_budget)?;
    Ok(())
}

fn read_record<R: ExternalOrderRecord>(
    reader: &mut SpillReader,
    operator: &'static str,
    memory: &ExecutionMemoryConfig,
    spill_budget: &SpillBudgetTracker,
    tracker: &mut OperatorMemoryTracker,
) -> Result<Option<StableOrderRecord<R>>> {
    let Some(payload) =
        reader.read_record_payload(memory.blocking_operator_bytes.get(), spill_budget)?
    else {
        return Ok(None);
    };
    let bytes = payload.as_slice();
    if bytes.len() < EXTERNAL_ORDER_HEADER_BYTES {
        return Err(invalid_record("truncated header"));
    }
    if bytes[0] != EXTERNAL_ORDER_RECORD_VERSION {
        return Err(invalid_record("unsupported version"));
    }
    let ordinal = u64::from_le_bytes(
        bytes[1..EXTERNAL_ORDER_HEADER_BYTES]
            .try_into()
            .expect("validated external order header width"),
    );
    let row = StableOrderRecord {
        ordinal,
        record: R::decode(&bytes[EXTERNAL_ORDER_HEADER_BYTES..])?,
    };
    let row_bytes = row.memory_bytes();
    ensure_operator_item_fits(operator, row_bytes, tracker)?;
    tracker.try_charge(row_bytes)?;
    Ok(Some(row))
}

fn invalid_record(reason: &str) -> HawDBError {
    HawDBError::Execution(format!("external order spill record is invalid: {reason}"))
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::num::{NonZeroU64, NonZeroUsize};
    use std::time::{SystemTime, UNIX_EPOCH};

    #[derive(Debug, PartialEq, Eq)]
    struct TestRecord {
        key: i64,
        payload: Vec<u8>,
    }

    impl ExternalOrderRecord for TestRecord {
        fn compare(&self, other: &Self) -> Ordering {
            self.key.cmp(&other.key)
        }

        fn memory_bytes(&self) -> usize {
            std::mem::size_of::<Self>().saturating_add(self.payload.len())
        }

        fn encoded_len(&self) -> Result<usize> {
            Ok(12usize.saturating_add(self.payload.len()))
        }

        fn encode(&self, output: &mut Vec<u8>) -> Result<()> {
            output.extend_from_slice(&self.key.to_le_bytes());
            output.extend_from_slice(
                &u32::try_from(self.payload.len())
                    .map_err(|_| HawDBError::Execution("test payload is too large".to_string()))?
                    .to_le_bytes(),
            );
            output.extend_from_slice(&self.payload);
            Ok(())
        }

        fn decode(input: &[u8]) -> Result<Self> {
            if input.len() < 12 {
                return Err(HawDBError::Execution(
                    "test external record is truncated".to_string(),
                ));
            }
            let key = i64::from_le_bytes(input[..8].try_into().expect("checked key width"));
            let len =
                u32::from_le_bytes(input[8..12].try_into().expect("checked length width")) as usize;
            if input.len() != 12usize.saturating_add(len) {
                return Err(HawDBError::Execution(
                    "test external record length mismatch".to_string(),
                ));
            }
            Ok(Self {
                key,
                payload: input[12..].to_vec(),
            })
        }
    }

    fn test_memory(name: &str, blocking_bytes: usize) -> ExecutionMemoryConfig {
        let nonce = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .expect("system clock")
            .as_nanos();
        ExecutionMemoryConfig {
            blocking_operator_bytes: NonZeroUsize::new(blocking_bytes).unwrap(),
            max_spill_bytes: NonZeroU64::new(4 * 1024 * 1024).unwrap(),
            max_spill_runs: NonZeroUsize::new(64).unwrap(),
            max_total_spill_bytes: NonZeroU64::new(8 * 1024 * 1024).unwrap(),
            max_total_spill_runs: NonZeroUsize::new(128).unwrap(),
            min_spill_free_bytes: NonZeroU64::new(1).unwrap(),
            spill_directory: std::env::temp_dir().join(format!(
                "hawdb-external-order-{}-{name}-{nonce}",
                std::process::id()
            )),
            ..ExecutionMemoryConfig::default()
        }
    }

    #[test]
    fn typed_top_n_spills_preserves_stability_and_releases_query_memory() {
        let mut memory = test_memory("stable", 256);
        memory.spill_free_space_probe_interval_bytes = NonZeroU64::new(1024).unwrap();
        let ledger = QueryMemoryLedger::new(memory.query_memory_bytes);
        let mut order = ExternalTopN::new("TypedTopN", "typed-topn", 1, 3, &memory, &ledger, None);
        for (key, marker) in [(5, 0), (1, 1), (1, 2), (4, 3), (2, 4), (3, 5)] {
            order
                .push(TestRecord {
                    key,
                    payload: vec![marker; 80],
                })
                .unwrap();
        }
        let mut output = Vec::new();
        let report = order
            .finish(|record| {
                output.push((record.key, record.payload[0]));
                Ok(true)
            })
            .unwrap();

        assert_eq!(output, [(1, 2), (2, 4), (3, 5)]);
        assert!(report.spill_run_count > 0);
        let pool = memory.spill_pool_snapshot().unwrap();
        assert!(pool.free_space_probe_count < report.spilled_rows as u64);
        assert!(
            pool.free_space_probe_count
                <= report
                    .spilled_bytes
                    .div_ceil(memory.spill_free_space_probe_interval_bytes.get())
        );
        assert_eq!(ledger.snapshot().used_bytes, 0);
        std::fs::remove_dir_all(&memory.spill_directory).unwrap();
    }

    #[test]
    fn typed_record_codec_rejects_truncation() {
        let error = TestRecord::decode(&[0; 11]).unwrap_err();
        assert!(error.to_string().contains("truncated"));
    }

    #[test]
    fn push_lazy_skips_build_for_discarded_and_tied_rows() {
        let memory = test_memory("lazy-skip", 64 * 1024);
        let ledger = QueryMemoryLedger::new(memory.query_memory_bytes);
        let mut order = ExternalTopN::new("TypedTopN", "typed-topn", 1, 2, &memory, &ledger, None);
        let mut built = 0usize;
        for (key, marker) in [
            (1, 0u8),
            (2, 1),
            (3, 2),
            (3, 3),
            (4, 4),
            (1, 5),
            (2, 6),
            (5, 7),
        ] {
            let payload_len = 32usize;
            let estimated = std::mem::size_of::<TestRecord>().saturating_add(payload_len);
            order
                .push_lazy(
                    estimated,
                    |worst: &TestRecord| key < worst.key,
                    || {
                        built += 1;
                        Ok(TestRecord {
                            key,
                            payload: vec![marker; payload_len],
                        })
                    },
                )
                .unwrap();
        }
        // Only initial 3 rows plus (1, 5) enter or displace the heap;
        // (3, 3), (4, 4), tied (2, 6), and (5, 7) are rejected without calling build().
        assert_eq!(built, 4);
        let mut output = Vec::new();
        let report = order
            .finish(|record| {
                output.push((record.key, record.payload[0]));
                Ok(true)
            })
            .unwrap();
        assert_eq!(output, [(1, 5), (2, 1)]);
        assert_eq!(report.spill_run_count, 0);
        assert_eq!(ledger.snapshot().used_bytes, 0);
    }

    #[test]
    fn push_lazy_respects_zero_retained_and_oversized_item_refusal() {
        let memory = test_memory("lazy-bounds", 64);
        let ledger = QueryMemoryLedger::new(memory.query_memory_bytes);
        let mut zero = ExternalTopN::<TestRecord>::new(
            "TypedTopN",
            "typed-topn",
            0,
            0,
            &memory,
            &ledger,
            None,
        );
        let mut built = 0usize;
        zero.push_lazy(
            1024,
            |_| true,
            || {
                built += 1;
                Ok(TestRecord {
                    key: 0,
                    payload: vec![0; 1024],
                })
            },
        )
        .unwrap();
        assert_eq!(built, 0);

        let mut bounded = ExternalTopN::<TestRecord>::new(
            "TypedTopN",
            "typed-topn",
            0,
            2,
            &memory,
            &ledger,
            None,
        );
        let err = bounded
            .push_lazy(
                1024,
                |_| true,
                || {
                    built += 1;
                    Ok(TestRecord {
                        key: 0,
                        payload: vec![0; 1024],
                    })
                },
            )
            .unwrap_err();
        assert!(err.to_string().contains("TypedTopN"));
        assert_eq!(built, 0);
        assert_eq!(ledger.snapshot().used_bytes, 0);
    }

    #[test]
    fn push_lazy_spills_preserves_stability_and_releases_query_memory() {
        let mut memory = test_memory("lazy-spill", 256);
        memory.spill_free_space_probe_interval_bytes = NonZeroU64::new(1024).unwrap();
        let ledger = QueryMemoryLedger::new(memory.query_memory_bytes);
        let mut order = ExternalTopN::new("TypedTopN", "typed-topn", 1, 3, &memory, &ledger, None);
        for (key, marker) in [(5, 0u8), (1, 1), (1, 2), (4, 3), (2, 4), (3, 5)] {
            let estimated = std::mem::size_of::<TestRecord>().saturating_add(80);
            order
                .push_lazy(
                    estimated,
                    |worst: &TestRecord| key < worst.key,
                    || {
                        Ok(TestRecord {
                            key,
                            payload: vec![marker; 80],
                        })
                    },
                )
                .unwrap();
        }
        let mut output = Vec::new();
        let report = order
            .finish(|record| {
                output.push((record.key, record.payload[0]));
                Ok(true)
            })
            .unwrap();
        assert_eq!(output, [(1, 2), (2, 4), (3, 5)]);
        assert!(report.spill_run_count > 0);
        assert_eq!(ledger.snapshot().used_bytes, 0);
        std::fs::remove_dir_all(&memory.spill_directory).unwrap();
    }
}
