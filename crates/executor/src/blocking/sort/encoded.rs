// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

//! Non-expression merges retain encoded rows and own only their ordering keys.

use super::*;

mod compaction;
mod workspace;
use workspace::{Buffers, Workspace};

struct Entry {
    record: spill::SpillBindingRecord,
    keys: Vec<(Value, SortDirection)>,
    ordinal: u64,
    run_index: usize,
    key_bytes: usize,
}

impl PartialEq for Entry {
    fn eq(&self, other: &Self) -> bool {
        self.cmp(other) == Ordering::Equal
    }
}

impl Eq for Entry {}

impl PartialOrd for Entry {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for Entry {
    fn cmp(&self, other: &Self) -> Ordering {
        compare_sort_values(&other.keys, &self.keys)
            .then_with(|| other.ordinal.cmp(&self.ordinal))
            .then_with(|| other.run_index.cmp(&self.run_index))
    }
}

// Hold both reservations across the decision to skip the last write pass.
pub(super) struct Replay(Workspace);

pub(super) struct Merge<'a> {
    items: &'a [SortItem],
    spill: &'a SpillBudgetTracker,
    task: Option<&'a RuntimeTaskContext>,
    io_account: Option<QueryMemoryAccount>,
}

impl<'a> Merge<'a> {
    pub(super) fn new(
        items: &'a [SortItem],
        spill: &'a SpillBudgetTracker,
        task: Option<&'a RuntimeTaskContext>,
    ) -> Self {
        Self {
            items,
            spill,
            task,
            io_account: spill.merge_io_account(),
        }
    }

    fn next(
        &self,
        reader: &mut spill::SpillReader,
        run_index: usize,
        tracker: &mut OperatorMemoryTracker,
    ) -> Result<Option<Entry>> {
        runtime_checkpoint(self.task)?;
        let Some(record) =
            reader.read_binding_record(self.spill.staging_budget_bytes(), self.spill)?
        else {
            return Ok(None);
        };
        let ordinal = record.ordinal()?;
        let before = tracker.used_bytes;
        let keys = record.sort_keys(self.items, tracker, self.task)?;
        Ok(Some(Entry {
            record,
            keys,
            ordinal,
            run_index,
            key_bytes: tracker.used_bytes - before,
        }))
    }

    fn heads(
        &self,
        readers: &mut [spill::SpillReader],
        tracker: &mut OperatorMemoryTracker,
    ) -> Result<BinaryHeap<Entry>> {
        let mut heap = BinaryHeap::with_capacity(readers.len());
        for (index, reader) in readers.iter_mut().enumerate() {
            if let Some(entry) = self.next(reader, index, tracker)? {
                heap.push(entry);
            }
        }
        Ok(heap)
    }

    pub(super) fn compact(
        &self,
        runs: &[&spill::SpillRun],
        mut tracker: OperatorMemoryTracker,
    ) -> Result<spill::SpillRun> {
        let workspace =
            self.compaction_workspace(runs, retained_bytes(runs.iter().copied()), None)?;
        self.compact_admitted(runs, &mut tracker, &workspace)
    }

    fn compaction_workspace(
        &self,
        runs: &[&spill::SpillRun],
        headroom: usize,
        limit: Option<usize>,
    ) -> Result<Workspace> {
        Workspace::new(
            self.spill,
            self.io_account.as_ref(),
            runs.len(),
            headroom,
            true,
            limit,
        )
    }

    fn compact_admitted(
        &self,
        runs: &[&spill::SpillRun],
        tracker: &mut OperatorMemoryTracker,
        workspace: &Buffers,
    ) -> Result<spill::SpillRun> {
        let mut readers = runs
            .iter()
            .map(|run| run.reader_with_context(workspace.buffer, &workspace.files))
            .collect::<Result<Vec<_>>>()?;
        let mut heap = self.heads(&mut readers, tracker)?;
        let (run, mut writer) = self.spill.create_run_with_context(
            "sort-merge",
            workspace.buffer,
            Some(&workspace.files),
        )?;
        while let Some(entry) = heap.pop() {
            runtime_checkpoint(self.task)?;
            let index = entry.run_index;
            writer.note_merge_record_bytes(
                entry
                    .record
                    .decoded_binding_bytes()
                    .saturating_add(entry.key_bytes),
            );
            writer.note_sort_key_bytes(entry.key_bytes);
            writer.write_binding_record(&entry.record, self.spill)?;
            let bytes = entry.key_bytes;
            drop(entry);
            tracker.release(bytes);
            if let Some(next) = self.next(&mut readers[index], index, tracker)? {
                heap.push(next);
            }
        }
        writer.finish()?;
        Ok(run)
    }

    // Tiny pressure flushes can exhaust credit on metadata alone. Merge
    // at most one group per handoff, choosing the smallest size class
    // with four members. Each record advances to a larger class, avoiding
    // repeated rewrites of a growing prefix. Ordinals preserve tie order.
    pub(super) fn compact_small_runs(
        &self,
        runs: &mut Vec<spill::SpillRun>,
        account: &QueryMemoryAccount,
    ) -> Result<()> {
        const WIDTH: usize = 4;
        let level = |run: &spill::SpillRun| run.flushed_bytes().checked_ilog2();
        let mut counts = [0u8; u64::BITS as usize];
        // Bound search cost even when the host allows many spill runs.
        let start = runs.len().saturating_sub(64);
        for class in runs[start..].iter().filter_map(level) {
            let count = &mut counts[class as usize];
            *count = count.saturating_add(1);
        }
        let Some(class) = counts.iter().position(|&count| count as usize >= WIDTH) else {
            return Ok(());
        };
        let mut members = runs
            .iter()
            .enumerate()
            .skip(start)
            .filter_map(|(index, run)| (level(run)? as usize == class).then_some(index));
        let indices: [usize; WIDTH] =
            std::array::from_fn(|_| members.next().expect("counted size class"));
        let inputs = indices.map(|index| &runs[index]);
        runtime_checkpoint(self.task)?;
        let budget = account.budget_bytes();
        let heads = retained_bytes(inputs.iter().copied());
        let available = budget.get().saturating_sub(heads);
        if available < Workspace::minimum_bytes(WIDTH) {
            return Ok(());
        }
        // Optional work can defer until final replay if the readers do
        // not fit. Propagate every failure after starting the merge.
        let workspace = match self.compaction_workspace(&inputs, heads, Some(available)) {
            Ok(workspace) => workspace,
            Err(error) if workspace::is_capacity_error(&error) => return Ok(()),
            Err(error) => return Err(error),
        };
        let pass = self.spill.begin_compaction_pass();
        let mut tracker = OperatorMemoryTracker::with_blocking_account(budget, account.clone());
        let output = self.compact_admitted(&inputs, &mut tracker, &workspace)?;
        for index in indices.into_iter().skip(1).rev() {
            runs.swap_remove(index);
        }
        runs[indices[0]] = output;
        pass.complete();
        Ok(())
    }

    pub(super) fn compact_levels(
        &self,
        runs: Vec<spill::SpillRun>,
        budget: NonZeroUsize,
        account: &QueryMemoryAccount,
    ) -> Result<Vec<spill::SpillRun>> {
        compaction::compact(self, runs, budget, account, false).map(|(runs, _)| runs)
    }

    pub(super) fn prepare_output(
        &self,
        runs: Vec<spill::SpillRun>,
        budget: NonZeroUsize,
        account: &QueryMemoryAccount,
    ) -> Result<(Vec<spill::SpillRun>, Option<Replay>)> {
        compaction::compact(self, runs, budget, account, true)
    }

    fn try_replay<'r>(
        &self,
        runs: impl Iterator<Item = &'r spill::SpillRun> + Clone,
        budget: usize,
    ) -> Result<Option<Replay>> {
        if runs.clone().any(|run| {
            run.sort_key_bytes() == 0 || run.staging_bytes() == 0 || run.merge_record_bytes() == 0
        }) {
            return Ok(None);
        }
        let readers = runs.clone().count();
        let headroom = replay_headroom(runs);
        let available = budget.saturating_sub(headroom);
        if available < Workspace::minimum_bytes(readers) {
            return Ok(None);
        }
        match Workspace::new(
            self.spill,
            self.io_account.as_ref(),
            readers,
            headroom,
            false,
            Some(available),
        ) {
            Ok(workspace) => Ok(Some(Replay(workspace))),
            Err(error) if workspace::is_capacity_error(&error) => Ok(None),
            Err(error) => Err(error),
        }
    }

    pub(super) fn emit(
        &self,
        runs: &[spill::SpillRun],
        mut tracker: OperatorMemoryTracker,
        mut output: AccountedBindingBatch,
        (skip, limit): (usize, usize),
        replay: Option<Replay>,
        emit: &mut dyn FnMut(BindingBatch) -> Result<BatchControl>,
    ) -> Result<BatchControl> {
        if limit == 0 {
            return Ok(BatchControl::Continue);
        }
        let workspace = match replay {
            Some(Replay(workspace)) => workspace,
            None => Workspace::new(
                self.spill,
                self.io_account.as_ref(),
                runs.len(),
                replay_headroom(runs.iter()),
                false,
                None,
            )?,
        };
        let mut readers = runs
            .iter()
            .map(|run| run.reader_with_context(workspace.buffer, &workspace.files))
            .collect::<Result<Vec<_>>>()?;
        let mut heap = self.heads(&mut readers, &mut tracker)?;
        let mut skipped = 0;
        let mut emitted = 0;
        while let Some(entry) = heap.pop() {
            runtime_checkpoint(self.task)?;
            let Entry {
                record,
                keys,
                key_bytes,
                run_index,
                ..
            } = entry;
            drop(keys);
            tracker.release(key_bytes);
            if skipped < skip {
                drop(record);
                skipped += 1;
            } else {
                // Only the winning row is materialized. All other merge heads
                // keep their encoded payloads, including rows skipped by LIMIT.
                let binding = record.try_map(
                    "SortExec output",
                    tracker.budget_bytes,
                    &mut tracker,
                    |_, binding| Ok(binding),
                    binding_memory_bytes,
                )?;
                let bytes = binding_memory_bytes(&binding);
                if output.transfer_from(&mut tracker, bytes, binding, emit)? == BatchControl::Stop {
                    return Ok(BatchControl::Stop);
                }
                emitted += 1;
                if emitted == limit {
                    // Release navigation state before admitting downstream output.
                    drop(heap);
                    drop(readers);
                    drop(workspace);
                    tracker.reset();
                    output.emit(emit)?;
                    return Ok(BatchControl::Stop);
                }
                if output.is_full() && output.emit(emit)? == BatchControl::Stop {
                    return Ok(BatchControl::Stop);
                }
            }
            if let Some(next) = self.next(&mut readers[run_index], run_index, &mut tracker)? {
                heap.push(next);
            }
        }
        runtime_checkpoint(self.task)?;
        output.emit(emit)
    }
}

fn retained_bytes<'a>(runs: impl Iterator<Item = &'a spill::SpillRun>) -> usize {
    runs.fold(0usize, |bytes, run| {
        bytes
            .saturating_add(run.staging_bytes())
            .saturating_add(run.sort_key_bytes())
    })
}

fn replay_headroom<'r>(runs: impl Iterator<Item = &'r spill::SpillRun> + Clone) -> usize {
    let retained = retained_bytes(runs.clone());
    let output_headroom = runs
        .map(spill::SpillRun::merge_record_bytes)
        .max()
        .unwrap_or(0);
    retained.saturating_add(output_headroom.saturating_mul(2))
}
