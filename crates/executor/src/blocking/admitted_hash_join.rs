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

//! Shared admitted hash-join build, spill, repartition, and replay lifecycle.
//!
//! This module deliberately carries opaque executor bindings. Callers retain
//! their key semantics, row hydration, residual predicates, and output shape in
//! an adapter, while both graph and relational joins use one bounded lifecycle.

use super::hash_key::InsertAttempt;
use super::{HashGroups, HashedKey};
use crate::binding::{binding_memory_bytes, Binding};
use crate::kernel::{OperatorMemoryTracker, SpillBudgetTracker};
use crate::pipeline::runtime_checkpoint;
use crate::spill::{SpillReader, SpillRun, SpillWriter, SPILL_IO_BUFFER_BYTES};
use crate::{
    BlockingOperatorMemoryReport, ExecutionMemoryConfig, QueryMemoryAccount, QueryMemoryClass,
    QueryMemoryLease, QueryMemoryLedger,
};
use hawdb_core::{HawDBError, Result, RuntimeTaskContext};
use std::num::NonZeroUsize;

#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct AdmittedHashJoinWork {
    pub input_rows: usize,
    pub candidate_rows: usize,
    pub replay_rows: usize,
    pub repartitions: usize,
    pub spilled_rows: usize,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AdmittedHashJoinControl {
    Continue,
    Stop,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AdmittedHashJoinSide {
    Build,
    Probe,
}

pub struct AdmittedHashJoinRecord {
    pub hash: u64,
    pub binding: Binding,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct AdmittedHashJoinCandidate {
    pub matched: bool,
    pub control: AdmittedHashJoinControl,
}

impl AdmittedHashJoinCandidate {
    pub const fn rejected() -> Self {
        Self {
            matched: false,
            control: AdmittedHashJoinControl::Continue,
        }
    }

    pub const fn matched(control: AdmittedHashJoinControl) -> Self {
        Self {
            matched: true,
            control,
        }
    }
}

/// Domain-specific semantics kept outside the executor lifecycle.
pub trait AdmittedHashJoinAdapter {
    /// Validate that a replay record still belongs to its recorded hash.
    fn validate_spill_record(
        &mut self,
        side: AdmittedHashJoinSide,
        hash: u64,
        binding: &Binding,
    ) -> Result<()>;

    /// Evaluate one equal-hash candidate and report whether it was accepted.
    fn visit_candidate(
        &mut self,
        probe: &Binding,
        build: &Binding,
    ) -> Result<AdmittedHashJoinCandidate>;

    /// Emit an unmatched probe after all build chunks rejected it.
    fn visit_unmatched(&mut self, _probe: &Binding) -> Result<AdmittedHashJoinControl> {
        Ok(AdmittedHashJoinControl::Continue)
    }

    /// LEFT joins need a complete candidate result before emitting an unmatched
    /// row. The bounded hot-key fallback scans build chunks per probe only for
    /// this case, avoiding per-probe match state in the shared table.
    fn requires_complete_probe_match(&self) -> bool {
        false
    }
}

struct JoinRun {
    side: AdmittedHashJoinSide,
    run: SpillRun,
    hash_or: u64,
    hash_and: u64,
    rows: usize,
    _metadata: QueryMemoryLease,
}

struct JoinWriter {
    // Release the writer's shared run handle before its metadata admission.
    writer: SpillWriter,
    run: JoinRun,
    _buffer: QueryMemoryLease,
    _phase: Option<Box<dyn hawdb_core::RuntimeMemoryPhase>>,
}

struct JoinReader {
    side: AdmittedHashJoinSide,
    reader: SpillReader,
    _buffer: QueryMemoryLease,
    _phase: Option<Box<dyn hawdb_core::RuntimeMemoryPhase>>,
}

struct AdmittedHashJoinMemoryLayout {
    staging_budget: NonZeroUsize,
    state_budget: NonZeroUsize,
    table_budget: NonZeroUsize,
    spill_io_buffer_bytes: NonZeroUsize,
}

impl AdmittedHashJoinMemoryLayout {
    fn new(blocking_operator_bytes: NonZeroUsize) -> Self {
        let total = blocking_operator_bytes.get();
        let staging_budget =
            NonZeroUsize::new((total / 4).max(1)).expect("staging budget is non-zero");
        let state_budget = NonZeroUsize::new(total.saturating_sub(staging_budget.get()).max(1))
            .expect("state budget is non-zero");
        // Repartitioning can keep table state and three buffered handles live
        // while replay records are decoded. Preserve the table share that
        // bounds spill-run fanout, and leave three quarters of the state
        // account for table state, metadata, and replay by scaling each buffer.
        let table_budget = NonZeroUsize::new((total / 2).max(1)).expect("table budget is non-zero");
        let spill_io_buffer_bytes = NonZeroUsize::new(
            state_budget
                .get()
                .saturating_div(12)
                .clamp(1, SPILL_IO_BUFFER_BYTES),
        )
        .expect("spill buffer is non-zero");
        Self {
            staging_budget,
            state_budget,
            table_budget,
            spill_io_buffer_bytes,
        }
    }
}

pub struct AdmittedHashJoin<'a> {
    operator: &'static str,
    memory: &'a ExecutionMemoryConfig,
    task_context: Option<&'a RuntimeTaskContext>,
    table: HashGroups<usize, Binding>,
    tracker: OperatorMemoryTracker,
    account: QueryMemoryAccount,
    spill_io_buffer_bytes: NonZeroUsize,
    spill: SpillBudgetTracker,
    build_writer: Option<JoinWriter>,
    build_run: Option<JoinRun>,
    probe_writer: Option<JoinWriter>,
    build_finished: bool,
    work: AdmittedHashJoinWork,
}

impl<'a> AdmittedHashJoin<'a> {
    pub fn new(
        operator: &'static str,
        memory: &'a ExecutionMemoryConfig,
        memory_ledger: &'a QueryMemoryLedger,
        task_context: Option<&'a RuntimeTaskContext>,
    ) -> Self {
        let layout = AdmittedHashJoinMemoryLayout::new(memory.blocking_operator_bytes);
        let account = memory_ledger.account(
            QueryMemoryClass::BlockingState,
            operator,
            layout.state_budget,
        );
        Self {
            operator,
            memory,
            task_context,
            table: HashGroups::default(),
            tracker: OperatorMemoryTracker::with_account(layout.table_budget, account.clone()),
            account,
            spill_io_buffer_bytes: layout.spill_io_buffer_bytes,
            spill: SpillBudgetTracker::with_ledger_staging_budget(
                operator,
                memory,
                memory_ledger,
                layout.staging_budget,
            ),
            build_writer: None,
            build_run: None,
            probe_writer: None,
            build_finished: false,
            work: AdmittedHashJoinWork::default(),
        }
    }

    fn writer_metadata_bytes(memory: &ExecutionMemoryConfig) -> usize {
        memory
            .spill_directory
            .as_os_str()
            .len()
            .saturating_mul(2)
            .saturating_add(1024)
    }

    /// Maximum memory an in-memory hash join build may occupy while leaving
    /// headroom inside `blocking_operator_bytes` to open a spill writer (its
    /// IO buffer, run metadata, and staging allowance) and stream rows
    /// incrementally to disk without exceeding the operator budget.
    pub fn in_memory_build_budget(memory: &ExecutionMemoryConfig) -> NonZeroUsize {
        let layout = AdmittedHashJoinMemoryLayout::new(memory.blocking_operator_bytes);
        NonZeroUsize::new(
            memory
                .blocking_operator_bytes
                .get()
                .saturating_sub(layout.staging_budget.get())
                .saturating_sub(layout.spill_io_buffer_bytes.get())
                .saturating_sub(Self::writer_metadata_bytes(memory))
                .max(1),
        )
        .expect("in-memory hash join build budget is non-zero")
    }

    /// Opens the build spill writer immediately so an external in-memory build
    /// can drain rows directly to disk while releasing its own admitted charges
    /// incrementally.
    pub fn begin_build_spill(&mut self) -> Result<()> {
        if self.build_finished {
            return Err(HawDBError::Execution(
                "cannot spill a hash-join build after finishing the build".to_string(),
            ));
        }
        if self.build_writer.is_none() {
            let mut writer = self.writer(AdmittedHashJoinSide::Build)?;
            self.spill_table(&mut writer)?;
            self.build_writer = Some(writer);
        }
        Ok(())
    }

    /// Use one debit for a bounded prefix of a graph batch. Only exact row
    /// charges survive the call. Array growth and replay keep scalar admission.
    pub(super) fn push_build_batch(
        &mut self,
        batch: Vec<Binding>,
        hash_key: impl Fn(&Binding) -> Option<u64>,
    ) -> Result<usize> {
        if !self.account.is_elastic() || self.build_writer.is_some() || self.build_finished {
            for binding in batch {
                if let Some(hash) = hash_key(&binding) {
                    self.push_build(AdmittedHashJoinRecord { hash, binding })?;
                }
            }
            return Ok(0);
        }
        const WIDTH: usize = 16;
        let mut rows = batch.into_iter();
        let mut grouped = 0;
        while !rows.as_slice().is_empty() {
            if self.build_writer.is_some() {
                for binding in rows {
                    if let Some(hash) = hash_key(&binding) {
                        self.push_build(AdmittedHashJoinRecord { hash, binding })?;
                    }
                }
                break;
            }
            let remaining_checks = self.tracker.cached_checks_remaining();
            let count = rows
                .len()
                .min(self.table.spare_slots())
                .min(remaining_checks)
                .min(WIDTH);
            if count >= 2 {
                runtime_checkpoint(self.task_context)?;
                let mut hashes = [0; WIDTH];
                let mut bytes = 0usize;
                let mut first_row_bytes = 0usize;
                let mut n = 0;
                for row in &rows.as_slice()[..count] {
                    let Some(hash) = hash_key(row) else { break };
                    let row_bytes = binding_memory_bytes(row);
                    if n == 0 {
                        first_row_bytes = row_bytes;
                    }
                    hashes[n] = hash;
                    bytes = bytes.saturating_add(row_bytes);
                    n += 1;
                }
                if n >= 2 {
                    if self.tracker.try_charge_cached_rows(n, bytes) {
                        self.work.input_rows = self.work.input_rows.saturating_add(n);
                        for (hash, row) in hashes.into_iter().zip(rows.by_ref().take(n)) {
                            self.table
                                .insert_charged(HashedKey::with_hash(self.table.len(), hash), row);
                        }
                        grouped += n;
                    } else {
                        // Fall back for only the first row so its single refill
                        // or spill transition lets the remaining rows batch.
                        let binding = rows.next().expect("nonempty fallback prefix");
                        self.push_build_sized(
                            AdmittedHashJoinRecord {
                                hash: hashes[0],
                                binding,
                            },
                            first_row_bytes,
                        )?;
                    }
                    continue;
                }
            }
            let binding = rows.next().expect("nonempty build batch");
            if let Some(hash) = hash_key(&binding) {
                self.push_build(AdmittedHashJoinRecord { hash, binding })?;
            }
        }
        Ok(grouped)
    }

    pub fn push_build(&mut self, record: AdmittedHashJoinRecord) -> Result<()> {
        let row_bytes = binding_memory_bytes(&record.binding);
        self.push_build_sized(record, row_bytes)
    }

    fn push_build_sized(&mut self, record: AdmittedHashJoinRecord, row_bytes: usize) -> Result<()> {
        if self.build_finished {
            return Err(HawDBError::Execution(
                "cannot add a hash-join build record after finishing the build".to_string(),
            ));
        }
        runtime_checkpoint(self.task_context)?;
        self.work.input_rows = self.work.input_rows.saturating_add(1);
        if self.build_writer.is_none() && !self.can_insert_sized(row_bytes) {
            let mut writer = self.writer(AdmittedHashJoinSide::Build)?;
            self.spill_table(&mut writer)?;
            self.build_writer = Some(writer);
        }
        if let Some(mut writer) = self.build_writer.take() {
            let result = writer.write(record.hash, &record.binding, self);
            self.build_writer = Some(writer);
            result?;
        } else {
            let AdmittedHashJoinRecord { hash, binding } = record;
            if let InsertAttempt::Rejected(error, binding) =
                self.try_insert_sized(hash, binding, row_bytes)
            {
                if self.account.is_elastic()
                    && !self.table.is_empty()
                    && matches!(error, HawDBError::ResourceBudgetExceeded(_))
                {
                    let mut writer = self.writer(AdmittedHashJoinSide::Build)?;
                    self.spill_table(&mut writer)?;
                    let write_res = writer.write(hash, &binding, self);
                    self.build_writer = Some(writer);
                    write_res?;
                } else {
                    return Err(error);
                }
            }
        }
        Ok(())
    }

    pub fn finish_build(&mut self) -> Result<()> {
        if self.build_finished {
            return Ok(());
        }
        self.build_run = self
            .build_writer
            .take()
            .map(JoinWriter::finish)
            .transpose()?;
        self.build_finished = true;
        Ok(())
    }

    pub fn push_probe<A: AdmittedHashJoinAdapter>(
        &mut self,
        record: AdmittedHashJoinRecord,
        adapter: &mut A,
    ) -> Result<AdmittedHashJoinControl> {
        if !self.build_finished {
            return Err(HawDBError::Execution(
                "cannot add a hash-join probe record before finishing the build".to_string(),
            ));
        }
        runtime_checkpoint(self.task_context)?;
        self.work.input_rows = self.work.input_rows.saturating_add(1);
        if self.build_run.is_none() && self.tracker.should_spill(0, self.task_context) {
            let mut writer = self.writer(AdmittedHashJoinSide::Build)?;
            self.spill_table(&mut writer)?;
            self.build_run = Some(writer.finish()?);
        }
        if self.build_run.is_some() {
            if self.probe_writer.is_none() {
                self.probe_writer = Some(self.writer(AdmittedHashJoinSide::Probe)?);
            }
            let mut writer = self
                .probe_writer
                .take()
                .expect("probe writer is initialized before use");
            let result = writer.write(record.hash, &record.binding, self);
            self.probe_writer = Some(writer);
            result?;
            return Ok(AdmittedHashJoinControl::Continue);
        }
        self.probe_table(record.hash, &record.binding, adapter)
    }

    pub fn finish<A: AdmittedHashJoinAdapter>(
        &mut self,
        adapter: &mut A,
    ) -> Result<AdmittedHashJoinControl> {
        if !self.build_finished {
            return Err(HawDBError::Execution(
                "cannot finish a hash join before its build input".to_string(),
            ));
        }
        let Some(build) = self.build_run.take() else {
            return Ok(AdmittedHashJoinControl::Continue);
        };
        let Some(probe) = self
            .probe_writer
            .take()
            .map(JoinWriter::finish)
            .transpose()?
        else {
            return Ok(AdmittedHashJoinControl::Continue);
        };
        self.partition(build, probe, adapter)
    }

    pub fn work(&self) -> AdmittedHashJoinWork {
        self.work
    }

    /// Whether the build side has spilled to disk.
    pub fn is_spilled(&self) -> bool {
        self.build_run.is_some()
    }

    /// Checks whether an in-memory build partition contains a row with `hash`
    /// matching `predicate`. Always returns `false` once the build has spilled.
    pub fn contains_in_memory_match(
        &self,
        hash: u64,
        predicate: impl Fn(&Binding) -> bool,
    ) -> bool {
        self.build_run.is_none() && self.table.hashed_values(hash).any(predicate)
    }

    /// Whether the build side is still in memory and has hit the spill trigger.
    pub(crate) fn should_spill_in_memory(&mut self) -> bool {
        self.build_run.is_none() && self.tracker.should_spill(0, self.task_context)
    }

    /// Probes an in-memory build partition directly by key hash without
    /// constructing a probe `Binding` or spilling (#2341).
    pub(crate) fn probe_in_memory_matches(
        &mut self,
        hash: u64,
        mut visit: impl FnMut(&Binding) -> Result<AdmittedHashJoinCandidate>,
    ) -> Result<AdmittedHashJoinControl> {
        debug_assert!(self.build_finished && self.build_run.is_none());
        runtime_checkpoint(self.task_context)?;
        self.work.input_rows = self.work.input_rows.saturating_add(1);
        for build in self.table.hashed_values(hash) {
            runtime_checkpoint(self.task_context)?;
            self.work.candidate_rows = self.work.candidate_rows.saturating_add(1);
            let candidate = visit(build)?;
            if candidate.control == AdmittedHashJoinControl::Stop {
                return Ok(candidate.control);
            }
        }
        Ok(AdmittedHashJoinControl::Continue)
    }

    /// Current live tracked bytes held by this hash join's operator account and
    /// spill staging buffer.
    pub fn current_tracked_bytes(&self) -> usize {
        self.account
            .used_bytes()
            .saturating_add(self.spill.staging_used_bytes())
    }

    pub fn report(&self) -> BlockingOperatorMemoryReport {
        BlockingOperatorMemoryReport {
            operator: self.operator.to_string(),
            budget_bytes: self.memory.blocking_operator_bytes.get(),
            peak_tracked_bytes: self
                .account
                .peak_bytes()
                .saturating_add(self.spill.staging_peak_bytes()),
            input_rows: self.work.input_rows,
            candidate_rows: self.work.candidate_rows,
            replay_rows: self.work.replay_rows,
            repartitions: self.work.repartitions,
            max_spill_bytes: self.spill.max_bytes,
            max_spill_runs: self.spill.max_runs,
            spilled_bytes: self.spill.used_bytes(),
            spill_run_count: self.spill.run_count(),
            spilled_rows: self.work.spilled_rows,
        }
    }

    fn replay_tracker(&self) -> OperatorMemoryTracker {
        OperatorMemoryTracker::with_account(
            NonZeroUsize::new((self.memory.blocking_operator_bytes.get() / 4).max(1))
                .expect("replay budget is non-zero"),
            self.account.clone(),
        )
    }

    fn writer(&mut self, side: AdmittedHashJoinSide) -> Result<JoinWriter> {
        runtime_checkpoint(self.task_context)?;
        let phase = self.account.enter_phase(
            NonZeroUsize::new(
                self.spill_io_buffer_bytes
                    .get()
                    .saturating_add(Self::writer_metadata_bytes(self.memory)),
            )
            .unwrap(),
        )?;
        let buffer = self
            .account
            .reserve(self.spill_io_buffer_bytes.get())
            .map_err(|error| {
                HawDBError::or_stop(&error, || {
                    HawDBError::Execution(format!(
                        "{} cannot admit a {}-byte spill writer buffer: {error}",
                        self.operator,
                        self.spill_io_buffer_bytes.get(),
                    ))
                })
            })?;
        let metadata = self
            .account
            .reserve(Self::writer_metadata_bytes(self.memory))?;
        let (run, writer) = self
            .spill
            .create_run_with_buffer_bytes("hash-join", self.spill_io_buffer_bytes)?;
        Ok(JoinWriter {
            run: JoinRun {
                side,
                run,
                hash_or: 0,
                hash_and: u64::MAX,
                rows: 0,
                _metadata: metadata,
            },
            writer,
            _buffer: buffer,
            _phase: phase,
        })
    }

    fn reader(&self, run: &JoinRun) -> Result<JoinReader> {
        runtime_checkpoint(self.task_context)?;
        // The next replay record may need both its encoded staging and decoded
        // binding alive beside the existing table/other reader. Protect that
        // minimum without charging either allocation twice.
        let phase = self.account.enter_phase(
            NonZeroUsize::new(
                self.spill_io_buffer_bytes
                    .get()
                    .saturating_add(run.run.merge_record_bytes())
                    .saturating_add(run.run.staging_bytes()),
            )
            .unwrap(),
        )?;
        let buffer = self
            .account
            .reserve(self.spill_io_buffer_bytes.get())
            .map_err(|error| {
                HawDBError::or_stop(&error, || {
                    HawDBError::Execution(format!(
                        "{} cannot admit a {}-byte spill reader buffer: {error}",
                        self.operator,
                        self.spill_io_buffer_bytes.get(),
                    ))
                })
            })?;
        Ok(JoinReader {
            side: run.side,
            reader: run
                .run
                .reader_with_buffer_bytes(self.spill_io_buffer_bytes)?,
            _buffer: buffer,
            _phase: phase,
        })
    }

    fn read<A: AdmittedHashJoinAdapter>(
        &mut self,
        reader: &mut JoinReader,
        tracker: &mut OperatorMemoryTracker,
        adapter: &mut A,
    ) -> Result<Option<AdmittedHashJoinRecord>> {
        runtime_checkpoint(self.task_context)?;
        let Some(record) = reader
            .reader
            .read_binding_record(tracker.budget_bytes, &self.spill)?
        else {
            return Ok(None);
        };
        self.work.replay_rows = self.work.replay_rows.saturating_add(1);
        record
            .try_map(
                self.operator,
                tracker.budget_bytes,
                tracker,
                |hash, binding| {
                    adapter.validate_spill_record(reader.side, hash, &binding)?;
                    Ok(AdmittedHashJoinRecord { hash, binding })
                },
                |record| binding_memory_bytes(&record.binding),
            )
            .map(Some)
    }

    fn can_insert(&mut self, binding: &Binding) -> bool {
        self.can_insert_sized(binding_memory_bytes(binding))
    }

    fn can_insert_sized(&mut self, row_bytes: usize) -> bool {
        let insertion_bytes = self.table.insertion_bytes(row_bytes);
        !self
            .tracker
            .should_spill(insertion_bytes, self.task_context)
            && self.account.can_reserve(insertion_bytes)
    }

    fn insert(&mut self, hash: u64, binding: Binding) -> Result<()> {
        let bytes = binding_memory_bytes(&binding);
        match self.try_insert_sized(hash, binding, bytes) {
            InsertAttempt::Inserted => Ok(()),
            InsertAttempt::Rejected(error, _) => Err(error),
        }
    }

    fn try_insert_sized(
        &mut self,
        hash: u64,
        binding: Binding,
        bytes: usize,
    ) -> InsertAttempt<Binding> {
        match self.table.try_insert(
            HashedKey::with_hash(self.table.len(), hash),
            binding,
            bytes,
            &mut self.tracker,
        ) {
            InsertAttempt::Inserted => InsertAttempt::Inserted,
            InsertAttempt::Rejected(error, binding) => {
                // Capacity can change after can_insert. Preserve the elastic
                // refusal so callers can distinguish contention from a hard cap.
                let error = if self.account.is_elastic()
                    && matches!(error, HawDBError::ResourceBudgetExceeded(_))
                {
                    error
                } else {
                    HawDBError::or_stop(&error, || {
                        HawDBError::Execution(format!(
                            "{} cannot admit a hash table entry: {error}",
                            self.operator,
                        ))
                    })
                };
                InsertAttempt::Rejected(error, binding)
            }
        }
    }

    fn clear(&mut self) {
        self.table = HashGroups::default();
        self.tracker.reset();
    }

    fn spill_table(&mut self, writer: &mut JoinWriter) -> Result<()> {
        // Keep array and payload admission until the consuming iterator is
        // dropped, including when a write, cancellation, or unwind interrupts it.
        for (hash, binding) in std::mem::take(&mut self.table).into_values() {
            writer.write(hash, &binding, self)?;
        }
        self.tracker.reset();
        Ok(())
    }

    fn match_table<A: AdmittedHashJoinAdapter>(
        &mut self,
        hash: u64,
        probe: &Binding,
        adapter: &mut A,
    ) -> Result<(AdmittedHashJoinControl, bool)> {
        let mut matched = false;
        for build in self.table.hashed_values(hash) {
            runtime_checkpoint(self.task_context)?;
            self.work.candidate_rows = self.work.candidate_rows.saturating_add(1);
            let candidate = adapter.visit_candidate(probe, build)?;
            matched |= candidate.matched;
            if candidate.control == AdmittedHashJoinControl::Stop {
                return Ok((candidate.control, matched));
            }
        }
        Ok((AdmittedHashJoinControl::Continue, matched))
    }

    fn probe_table<A: AdmittedHashJoinAdapter>(
        &mut self,
        hash: u64,
        probe: &Binding,
        adapter: &mut A,
    ) -> Result<AdmittedHashJoinControl> {
        let (control, matched) = self.match_table(hash, probe, adapter)?;
        if control == AdmittedHashJoinControl::Stop || matched {
            return Ok(control);
        }
        adapter.visit_unmatched(probe)
    }

    fn probe_run<A: AdmittedHashJoinAdapter>(
        &mut self,
        probe: &JoinRun,
        adapter: &mut A,
    ) -> Result<AdmittedHashJoinControl> {
        let mut reader = self.reader(probe)?;
        let mut tracker = self.replay_tracker();
        while let Some(record) = self.read(&mut reader, &mut tracker, adapter)? {
            let control = self.probe_table(record.hash, &record.binding, adapter)?;
            drop(record);
            tracker.reset();
            if control == AdmittedHashJoinControl::Stop {
                return Ok(control);
            }
        }
        Ok(AdmittedHashJoinControl::Continue)
    }

    fn split<A: AdmittedHashJoinAdapter>(
        &mut self,
        run: JoinRun,
        bit: u32,
        adapter: &mut A,
    ) -> Result<[JoinRun; 2]> {
        let mut reader = self.reader(&run)?;
        let mut writers = [self.writer(run.side)?, self.writer(run.side)?];
        let mut tracker = self.replay_tracker();
        while let Some(record) = self.read(&mut reader, &mut tracker, adapter)? {
            writers[((record.hash >> bit) & 1) as usize].write(
                record.hash,
                &record.binding,
                self,
            )?;
            drop(record);
            tracker.reset();
        }
        let [left, right] = writers;
        Ok([left.finish()?, right.finish()?])
    }

    fn probe_hot<A: AdmittedHashJoinAdapter>(
        &mut self,
        build: &JoinRun,
        probe: &JoinRun,
        adapter: &mut A,
    ) -> Result<AdmittedHashJoinControl> {
        let mut probe_reader = self.reader(probe)?;
        let mut probe_tracker = self.replay_tracker();
        while let Some(probe_record) = self.read(&mut probe_reader, &mut probe_tracker, adapter)? {
            let mut matched = false;
            let mut build_reader = self.reader(build)?;
            let mut build_tracker = self.replay_tracker();
            while let Some(build_record) =
                self.read(&mut build_reader, &mut build_tracker, adapter)?
            {
                if !self.can_insert(&build_record.binding) {
                    if self.table.is_empty() {
                        return Err(HawDBError::Execution(format!(
                            "{} build row exceeds its admitted table budget",
                            self.operator
                        )));
                    }
                    let (control, accepted) =
                        self.match_table(probe_record.hash, &probe_record.binding, adapter)?;
                    matched |= accepted;
                    self.clear();
                    if control == AdmittedHashJoinControl::Stop {
                        return Ok(control);
                    }
                }
                self.insert(build_record.hash, build_record.binding)?;
                build_tracker.reset();
            }
            if !self.table.is_empty() {
                let (control, accepted) =
                    self.match_table(probe_record.hash, &probe_record.binding, adapter)?;
                matched |= accepted;
                self.clear();
                if control == AdmittedHashJoinControl::Stop {
                    return Ok(control);
                }
            }
            if !matched {
                let control = adapter.visit_unmatched(&probe_record.binding)?;
                if control == AdmittedHashJoinControl::Stop {
                    return Ok(control);
                }
            }
            drop(probe_record);
            probe_tracker.reset();
        }
        Ok(AdmittedHashJoinControl::Continue)
    }

    fn partition<A: AdmittedHashJoinAdapter>(
        &mut self,
        build: JoinRun,
        probe: JoinRun,
        adapter: &mut A,
    ) -> Result<AdmittedHashJoinControl> {
        if probe.rows == 0 {
            return Ok(AdmittedHashJoinControl::Continue);
        }
        if build.rows == 0 {
            return self.probe_run(&probe, adapter);
        }
        let mut reader = self.reader(&build)?;
        let mut replay = self.replay_tracker();
        while let Some(record) = self.read(&mut reader, &mut replay, adapter)? {
            if !self.can_insert(&record.binding) {
                if self.table.is_empty() {
                    return Err(HawDBError::Execution(format!(
                        "{} build row exceeds its admitted table budget",
                        self.operator
                    )));
                }
                let differing_bits = build.hash_or ^ build.hash_and;
                if differing_bits != 0 {
                    // Every chosen bit varies in this build run and is uniform
                    // in each child. At most 64 successful split levels exist.
                    drop(record);
                    replay.reset();
                    drop(reader);
                    self.clear();
                    self.work.repartitions = self.work.repartitions.saturating_add(1);
                    let bit = differing_bits.trailing_zeros();
                    let [build_left, build_right] = self.split(build, bit, adapter)?;
                    let [probe_left, probe_right] = self.split(probe, bit, adapter)?;
                    if self.partition(build_left, probe_left, adapter)?
                        == AdmittedHashJoinControl::Stop
                    {
                        return Ok(AdmittedHashJoinControl::Stop);
                    }
                    return self.partition(build_right, probe_right, adapter);
                }
                if adapter.requires_complete_probe_match() {
                    drop(record);
                    replay.reset();
                    drop(reader);
                    self.clear();
                    return self.probe_hot(&build, &probe, adapter);
                }
                if self.probe_run(&probe, adapter)? == AdmittedHashJoinControl::Stop {
                    return Ok(AdmittedHashJoinControl::Stop);
                }
                self.clear();
            }
            self.insert(record.hash, record.binding)?;
            replay.reset();
        }
        drop(reader);
        let control = self.probe_run(&probe, adapter)?;
        self.clear();
        Ok(control)
    }
}

impl JoinWriter {
    fn write(
        &mut self,
        hash: u64,
        binding: &Binding,
        state: &mut AdmittedHashJoin<'_>,
    ) -> Result<()> {
        runtime_checkpoint(state.task_context)?;
        self.writer.write(hash, binding, &state.spill)?;
        self.run.hash_or |= hash;
        self.run.hash_and &= hash;
        self.run.rows = self.run.rows.saturating_add(1);
        state.work.spilled_rows = state.work.spilled_rows.saturating_add(1);
        Ok(())
    }

    fn finish(self) -> Result<JoinRun> {
        self.writer.finish()?;
        Ok(self.run)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::BTreeMap;

    struct EqualityAdapter {
        matches: Vec<i64>,
    }

    impl EqualityAdapter {
        fn value(binding: &Binding) -> Result<i64> {
            match binding.values.get("key") {
                Some(hawdb_core::Value::Int(value)) => Ok(*value),
                _ => Err(HawDBError::StorageIntegrity(
                    "test hash-join record has no integer key".to_string(),
                )),
            }
        }

        fn binding(value: i64, padding: usize) -> Binding {
            Binding {
                values: BTreeMap::from([
                    ("key".to_string(), hawdb_core::Value::Int(value)),
                    (
                        "padding".to_string(),
                        hawdb_core::Value::String("x".repeat(padding)),
                    ),
                ]),
                nodes: BTreeMap::new().into(),
                relationships: BTreeMap::new().into(),
            }
        }
    }

    impl AdmittedHashJoinAdapter for EqualityAdapter {
        fn validate_spill_record(
            &mut self,
            _side: AdmittedHashJoinSide,
            hash: u64,
            binding: &Binding,
        ) -> Result<()> {
            if hash != Self::value(binding)? as u64 {
                return Err(HawDBError::StorageIntegrity(
                    "test hash-join record has an inconsistent hash".to_string(),
                ));
            }
            Ok(())
        }

        fn visit_candidate(
            &mut self,
            probe: &Binding,
            build: &Binding,
        ) -> Result<AdmittedHashJoinCandidate> {
            let probe = Self::value(probe)?;
            if probe != Self::value(build)? {
                return Ok(AdmittedHashJoinCandidate::rejected());
            }
            self.matches.push(probe);
            Ok(AdmittedHashJoinCandidate::matched(
                AdmittedHashJoinControl::Continue,
            ))
        }
    }

    fn spill_memory(name: &str) -> ExecutionMemoryConfig {
        spill_memory_with_blocking_budget(name, 128 * 1024)
    }

    fn spill_memory_with_blocking_budget(
        name: &str,
        blocking_operator_bytes: usize,
    ) -> ExecutionMemoryConfig {
        ExecutionMemoryConfig {
            blocking_operator_bytes: NonZeroUsize::new(blocking_operator_bytes)
                .expect("non-zero budget"),
            max_spill_bytes: std::num::NonZeroU64::new(2 * 1024 * 1024)
                .expect("non-zero spill budget"),
            max_spill_runs: NonZeroUsize::new(16).expect("non-zero spill run budget"),
            min_spill_free_bytes: std::num::NonZeroU64::MIN,
            spill_directory: std::env::temp_dir().join(format!(
                "hawdb-admitted-hash-join-{name}-{}-{}",
                std::process::id(),
                std::time::SystemTime::now()
                    .duration_since(std::time::UNIX_EPOCH)
                    .expect("system clock")
                    .as_nanos()
            )),
            ..ExecutionMemoryConfig::default()
        }
    }

    #[test]
    fn memory_layout_scales_spill_buffers_inside_the_state_budget() {
        let layout = AdmittedHashJoinMemoryLayout::new(
            NonZeroUsize::new(40 * 1024).expect("non-zero blocking budget"),
        );

        assert_eq!(layout.staging_budget.get(), 10 * 1024);
        assert_eq!(layout.state_budget.get(), 30 * 1024);
        assert_eq!(layout.table_budget.get(), 20 * 1024);
        assert_eq!(layout.spill_io_buffer_bytes.get(), 2_560);
        assert!(layout.spill_io_buffer_bytes.get().saturating_mul(3) < layout.state_budget.get());
    }

    #[test]
    fn equal_hash_candidates_still_require_adapter_equality() {
        let memory = ExecutionMemoryConfig::default();
        let ledger = QueryMemoryLedger::new(memory.query_memory_bytes);
        let mut join = AdmittedHashJoin::new("test", &memory, &ledger, None);
        let mut adapter = EqualityAdapter {
            matches: Vec::new(),
        };
        for value in [1, 2] {
            join.push_build(AdmittedHashJoinRecord {
                hash: 0,
                binding: EqualityAdapter::binding(value, 0),
            })
            .expect("admit build record");
        }
        join.finish_build().expect("finish build");
        for value in [1, 2, 3] {
            join.push_probe(
                AdmittedHashJoinRecord {
                    hash: 0,
                    binding: EqualityAdapter::binding(value, 0),
                },
                &mut adapter,
            )
            .expect("probe equal-hash records");
        }
        join.finish(&mut adapter).expect("finish in-memory join");
        assert_eq!(adapter.matches, [1, 2]);
        assert_eq!(join.work().candidate_rows, 6);
        drop(join);
        assert_eq!(ledger.snapshot().used_bytes, 0);
    }

    #[test]
    fn pressure_during_probe_releases_build_state_without_replaying_prior_outputs() {
        use std::sync::{
            atomic::{AtomicU64, Ordering},
            Arc,
        };
        #[derive(Debug)]
        struct Target(AtomicU64);
        impl hawdb_core::RuntimeMemoryTarget for Target {
            fn target_bytes(&self, hard: u64) -> u64 {
                self.0.load(Ordering::Relaxed).min(hard)
            }
        }
        let target = Arc::new(Target(AtomicU64::new(u64::MAX)));
        let task = RuntimeTaskContext::default().with_memory_target(target.clone());
        let memory = spill_memory("probe-pressure");
        let ledger = QueryMemoryLedger::new(memory.query_memory_bytes);
        let mut join = AdmittedHashJoin::new("pressure join", &memory, &ledger, Some(&task));
        for value in 0..32 {
            join.push_build(AdmittedHashJoinRecord {
                hash: value as u64,
                binding: EqualityAdapter::binding(value, 1024),
            })
            .unwrap();
        }
        join.finish_build().unwrap();
        assert!(join.build_run.is_none());
        assert!(join.tracker.used_bytes > 16 * 1024);
        let mut adapter = EqualityAdapter {
            matches: Vec::new(),
        };
        join.push_probe(
            AdmittedHashJoinRecord {
                hash: 0,
                binding: EqualityAdapter::binding(0, 0),
            },
            &mut adapter,
        )
        .unwrap();
        assert_eq!(adapter.matches, [0]);
        target.0.store(0, Ordering::Relaxed);
        // Include nonmatching probes so feedback refreshes without build growth.
        for value in 1..96 {
            join.push_probe(
                AdmittedHashJoinRecord {
                    hash: value as u64,
                    binding: EqualityAdapter::binding(value, 0),
                },
                &mut adapter,
            )
            .unwrap();
        }
        assert!(join.build_run.is_some());
        assert_eq!(join.tracker.used_bytes, 0);
        join.finish(&mut adapter).unwrap();
        adapter.matches.sort();
        assert_eq!(adapter.matches, (0..32).collect::<Vec<_>>());
        drop(join);
        assert_eq!(ledger.snapshot().used_bytes, 0);
        assert_eq!(memory.spill_pool_snapshot().unwrap().active_runs, 0);
        std::fs::remove_dir_all(memory.spill_directory).unwrap();
    }

    #[test]
    fn replay_rejects_an_inconsistent_recorded_hash_and_releases_leases() {
        let memory = spill_memory("inconsistent-hash");
        let ledger = QueryMemoryLedger::new(memory.query_memory_bytes);
        let mut join = AdmittedHashJoin::new("test", &memory, &ledger, None);
        let mut adapter = EqualityAdapter {
            matches: Vec::new(),
        };
        for value in 0..16 {
            join.push_build(AdmittedHashJoinRecord {
                hash: if value == 0 { 1 } else { value as u64 },
                binding: EqualityAdapter::binding(value, 8 * 1024),
            })
            .expect("admit spill-backed build record");
        }
        join.finish_build().expect("finish spill-backed build");
        join.push_probe(
            AdmittedHashJoinRecord {
                hash: 1,
                binding: EqualityAdapter::binding(1, 0),
            },
            &mut adapter,
        )
        .expect("admit spill-backed probe record");
        let error = join
            .finish(&mut adapter)
            .expect_err("replay must validate the recorded hash");
        assert!(matches!(error, HawDBError::StorageIntegrity(_)));
        drop(join);
        assert_eq!(ledger.snapshot().used_bytes, 0);
        std::fs::remove_dir_all(&memory.spill_directory)
            .expect("remove inconsistent-hash spill fixture");
    }

    #[test]
    fn constrained_hot_partition_preflights_live_io_against_table_capacity() {
        let memory = spill_memory_with_blocking_budget("constrained-hot-partition", 40 * 1024);
        let ledger = QueryMemoryLedger::new(memory.query_memory_bytes);
        let mut join = AdmittedHashJoin::new("test", &memory, &ledger, None);
        let mut adapter = EqualityAdapter {
            matches: Vec::new(),
        };

        for _ in 0..64 {
            join.push_build(AdmittedHashJoinRecord {
                hash: 0,
                binding: EqualityAdapter::binding(0, 1_024),
            })
            .expect("admit constrained spill-backed build record");
        }
        join.finish_build().expect("finish constrained build");
        for _ in 0..64 {
            join.push_probe(
                AdmittedHashJoinRecord {
                    hash: 0,
                    binding: EqualityAdapter::binding(0, 0),
                },
                &mut adapter,
            )
            .expect("admit constrained spill-backed probe record");
        }
        join.finish(&mut adapter)
            .expect("complete constrained hot partition");

        assert_eq!(adapter.matches.len(), 64 * 64);
        assert!(adapter.matches.iter().all(|value| *value == 0));
        assert!(join.report().spilled_rows > 0);
        drop(join);
        assert_eq!(ledger.snapshot().used_bytes, 0);
        std::fs::remove_dir_all(&memory.spill_directory)
            .expect("remove constrained hot-partition fixture");
    }
    #[test]
    fn elastic_join_insert_preserves_shared_pool_refusal_after_capacity_race() {
        use hawdb_qos::unstable::{ElasticMemoryPolicy, ElasticMemoryPool};
        let nz = |bytes| std::num::NonZeroU64::new(bytes).unwrap();
        let pool = ElasticMemoryPool::new(nz(65536), nz(1), NonZeroUsize::new(2).unwrap()).unwrap();
        let admit = |floor, hard| {
            pool.request(ElasticMemoryPolicy::new(nz(floor), nz(floor), nz(hard)).unwrap())
                .unwrap()
                .try_admit()
                .unwrap()
                .unwrap()
        };
        let owner = admit(1, 65536);
        let task = owner
            .bind_task_context(RuntimeTaskContext::default())
            .unwrap();
        let memory = ExecutionMemoryConfig::default();
        let ledger = QueryMemoryLedger::for_query(&memory, Some(&task)).unwrap();
        let mut join = AdmittedHashJoin::new("competing", &memory, &ledger, Some(&task));
        let row = || EqualityAdapter::binding(7, 128);
        assert!(join.can_insert(&row()));
        // Another query takes the remaining capacity after the advisory check.
        let other = admit(65535, 65535);
        let error = join.insert(7, row()).unwrap_err();
        let HawDBError::ResourceBudgetExceeded(refusal) = error else {
            panic!("lost structured refusal: {error}");
        };
        assert_eq!(refusal.scope, hawdb_core::ResourceBudgetScope::SharedPool);
        assert!(refusal.retryable);
        assert!(refusal.requested > refusal.budget - refusal.used);
        assert_eq!(join.table.len(), 0);
        drop(other);
        join.insert(7, row()).unwrap();
        assert_eq!(join.table.len(), 1);
        drop((join, owner));
        assert_eq!(pool.snapshot().granted_bytes, 0);
    }

    #[test]
    fn elastic_build_groups_only_prepaid_rows_and_preserves_scalar_accounting() {
        use hawdb_qos::unstable::{ElasticMemoryPolicy, ElasticMemoryPool};
        let nz = |bytes| std::num::NonZeroU64::new(bytes).unwrap();
        let mut reference = None;
        for quantum in [1, 65536] {
            let pool = ElasticMemoryPool::new(nz(1 << 20), nz(quantum), NonZeroUsize::MIN).unwrap();
            let owner = pool
                .request(ElasticMemoryPolicy::new(nz(1), nz(1), nz(1 << 20)).unwrap())
                .unwrap()
                .try_admit()
                .unwrap()
                .unwrap();
            let task = owner
                .bind_task_context(RuntimeTaskContext::default())
                .unwrap();
            let memory = ExecutionMemoryConfig::default();
            let ledger = QueryMemoryLedger::for_query(&memory, Some(&task)).unwrap();
            let mut join = AdmittedHashJoin::new("grouped", &memory, &ledger, Some(&task));
            let rows = (0..130)
                .map(|i| EqualityAdapter::binding(i % 5, i as usize % 19))
                .collect();
            let grouped = join
                .push_build_batch(rows, |row| {
                    let value = EqualityAdapter::value(row).unwrap();
                    (value != 3).then_some(0)
                })
                .unwrap();
            if quantum == 1 {
                assert_eq!(grouped, 0);
            } else {
                assert!(grouped > 64, "only {grouped} grouped rows");
            }
            let snapshot = ledger.snapshot();
            let charges = (
                snapshot.used_bytes,
                snapshot.peak_bytes,
                join.tracker.used_bytes,
            );
            assert_eq!(charges, *reference.get_or_insert(charges));
            assert_eq!(join.table.len(), 104);
            join.finish_build().unwrap();
            let mut adapter = EqualityAdapter {
                matches: Vec::new(),
            };
            for value in 0..5 {
                join.push_probe(
                    AdmittedHashJoinRecord {
                        hash: 0,
                        binding: EqualityAdapter::binding(value, 0),
                    },
                    &mut adapter,
                )
                .unwrap();
            }
            join.finish(&mut adapter).unwrap();
            assert_eq!(
                adapter.matches,
                [0, 1, 2, 4]
                    .into_iter()
                    .flat_map(|value| std::iter::repeat_n(value, 26))
                    .collect::<Vec<_>>()
            );
            drop(join);
            assert_eq!(ledger.snapshot().used_bytes, 0);
            assert_eq!(owner.snapshot().used_bytes, 0);
            drop(owner);
            assert_eq!(pool.snapshot().granted_bytes, 0);
        }
    }

    #[test]
    fn elastic_join_replay_preserves_hot_and_partitioned_results_under_contention() {
        use hawdb_qos::unstable::{ElasticMemoryPolicy, ElasticMemoryPool};
        let n = |bytes| std::num::NonZeroU64::new(bytes).unwrap();
        for hot in [false, true] {
            for (elastic, grouped) in [(false, false), (true, false), (true, true)] {
                let quantum = if grouped { 16 * 1024 } else { 64 };
                let pool = ElasticMemoryPool::new(
                    n(256 * 1024),
                    n(quantum),
                    NonZeroUsize::new(4).unwrap(),
                )
                .unwrap();
                let owner = pool
                    .request(ElasticMemoryPolicy::new(n(64), n(64), n(128 * 1024)).unwrap())
                    .unwrap()
                    .try_admit()
                    .unwrap()
                    .unwrap();
                let other = pool
                    .request(
                        ElasticMemoryPolicy::new(n(128 * 1024), n(128 * 1024), n(128 * 1024))
                            .unwrap(),
                    )
                    .unwrap()
                    .try_admit()
                    .unwrap()
                    .unwrap();
                let task = owner
                    .bind_task_context(RuntimeTaskContext::default())
                    .unwrap();
                let mut memory = spill_memory_with_blocking_budget("elastic-replay", 40 * 1024);
                memory.max_spill_runs = NonZeroUsize::new(128).unwrap();
                let context = elastic.then_some(&task);
                let ledger = QueryMemoryLedger::for_query(&memory, context).unwrap();
                let mut join = AdmittedHashJoin::new("elastic join", &memory, &ledger, context);
                let mut adapter = EqualityAdapter {
                    matches: Vec::new(),
                };
                let rows = (0..64)
                    .map(|index| EqualityAdapter::binding(if hot { 0 } else { index }, 1024));
                let hash_key = |row: &Binding| EqualityAdapter::value(row).unwrap() as u64;
                if grouped {
                    assert!(
                        join.push_build_batch(rows.collect(), |row| Some(hash_key(row)))
                            .unwrap()
                            > 0
                    );
                } else {
                    for binding in rows {
                        join.push_build(AdmittedHashJoinRecord {
                            hash: hash_key(&binding),
                            binding,
                        })
                        .unwrap();
                    }
                }
                join.finish_build().unwrap();
                for index in 0..64 {
                    let value = if hot { 0 } else { index };
                    join.push_probe(
                        AdmittedHashJoinRecord {
                            hash: value as u64,
                            binding: EqualityAdapter::binding(value, 0),
                        },
                        &mut adapter,
                    )
                    .unwrap();
                }
                join.finish(&mut adapter).unwrap();
                adapter.matches.sort_unstable();
                assert_eq!(
                    adapter.matches,
                    if hot {
                        vec![0; 64 * 64]
                    } else {
                        (0..64).collect::<Vec<_>>()
                    }
                );
                assert!(join.report().spilled_rows > 0);
                assert!(owner.snapshot().peak_bytes <= 128 * 1024);
                drop(join);
                assert_eq!(ledger.snapshot().used_bytes, 0);
                assert_eq!(owner.snapshot().used_bytes, 0);
                assert_eq!(memory.spill_pool_snapshot().unwrap().active_runs, 0);
                drop((owner, other));
                assert_eq!(pool.snapshot().granted_bytes, 0);
                std::fs::remove_dir_all(&memory.spill_directory).unwrap();
            }
        }
    }
}
