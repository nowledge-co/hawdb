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

//! Partitioned initial and incremental content, installed by one complete selector.

use super::*;
use crate::build_control::json;
use crate::out_of_core::{
    SearchOutOfCoreManifestBody, SearchOutOfCoreManifestEnvelope, SearchOutOfCoreSegmentManifest,
    MAX_OUT_OF_CORE_MANIFEST_BYTES, OUT_OF_CORE_FORMAT, OUT_OF_CORE_MANIFEST_FILE,
};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Condvar, Mutex};

mod install;
mod update;

/// Minimum `max_content_artifact_bytes` threshold for upfront payload-based
/// pre-sizing. Below 1 MiB (e.g. tight unit-test limits), ranges use exact
/// `max_content_documents` + bisect fallback so small-corpus splits stay exact.
const PRESIZE_MIN_ARTIFACT_BYTES: u64 = 1024 * 1024;
/// Extra per-worker non-lexical buffer allowance (workspace regex/scratch +
/// segment/vector staging buffers) used only to cap concurrent workers when
/// `BuildMemory` has a finite host reservation.
const WORKER_BUFFER_OVERHEAD_BYTES: usize = 2 * 1024 * 1024;
/// Per-partition headroom left un-sliced in the parent `BuildMemory` ledger
/// while worker sub-ledgers are active, covering retained owned filename
/// strings in `SearchOutOfCoreSegmentManifest` (~400 B) plus dynamic split
/// bookkeeping cushion.
const PARTITION_BOOKKEEPING_HEADROOM_BYTES: usize = 1024;

#[derive(Clone, Copy)]
struct Range {
    start: u64,
    end: u64,
    documents: usize,
    doc_start: u64,
}

#[derive(Clone, Copy)]
struct PartitionTask {
    range: Range,
    generation: u64,
}

struct BuiltPartition {
    doc_start: u64,
    segment: SearchOutOfCoreSegmentManifest,
    content_bytes: u64,
    vector_document_count: usize,
    logical_document_bytes: u64,
    peak_segment_document_count: usize,
    peak_segment_encoded_bytes: u64,
    descriptor_working_bytes: u64,
    descriptor_bytes: u64,
    document_payload_bytes: u64,
    metadata_payload_bytes: u64,
    vector_payload_bytes: u64,
    lexical_artifact_bytes: u64,
    lexical_manifest_bytes: u64,
    rabitq_artifact_bytes: u64,
    rabitq_source_digest: Option<u64>,
    rabitq_peak_build_working_bytes: usize,
    cleanup_pending_stages: usize,
}

enum PartitionOutcome {
    Built(Box<BuiltPartition>),
    NeedsSplit,
}

fn segment_manifest_heap_bytes(segment: &SearchOutOfCoreSegmentManifest) -> Result<usize> {
    let mut bytes = 0usize;
    for name in [
        &segment.descriptor_file,
        &segment.payload_file,
        &segment.metadata_payload_file,
        &segment.vector_payload_file,
        &segment.layout_file,
        &segment.lexical_manifest_file,
    ] {
        bytes = checked_add(bytes, name.capacity())?;
    }
    if let Some(rabitq) = &segment.rabitq_artifact_file {
        bytes = checked_add(bytes, rabitq.capacity())?;
    }
    Ok(bytes)
}

struct PendingTasks {
    // Drop owned tasks BEFORE releasing their parent-ledger lease.
    tasks: Vec<PartitionTask>,
    lease: QueryMemoryLease,
}

struct CompletedPartitions {
    // Drop owned partition records and strings BEFORE releasing their leases.
    partitions: Vec<BuiltPartition>,
    slots_lease: QueryMemoryLease,
    strings_lease: QueryMemoryLease,
}

struct WorkQueue {
    // Drop owned vectors BEFORE releasing their parent-ledger leases.
    pending: Vec<PartitionTask>,
    completed: Vec<BuiltPartition>,
    error: Option<HawDBError>,
    in_flight: usize,
    pending_lease: QueryMemoryLease,
    completed_slots_lease: QueryMemoryLease,
    completed_strings_lease: QueryMemoryLease,
}

struct ParallelCoordinator {
    queue: Mutex<WorkQueue>,
    available: Condvar,
    failed: AtomicBool,
    next_generation: AtomicU64,
    running_content_bytes: AtomicU64,
}

impl ParallelCoordinator {
    fn new(mut pending: PendingTasks, next_gen: u64, parent_memory: &BuildMemory) -> Result<Self> {
        let initial_count = pending.tasks.len();
        // Reverse in place (zero allocation) so `Vec::pop` drains partitions
        // in deterministic source order while using `build_memory::grow_slots`.
        pending.tasks.reverse();
        let mut completed_slots_lease = parent_memory.retained.reserve(0)?;
        let mut completed = Vec::new();
        crate::build_memory::reserve_capacity(
            &mut completed,
            initial_count,
            &mut completed_slots_lease,
        )?;
        let completed_strings_lease = parent_memory.retained.reserve(0)?;
        let PendingTasks {
            tasks: pending_tasks,
            lease: pending_lease,
        } = pending;
        Ok(Self {
            queue: Mutex::new(WorkQueue {
                in_flight: initial_count,
                pending: pending_tasks,
                completed,
                error: None,
                pending_lease,
                completed_slots_lease,
                completed_strings_lease,
            }),
            available: Condvar::new(),
            failed: AtomicBool::new(false),
            next_generation: AtomicU64::new(next_gen),
            running_content_bytes: AtomicU64::new(0),
        })
    }

    fn allocate_generation(&self) -> Result<u64> {
        let allocated = self
            .next_generation
            .try_update(Ordering::Relaxed, Ordering::Relaxed, |current| {
                current.checked_add(1)
            })
            .map_err(|_| HawDBError::Storage("initial generation overflow".into()))?;
        Ok(allocated)
    }

    fn pop_next(&self) -> Option<PartitionTask> {
        let mut queue = self
            .queue
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        loop {
            if self.failed.load(Ordering::Acquire) {
                return None;
            }
            if let Some(task) = queue.pending.pop() {
                return Some(task);
            }
            if queue.in_flight == 0 {
                return None;
            }
            queue = self
                .available
                .wait(queue)
                .unwrap_or_else(|poisoned| poisoned.into_inner());
        }
    }

    fn record_built(&self, built: BuiltPartition) -> bool {
        let mut queue = self
            .queue
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let WorkQueue {
            completed,
            completed_slots_lease,
            completed_strings_lease,
            in_flight,
            error: queue_error,
            ..
        } = &mut *queue;
        let admission = (|| {
            let string_bytes = segment_manifest_heap_bytes(&built.segment)?;
            completed_strings_lease.grow(string_bytes)?;
            if let Err(err) = crate::build_memory::grow_slots(completed, completed_slots_lease) {
                completed_strings_lease.shrink(string_bytes);
                return Err(err);
            }
            Ok(())
        })();
        if let Err(err) = admission {
            drop(built);
            self.failed.store(true, Ordering::Release);
            if queue_error.is_none() {
                *queue_error = Some(err);
            }
            *in_flight = in_flight.saturating_sub(1);
            self.available.notify_all();
            return false;
        }
        completed.push(built);
        *in_flight = in_flight.saturating_sub(1);
        if *in_flight == 0 {
            self.available.notify_all();
        }
        true
    }

    fn enqueue_split(&self, left: PartitionTask, right: PartitionTask) -> bool {
        let mut queue = self
            .queue
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let WorkQueue {
            pending,
            pending_lease,
            in_flight,
            error: queue_error,
            ..
        } = &mut *queue;
        let admission = (|| {
            let needed = checked_add(pending.len(), 2)?;
            if needed > pending.capacity() {
                let next_capacity = checked_mul(pending.capacity().max(2), 2)?.max(needed);
                crate::build_memory::reserve_capacity(pending, next_capacity, pending_lease)?;
            }
            Ok(())
        })();
        if let Err(err) = admission {
            self.failed.store(true, Ordering::Release);
            if queue_error.is_none() {
                *queue_error = Some(err);
            }
            *in_flight = in_flight.saturating_sub(1);
            self.available.notify_all();
            return false;
        }
        // Replace one in-flight task with two pending child tasks (net +1).
        // Push `right` first so `Vec::pop` visits `left` before `right`.
        pending.push(right);
        pending.push(left);
        *in_flight = in_flight.saturating_add(1);
        self.available.notify_all();
        true
    }

    fn record_error(&self, error: HawDBError) {
        self.failed.store(true, Ordering::Release);
        let mut queue = self
            .queue
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if queue.error.is_none() {
            queue.error = Some(error);
        }
        queue.in_flight = queue.in_flight.saturating_sub(1);
        self.available.notify_all();
    }

    fn record_panic(&self) {
        self.failed.store(true, Ordering::Release);
        let mut queue = self
            .queue
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        queue.in_flight = queue.in_flight.saturating_sub(1);
        self.available.notify_all();
    }

    fn into_completed(self) -> Result<CompletedPartitions> {
        let WorkQueue {
            pending,
            completed,
            error,
            in_flight: _,
            pending_lease,
            completed_slots_lease,
            completed_strings_lease,
        } = self
            .queue
            .into_inner()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        // Release the pending queue allocation before releasing its lease and
        // before manifest assembly reserves `segments`.
        drop(pending);
        drop(pending_lease);
        if let Some(error) = error {
            drop(completed);
            drop(completed_slots_lease);
            drop(completed_strings_lease);
            return Err(error);
        }
        Ok(CompletedPartitions {
            partitions: completed,
            slots_lease: completed_slots_lease,
            strings_lease: completed_strings_lease,
        })
    }
}

fn estimated_record_artifact_bytes(
    record: &spool::SpoolRecord,
    quantization: crate::out_of_core::SearchVectorQuantizationMode,
) -> u64 {
    let raw_vector_bytes = record
        .header
        .embedding
        .as_ref()
        .map_or(0u64, |embedding| (embedding.len() as u64).saturating_mul(4));
    let vector_estimate = match quantization {
        crate::out_of_core::SearchVectorQuantizationMode::Float32 => raw_vector_bytes,
        crate::out_of_core::SearchVectorQuantizationMode::Float16DiskAnnRaBitQ => {
            raw_vector_bytes / 2
        }
        crate::out_of_core::SearchVectorQuantizationMode::RaBitQ4BitOnly => raw_vector_bytes / 8,
    };
    // Conservative lower bound: raw text + lexical + descriptors typically
    // exceed half the raw body length even after zstd compression, so this
    // avoids over-fragmenting normal 8,192-doc segments while preventing
    // throw-away builds on genuinely oversized (>2x target) partitions.
    vector_estimate.saturating_add(record.body_bytes / 2)
}

fn collect_tasks(
    writer: &SearchOutOfCoreGenerationWriter,
    source: &SpoolSource,
    base_generation: u64,
) -> Result<(PendingTasks, u64)> {
    let mut cursor = source.cursor(&writer.task_context)?;
    let max_docs = writer.options.max_content_documents.get();
    let max_artifact_bytes = writer.options.max_content_artifact_bytes.get();
    let presize = max_artifact_bytes >= PRESIZE_MIN_ARTIFACT_BYTES;
    let quantization = writer.options.vector_quantization;
    let mut pending = PendingTasks {
        tasks: Vec::new(),
        lease: writer.memory.retained.reserve(0)?,
    };
    let mut next_gen = base_generation;
    let mut range_start = cursor.position();
    let mut doc_start = 0u64;
    let mut documents = 0usize;
    let mut estimated_bytes = 0u64;

    let mut push_range = |range: Range| -> Result<()> {
        let generation = next_gen;
        next_gen = next_gen
            .checked_add(1)
            .ok_or_else(|| HawDBError::Storage("initial generation overflow".into()))?;
        crate::build_memory::grow_slots(&mut pending.tasks, &mut pending.lease)?;
        pending.tasks.push(PartitionTask { range, generation });
        Ok(())
    };

    loop {
        let record_start = cursor.position();
        let Some(record) = cursor.next()? else {
            break;
        };
        let doc_estimate = if presize {
            estimated_record_artifact_bytes(&record, quantization)
        } else {
            0
        };
        drop(record);
        if presize
            && documents > 0
            && estimated_bytes.saturating_add(doc_estimate) > max_artifact_bytes
        {
            push_range(Range {
                start: range_start,
                end: record_start,
                documents,
                doc_start,
            })?;
            doc_start = doc_start.saturating_add(documents as u64);
            range_start = record_start;
            documents = 1;
            estimated_bytes = doc_estimate;
        } else {
            documents += 1;
            estimated_bytes = estimated_bytes.saturating_add(doc_estimate);
        }
        if documents == max_docs {
            let end = cursor.position();
            push_range(Range {
                start: range_start,
                end,
                documents,
                doc_start,
            })?;
            doc_start = doc_start.saturating_add(documents as u64);
            range_start = end;
            documents = 0;
            estimated_bytes = 0;
        }
    }
    if documents > 0 {
        push_range(Range {
            start: range_start,
            end: cursor.position(),
            documents,
            doc_start,
        })?;
    }
    Ok((pending, next_gen))
}

fn effective_worker_count(
    writer: &SearchOutOfCoreGenerationWriter,
    partition_count: usize,
    bookkeeping_headroom: usize,
) -> usize {
    let admitted = writer.task_context.admitted_parallelism().get();
    if admitted <= 1 || partition_count <= 1 {
        return 1;
    }
    let snapshot = writer.memory.ledger.snapshot();
    let available = snapshot
        .budget_bytes
        .saturating_sub(snapshot.used_bytes)
        .saturating_sub(bookkeeping_headroom);
    let lexical_bytes =
        usize::try_from(writer.options.lexical_build_memory_bytes.get()).unwrap_or(usize::MAX);
    let per_worker = lexical_bytes
        .saturating_add(crate::analyzer_workspace::WORKER_STACK_BYTES)
        .saturating_add(WORKER_BUFFER_OVERHEAD_BYTES)
        .max(1);
    let memory_cap = (available / per_worker).max(1);
    admitted.min(partition_count).min(memory_cap).max(1)
}

pub(super) fn prepare(
    writer: &SearchOutOfCoreGenerationWriter,
    generation: u64,
) -> Result<SearchOutOfCoreGenerationBuildReport> {
    // The real root is not locked during partition construction. Every
    // partition writes uniquely named artifacts into this writer's private
    // stage directory and builds inside its own sibling stage directory, so
    // disjoint ranges can build and preseal in parallel (#3079) before one
    // deterministic ordered manifest is assembled.
    let private =
        context_memory::OwnedPath::copy(&writer.stage.path, &writer.memory, &writer.task_context)?;
    let source = writer.input_source()?;
    let (pending, next_gen) = collect_tasks(writer, &source, generation)?;
    if pending.tasks.is_empty() {
        drop(pending);
        return Err(HawDBError::Storage("initial import has no content".into()));
    }
    let initial_count = pending.tasks.len();
    let coordinator = ParallelCoordinator::new(pending, next_gen, &writer.memory)?;
    let bookkeeping_headroom = initial_count.saturating_mul(PARTITION_BOOKKEEPING_HEADROOM_BYTES);
    let workers = effective_worker_count(writer, initial_count, bookkeeping_headroom);
    let worker_task = if workers > 1 {
        // Partition-level parallelism consumes the admitted CPU budget; keep
        // per-partition DiskANN builds single-threaded to avoid W * M
        // oversubscription while retaining cancellation, deadline, and I/O wave
        // controllers.
        writer
            .task_context
            .clone()
            .with_admitted_parallelism(NonZeroUsize::MIN)
    } else {
        writer.task_context.clone()
    };

    if workers == 1 {
        if writer.needs_chinese_analyzer {
            crate::analyzer_workspace::run(&writer.memory, &writer.task_context, |workspace| {
                let ctx = PartitionWorkerContext {
                    parent: writer,
                    private_root: &private,
                    source: &source,
                    worker_memory: &writer.memory,
                    worker_task: &worker_task,
                    workspace: Some(workspace),
                };
                drain_work_queue(&ctx, &coordinator)
            })?;
        } else {
            let ctx = PartitionWorkerContext {
                parent: writer,
                private_root: &private,
                source: &source,
                worker_memory: &writer.memory,
                worker_task: &worker_task,
                workspace: None,
            };
            drain_work_queue(&ctx, &coordinator)?;
        }
    } else {
        // Give each worker thread its own BuildMemory sub-ledger (backed by an
        // equal slice of the parent's remaining budget after reserving
        // bookkeeping headroom) so parallel partition builds avoid contending
        // on one global QueryMemoryLedger mutex (#3079).
        let snapshot = writer.memory.ledger.snapshot();
        let thread_pool_reserve = crate::analyzer_workspace::WORKER_STACK_BYTES
            .saturating_add(64 * 1024)
            .saturating_mul(workers);
        let available_for_workers = snapshot
            .budget_bytes
            .saturating_sub(snapshot.used_bytes)
            .saturating_sub(thread_pool_reserve)
            .saturating_sub(bookkeeping_headroom);
        let per_worker_budget = available_for_workers / workers;
        let mut worker_slice_leases_lease = writer.memory.retained.reserve(0)?;
        let mut worker_slice_leases = Vec::new();
        crate::build_memory::reserve_capacity(
            &mut worker_slice_leases,
            workers,
            &mut worker_slice_leases_lease,
        )?;
        let mut worker_memories_lease = writer.memory.retained.reserve(0)?;
        let mut worker_memories = Vec::new();
        crate::build_memory::reserve_capacity(
            &mut worker_memories,
            workers,
            &mut worker_memories_lease,
        )?;
        for _ in 0..workers {
            let (worker_memory, slice_lease) = writer.memory.fork_worker(per_worker_budget)?;
            worker_memories.push(worker_memory);
            if let Some(lease) = slice_lease {
                worker_slice_leases.push(lease);
            }
        }
        let _ = crate::analyzer_workspace::run_pool(
            &worker_memories,
            writer.needs_chinese_analyzer,
            &writer.memory,
            &writer.task_context,
            |worker_idx, workspace| {
                let ctx = PartitionWorkerContext {
                    parent: writer,
                    private_root: &private,
                    source: &source,
                    worker_memory: &worker_memories[worker_idx],
                    worker_task: &worker_task,
                    workspace,
                };
                drain_work_queue(&ctx, &coordinator)
            },
        )?;
        drop(worker_memories);
        drop(worker_memories_lease);
        drop(worker_slice_leases);
        drop(worker_slice_leases_lease);
    }

    drop(source);
    let completed = coordinator.into_completed()?;
    assemble_private_manifest(writer, &private, completed)
}

struct PartitionWorkerContext<'a> {
    parent: &'a SearchOutOfCoreGenerationWriter,
    private_root: &'a Path,
    source: &'a SpoolSource<'a>,
    worker_memory: &'a BuildMemory,
    worker_task: &'a RuntimeTaskContext,
    workspace: Option<&'a crate::analyzer_workspace::Workspace>,
}

struct InFlightGuard<'a> {
    coordinator: &'a ParallelCoordinator,
    settled: bool,
}

impl<'a> InFlightGuard<'a> {
    fn new(coordinator: &'a ParallelCoordinator) -> Self {
        Self {
            coordinator,
            settled: false,
        }
    }

    fn record_built(mut self, built: BuiltPartition) -> bool {
        self.settled = true;
        self.coordinator.record_built(built)
    }

    fn enqueue_split(mut self, left: PartitionTask, right: PartitionTask) -> bool {
        self.settled = true;
        self.coordinator.enqueue_split(left, right)
    }

    fn record_error(mut self, error: HawDBError) {
        self.settled = true;
        self.coordinator.record_error(error);
    }
}

impl Drop for InFlightGuard<'_> {
    fn drop(&mut self) {
        if !self.settled {
            self.coordinator.record_panic();
        }
    }
}

#[cfg(test)]
static PANIC_ON_PARTITION: Mutex<Option<(std::path::PathBuf, u64)>> = Mutex::new(None);

#[cfg(test)]
pub(super) struct PartitionPanicGuard;

#[cfg(test)]
impl Drop for PartitionPanicGuard {
    fn drop(&mut self) {
        *PANIC_ON_PARTITION
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner()) = None;
    }
}

#[cfg(test)]
pub(super) fn inject_partition_panic_at(
    root: std::path::PathBuf,
    doc_start: u64,
) -> PartitionPanicGuard {
    *PANIC_ON_PARTITION
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner()) = Some((root, doc_start));
    PartitionPanicGuard
}

fn drain_work_queue(
    ctx: &PartitionWorkerContext<'_>,
    coordinator: &ParallelCoordinator,
) -> Result<()> {
    while let Some(task) = coordinator.pop_next() {
        let guard = InFlightGuard::new(coordinator);
        if coordinator.failed.load(Ordering::Acquire) {
            drop(guard);
            break;
        }
        #[cfg(test)]
        {
            let should_panic = PANIC_ON_PARTITION
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner())
                .as_ref()
                .is_some_and(|(target_root, doc_start)| {
                    target_root.as_path() == ctx.parent.root.as_ref()
                        && *doc_start == task.range.doc_start
                });
            if should_panic {
                panic!(
                    "injected partition worker panic at doc_start={}",
                    task.range.doc_start
                );
            }
        }
        match build_partition(ctx, task, &coordinator.running_content_bytes) {
            Ok(PartitionOutcome::Built(built)) => {
                if !guard.record_built(*built) {
                    break;
                }
            }
            Ok(PartitionOutcome::NeedsSplit) => {
                match split_partition(ctx, task.range, coordinator) {
                    Ok((left, right)) => {
                        if !guard.enqueue_split(left, right) {
                            break;
                        }
                    }
                    Err(error) => {
                        guard.record_error(error);
                        break;
                    }
                }
            }
            Err(error) => {
                guard.record_error(error);
                break;
            }
        }
    }
    Ok(())
}

fn split_partition(
    ctx: &PartitionWorkerContext<'_>,
    range: Range,
    coordinator: &ParallelCoordinator,
) -> Result<(PartitionTask, PartitionTask)> {
    let left_documents = range.documents / 2;
    let mut cursor = ctx.source.range_cursor_with_memory(
        range.start,
        range.end,
        range.documents,
        ctx.worker_memory,
        ctx.worker_task,
    )?;
    for _ in 0..left_documents {
        cursor
            .next()?
            .ok_or_else(|| HawDBError::Storage("initial split source is incomplete".into()))?;
    }
    let middle = cursor.position();
    drop(cursor);
    let left_gen = coordinator.allocate_generation()?;
    let right_gen = coordinator.allocate_generation()?;
    Ok((
        PartitionTask {
            range: Range {
                start: range.start,
                end: middle,
                documents: left_documents,
                doc_start: range.doc_start,
            },
            generation: left_gen,
        },
        PartitionTask {
            range: Range {
                start: middle,
                end: range.end,
                documents: range.documents - left_documents,
                doc_start: range.doc_start.saturating_add(left_documents as u64),
            },
            generation: right_gen,
        },
    ))
}

fn build_partition(
    ctx: &PartitionWorkerContext<'_>,
    task: PartitionTask,
    running_content_bytes: &AtomicU64,
) -> Result<PartitionOutcome> {
    let parent = ctx.parent;
    let private_root = ctx.private_root;
    let source = ctx.source;
    let worker_memory = ctx.worker_memory;
    let worker_task = ctx.worker_task;
    let workspace = ctx.workspace;
    let range = task.range;
    let part_generation = task.generation;
    checkpoint(worker_task)?;
    let options = parent.options.try_clone(worker_memory, worker_task)?;
    let mut part = SearchOutOfCoreGenerationWriter::create_with_staging_root(
        private_root,
        Some(&parent.root),
        options,
        worker_task.clone(),
        worker_memory.clone(),
    )?;
    // Pre-publication failures must borrow the parent's still-active cleanup
    // wave rather than contend with that same operation for a second slot.
    part.stage.inherit_io_task(&parent.stage);
    part.lexical_term_policy = parent.lexical_term_policy;
    part.max_lexical_manifest_bytes = parent.max_lexical_manifest_bytes;
    part.embedding_dimension = parent.embedding_dimension;
    part.needs_chinese_analyzer = parent.needs_chinese_analyzer;
    let metadata_bytes = parent.metadata_fields.iter().try_fold(0, |bytes, field| {
        checked_add(bytes, checked_add(SET_ENTRY_BYTES, field.capacity())?)
    })?;
    let metadata_memory = worker_memory.retained.reserve(metadata_bytes)?;
    part.metadata_fields = parent.metadata_fields.clone();
    part.metadata_memory = metadata_memory;
    part.metadata_field_bytes = parent.metadata_field_bytes;

    #[cfg(feature = "vector-search")]
    let mut parent_quantized_reader =
        if let Some((parent_spill, sources)) = parent.raw_quantized_sources() {
            use std::io::Seek as _;
            part.enable_raw_quantized_compaction(sources.to_vec())?;
            let mut file = File::open(parent_spill)?;
            file.seek(std::io::SeekFrom::Start(range.doc_start.saturating_mul(12)))?;
            Some(std::io::BufReader::with_capacity(SPOOL_BUFFER_BYTES, file))
        } else {
            None
        };
    let mut cursor = source.range_cursor_with_memory(
        range.start,
        range.end,
        range.documents,
        worker_memory,
        worker_task,
    )?;
    while let Some(record) = cursor.next()? {
        let bytes = record.encoded_bytes;
        let prepared = part.prepare_record(record.header.header(), bytes)?;
        record.add_digest(&mut part.documents_digest);
        let (header, body, _) = record.into_body()?;
        drop(body);
        part.commit_record(header.header, bytes, prepared);
        #[cfg(feature = "vector-search")]
        if let Some(q_reader) = parent_quantized_reader.as_mut() {
            use std::io::Read as _;
            let mut entry = [0u8; 12];
            q_reader.read_exact(&mut entry)?;
            let seg_idx = u32::from_le_bytes(entry[..4].try_into().unwrap());
            let vec_ord = u64::from_le_bytes(entry[4..12].try_into().unwrap());
            part.record_raw_quantized_source(seg_idx, (seg_idx != u32::MAX).then_some(vec_ord))?;
        }
    }
    drop(cursor);
    // Artifact scans use the immutable outer source range. The private writer's
    // own spool contains only its header; no body is recaptured or copied.
    part.spool_bytes = SPOOL_HEADER.len() as u64;

    let built_artifacts = artifacts(&part, source, range, part_generation, workspace)?;
    let content_bytes = built_artifacts.content_bytes(worker_task)?;
    if range.documents > 1 && content_bytes > part.options.max_content_artifact_bytes.get() {
        drop(built_artifacts);
        let _ = part.stage.cleanup();
        return Ok(PartitionOutcome::NeedsSplit);
    }

    let GenerationArtifacts {
        segment: segment_output,
        lexical_artifact_name,
        lexical_artifact_bytes,
        lexical_manifest_bytes,
        rabitq,
    } = built_artifacts;
    let publish_input = PublishGenerationInput {
        root: private_root,
        stage: &part.stage.path,
        resident_snapshot: None,
        resident_snapshot_absent: false,
        generation: part_generation,
        document_count: part.document_count,
        documents_digest: part.documents_digest.finish(),
        active_manifest_update: None,
        active_manifest: None,
        mutations: None,
        source_graph_commit_epoch: part.options.source_graph_commit_epoch,
        import_source_graph_commit_epoch: part.options.import_source_graph_commit_epoch,
        embedding_manifest: part.options.embedding_manifest.as_ref(),
        vector_index_descriptor: part.options.vector_index_descriptor.as_ref(),
        vector_scoring: part.options.vector_scoring,
        embedding_dimension: part.embedding_dimension,
        layout: &segment_output.layout,
        descriptor_version: segment_output.descriptor_version,
        lexical_artifact_name: &lexical_artifact_name,
        rabitq: rabitq.as_ref(),
        payload_bytes: segment_output.document_payload_bytes,
        metadata_payload_bytes: segment_output.metadata_payload_bytes,
        vector_payload_bytes: segment_output.vector_payload_bytes,
        max_generation_bytes: part.options.max_generation_bytes.get(),
        storage_format: part.options.storage_format(),
        vector_quantization: part.options.vector_quantization,
        lexical_analyzer_mode: part.options.analyzer_lexicon.lexical_analyzer_mode(),
        analyzer_language: part.options.analyzer_lexicon.analyzer_language(),
        compound_splitting: part.options.analyzer_lexicon.compound_splitting(),
        min_reader_version_floor: part.options.min_reader_version_floor(),
    };
    let installed =
        publication::install_partition_segment(publish_input, &part.memory, &part.task_context)?;

    #[cfg(test)]
    crate::generation_cleanup::once::evidence::run(
        crate::generation_cleanup::once::evidence::Point::AfterInitialPartition,
        &part.memory,
    );

    let prev_total = running_content_bytes.fetch_add(installed.content_bytes, Ordering::Relaxed);
    let cumulative = prev_total
        .checked_add(installed.content_bytes)
        .ok_or_else(|| HawDBError::Storage("initial generation size overflows".into()))?;
    if cumulative > parent.options.max_generation_bytes.get() {
        let _ = part.stage.cleanup();
        return Err(HawDBError::Storage(
            "complete initial generation exceeds publication admission".into(),
        ));
    }

    let rabitq_artifact_bytes = rabitq
        .as_ref()
        .map_or(0, |artifact| artifact.artifact_bytes);
    let rabitq_source_digest = rabitq.as_ref().map(|artifact| artifact.source_digest);
    let rabitq_peak_build_working_bytes = rabitq
        .as_ref()
        .map_or(0, |artifact| artifact.peak_build_working_bytes);
    let vector_document_count = part.vector_document_count;
    let logical_document_bytes = part.logical_document_bytes;
    let cleanup_pending_stages = usize::from(part.stage.cleanup());

    Ok(PartitionOutcome::Built(Box::new(BuiltPartition {
        doc_start: range.doc_start,
        segment: installed.segment,
        content_bytes: installed.content_bytes,
        vector_document_count,
        logical_document_bytes,
        peak_segment_document_count: segment_output.peak_segment_document_count,
        peak_segment_encoded_bytes: segment_output.peak_segment_encoded_bytes,
        descriptor_working_bytes: segment_output.descriptor_working_bytes,
        descriptor_bytes: segment_output.descriptor_bytes,
        document_payload_bytes: segment_output.document_payload_bytes,
        metadata_payload_bytes: segment_output.metadata_payload_bytes,
        vector_payload_bytes: segment_output.vector_payload_bytes,
        lexical_artifact_bytes,
        lexical_manifest_bytes,
        rabitq_artifact_bytes,
        rabitq_source_digest,
        rabitq_peak_build_working_bytes,
        cleanup_pending_stages,
    })))
}

fn assemble_private_manifest(
    writer: &SearchOutOfCoreGenerationWriter,
    private_root: &Path,
    completed: CompletedPartitions,
) -> Result<SearchOutOfCoreGenerationBuildReport> {
    // Bind leases BEFORE owned buffers so any early `?` return drops owned
    // buffers before releasing their parent-ledger leases.
    let strings_lease = completed.strings_lease;
    let slots_lease = completed.slots_lease;
    let mut partitions = completed.partitions;
    if partitions.is_empty() {
        drop(partitions);
        drop(slots_lease);
        drop(strings_lease);
        return Err(HawDBError::Storage("initial import has no content".into()));
    }
    // In-place unstable sort (O(1) stack, zero heap allocation) orders
    // partitions strictly by `doc_start` so segment IDs and combined digest are
    // deterministic across worker counts.
    partitions.sort_unstable_by_key(|partition| partition.doc_start);

    // Admit the `segments` Vec capacity while `partitions` is still live so the
    // assembly overlap is accounted in the parent ledger before allocation.
    let mut segments_lease = writer.memory.retained.reserve(0)?;
    let mut segments = Vec::new();
    crate::build_memory::reserve_capacity(&mut segments, partitions.len(), &mut segments_lease)?;
    let mut expected_doc_start = 0u64;
    let mut total_documents = 0usize;
    let mut combined_digest = 0u64;
    let mut has_digest = false;
    let mut vector_document_count = 0usize;
    let mut logical_document_bytes = 0u64;
    let mut peak_segment_document_count = 0usize;
    let mut peak_segment_encoded_bytes = 0u64;
    let mut descriptor_working_bytes = 0u64;
    let mut descriptor_bytes = 0u64;
    let mut document_payload_bytes = 0u64;
    let mut metadata_payload_bytes = 0u64;
    let mut vector_payload_bytes = 0u64;
    let mut lexical_artifact_bytes = 0u64;
    let mut lexical_manifest_bytes = 0u64;
    let mut rabitq_artifact_bytes = 0u64;
    let mut rabitq_artifacts = 0usize;
    let mut rabitq_source_digest = None;
    let mut rabitq_peak_build_working_bytes = 0usize;
    let mut total_content_bytes = 0u64;
    let mut cleanup_pending_stages = 0usize;
    let mut max_generation = 0u64;

    macro_rules! sum_u64 {
        ($dst:ident, $val:expr) => {
            $dst = $dst
                .checked_add($val)
                .ok_or_else(|| HawDBError::Storage("initial generation report overflows".into()))?;
        };
    }
    macro_rules! sum_usize {
        ($dst:ident, $val:expr) => {
            $dst = $dst
                .checked_add($val)
                .ok_or_else(|| HawDBError::Storage("initial generation report overflows".into()))?;
        };
    }

    for (offset, mut part) in partitions.into_iter().enumerate() {
        checkpoint(&writer.task_context)?;
        if part.doc_start != expected_doc_start {
            return Err(HawDBError::Storage(
                "initial partition ranges are not contiguous".into(),
            ));
        }
        expected_doc_start = expected_doc_start
            .checked_add(part.segment.document_count as u64)
            .ok_or_else(|| HawDBError::Storage("initial partition count overflows".into()))?;
        part.segment.segment_id = offset as u64;
        max_generation = max_generation.max(part.segment.generation);

        sum_usize!(total_documents, part.segment.document_count);
        combined_digest = if has_digest {
            DocumentsDigest::combine(combined_digest, part.segment.documents_digest)
        } else {
            has_digest = true;
            part.segment.documents_digest
        };
        sum_usize!(vector_document_count, part.vector_document_count);
        sum_u64!(logical_document_bytes, part.logical_document_bytes);
        sum_u64!(descriptor_bytes, part.descriptor_bytes);
        sum_u64!(document_payload_bytes, part.document_payload_bytes);
        sum_u64!(metadata_payload_bytes, part.metadata_payload_bytes);
        sum_u64!(vector_payload_bytes, part.vector_payload_bytes);
        sum_u64!(lexical_artifact_bytes, part.lexical_artifact_bytes);
        sum_u64!(lexical_manifest_bytes, part.lexical_manifest_bytes);
        sum_u64!(rabitq_artifact_bytes, part.rabitq_artifact_bytes);
        sum_u64!(total_content_bytes, part.content_bytes);
        sum_usize!(cleanup_pending_stages, part.cleanup_pending_stages);

        peak_segment_document_count =
            peak_segment_document_count.max(part.peak_segment_document_count);
        peak_segment_encoded_bytes =
            peak_segment_encoded_bytes.max(part.peak_segment_encoded_bytes);
        descriptor_working_bytes = descriptor_working_bytes.max(part.descriptor_working_bytes);
        rabitq_peak_build_working_bytes =
            rabitq_peak_build_working_bytes.max(part.rabitq_peak_build_working_bytes);
        if part.rabitq_artifact_bytes != 0 {
            rabitq_artifacts += 1;
            if rabitq_artifacts == 1 && part.rabitq_source_digest.is_some() {
                rabitq_source_digest = part.rabitq_source_digest;
            } else if rabitq_artifacts > 1 {
                rabitq_source_digest = None;
            }
        }
        segments.push(part.segment);
    }
    // `partitions` was consumed by `into_iter()`; release its slot lease before
    // preparing and encoding the JSON manifest.
    drop(slots_lease);

    let published_content_segments = segments.len();
    let _vector_binding_memory = writer
        .options
        .vector_index_descriptor
        .as_ref()
        .map(|_| {
            writer
                .memory
                .spool
                .reserve(hawdb_core::vector_index::MAX_VECTOR_INDEX_DESCRIPTOR_BYTES * 4)
        })
        .transpose()?;
    let mut manifest = SearchOutOfCoreManifestBody {
        format: OUT_OF_CORE_FORMAT.to_string(),
        format_version: super::super::manifest_version::BASE_VERSION,
        min_reader_version: super::super::manifest_version::BASE_VERSION,
        generation: max_generation,
        resident_snapshot: None,
        resident_snapshot_absent: false,
        segments,
        mutation_runs: Vec::new(),
        document_count: total_documents,
        documents_digest: combined_digest,
        source_graph_commit_epoch: writer.options.source_graph_commit_epoch,
        content_source_graph_commit_epoch: None,
        import_source_graph_commit_epoch: writer.options.import_source_graph_commit_epoch,
        embedding_model: writer
            .options
            .embedding_manifest
            .as_ref()
            .map(|manifest| manifest.model.clone()),
        embedding_version: writer
            .options
            .embedding_manifest
            .as_ref()
            .and_then(|manifest| manifest.version.clone()),
        embedding_dimension: writer
            .options
            .embedding_manifest
            .as_ref()
            .map(|manifest| manifest.dimension)
            .or(writer.embedding_dimension),
        vector_scoring: writer.options.vector_scoring,
        vector_quantization: writer.options.vector_quantization,
        lexical_analyzer_mode: writer.options.analyzer_lexicon.lexical_analyzer_mode(),
        analyzer_language: writer.options.analyzer_lexicon.analyzer_language(),
        compound_splitting: writer.options.analyzer_lexicon.compound_splitting(),
        vector_index_binding: writer
            .options
            .vector_index_descriptor
            .as_ref()
            .map(crate::vector_index::encode),
    };
    let _validation = writer.memory.spool.reserve(3 * 128)?;
    manifest.stamp_reader_version_with_floor(writer.options.min_reader_version_floor());
    manifest.validate_names_with_context(Some(&writer.task_context))?;

    let prepared_manifest = json::prepare(
        &manifest,
        u64::MAX,
        Some(&writer.task_context),
        "search out-of-core manifest",
    )?;
    super::super::manifest_limit::admit_publication(private_root, prepared_manifest.len() as u64)?;
    drop(_validation);

    let total_with_manifest = total_content_bytes
        .checked_add(prepared_manifest.len() as u64)
        .ok_or_else(|| HawDBError::Storage("initial generation size overflows".into()))?;
    if total_with_manifest > writer.options.max_generation_bytes.get() {
        return Err(HawDBError::Storage(
            "complete initial generation exceeds publication admission".into(),
        ));
    }

    let manifest_bytes = prepared_manifest.encode(&writer.memory, &writer.task_context)?;
    // Drop `manifest` (owning `segments` and all filename strings) BEFORE
    // releasing `segments_lease` and `strings_lease`, now that encoding no
    // longer borrows `manifest`.
    drop(manifest);
    drop(segments_lease);
    drop(strings_lease);
    let io = io::GenerationIo::new(&writer.memory, &writer.task_context);
    io.sync_directory(private_root)?;
    io.write(
        &io.path(private_root, Path::new(OUT_OF_CORE_MANIFEST_FILE))?,
        &manifest_bytes.bytes,
    )?;

    let report = SearchOutOfCoreGenerationBuildReport {
        generation: max_generation,
        lexical_generation: max_generation,
        document_count: total_documents,
        vector_document_count,
        documents_digest: combined_digest,
        logical_document_bytes,
        spool_bytes: writer.spool_bytes,
        peak_record_bytes: writer.peak_record_bytes,
        peak_segment_document_count,
        peak_segment_encoded_bytes,
        descriptor_working_bytes,
        descriptor_bytes,
        document_payload_bytes,
        metadata_payload_bytes,
        vector_payload_bytes,
        lexical_artifact_bytes,
        lexical_manifest_bytes,
        rabitq_artifact_bytes,
        rabitq_source_digest,
        rabitq_peak_build_working_bytes,
        manifest_bytes: manifest_bytes.bytes.len() as u64,
        // `install::publish` adds the final manifest bytes after verifying
        // `report.generation_bytes == complete_content_bytes`.
        generation_bytes: total_content_bytes,
        published_content_segments,
        source_graph_commit_epoch: writer.options.source_graph_commit_epoch,
        embedding_dimension: writer.embedding_dimension,
        resident_document_count: 0,
        active_manifest_published_last: true,
        cleanup_deleted_files: 0,
        cleanup_pending_files: 0,
        cleanup_pending_stages,
        cleanup_retry_required: cleanup_pending_stages != 0,
        cleanup_closure_unverified: false,
    };

    if report.document_count != writer.document_count
        || report.documents_digest != writer.documents_digest.finish()
        || report.vector_document_count != writer.vector_document_count
        || report.logical_document_bytes != writer.logical_document_bytes
    {
        return Err(HawDBError::Storage(
            "initial partition identity differs from captured source".into(),
        ));
    }
    Ok(report)
}

pub(super) fn publish(
    mut writer: SearchOutOfCoreGenerationWriter,
    active: Option<u64>,
    mut report: SearchOutOfCoreGenerationBuildReport,
    publication: &super::super::SearchProjectionPublishLease,
) -> Result<SearchOutOfCoreGenerationBuildReport> {
    // The candidate rechecked its real-root selector under the publication
    // lease. This install retains that lease through manifest-last publication.
    writer.held_spool.take();
    let private =
        context_memory::OwnedPath::copy(&writer.stage.path, &writer.memory, &writer.task_context)?;
    let cleanup = PreparedCleanup::prepare(&writer.root, &writer.memory, &writer.task_context)?;
    let manifest_bytes = install::publish(&writer, &private, active, &mut report)?;
    report.manifest_bytes = manifest_bytes;
    report.generation_bytes = report
        .generation_bytes
        .checked_add(manifest_bytes)
        .ok_or_else(|| HawDBError::Storage("initial generation size overflows".into()))?;
    report.spool_bytes = writer.spool_bytes;
    report.peak_record_bytes = writer.peak_record_bytes;
    #[cfg(test)]
    crate::generation_cleanup::once::evidence::run(
        crate::generation_cleanup::once::evidence::Point::AfterCommit,
        &writer.memory,
    );
    let keep_previous = if writer.drop_resident_snapshot {
        !super::retire_resident_snapshot_after_publish(
            &writer.root,
            publication,
            &writer.memory,
            &writer.task_context,
        )?
    } else {
        true
    };
    let active_permit = writer.memory.current_host_admission();
    let cleanup_admission =
        active_permit
            .as_deref()
            .map(|permit| crate::build_memory::read::ReadAdmission {
                memory: &writer.memory,
                task: &writer.task_context,
                permit: crate::build_memory::read::ReadPermit::Governed(permit),
            });
    let cleanup = cleanup.run_under_publication_with_previous_retention(
        crate::generation_cleanup::once::PublicationCleanupContext {
            root: &writer.root,
            options: writer.options.cleanup_options,
            task: &writer.task_context,
            publication,
            analyzer: &writer.options.analyzer_lexicon,
            admission: cleanup_admission.as_ref(),
            keep_previous,
        },
    );
    report.cleanup_deleted_files = cleanup.deleted_files;
    report.cleanup_pending_files = cleanup.pending_files;
    report.cleanup_closure_unverified |= cleanup.closure_unverified;
    report.cleanup_pending_stages = report
        .cleanup_pending_stages
        .checked_add(usize::from(writer.stage.cleanup()))
        .ok_or_else(|| HawDBError::Storage("initial cleanup report overflows".into()))?;
    report.cleanup_retry_required |= cleanup.retry_required || report.cleanup_pending_stages != 0;
    Ok(report)
}

fn artifacts(
    writer: &SearchOutOfCoreGenerationWriter,
    source: &SpoolSource,
    range: Range,
    generation: u64,
    workspace: Option<&crate::analyzer_workspace::Workspace>,
) -> Result<GenerationArtifacts> {
    writer.build_artifacts_with_scan(range.documents, generation, workspace, |consume| {
        let mut cursor = source.range_cursor_with_memory(
            range.start,
            range.end,
            range.documents,
            &writer.memory,
            &writer.task_context,
        )?;
        let mut ordinal = 0;
        while let Some(record) = cursor.next()? {
            consume(ordinal, record)?;
            ordinal += 1;
        }
        Ok(())
    })
}
