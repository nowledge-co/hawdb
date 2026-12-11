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

use super::{SegmentReadRange, SegmentReadSchedule};
use crate::cache::{
    content_digest, ManifestGeneration, RepresentationKind, SegmentBytes, SegmentCache,
    SegmentCacheError, SegmentCacheKey, StoreId,
};
use crate::file_io::File;
use crate::io::read_exact_at;
use hawdb_core::{RuntimeCancellationReason, RuntimeIoWaveError, RuntimeTaskContext};
use std::collections::BTreeMap;
use std::error::Error;
use std::fmt::{self, Display, Formatter};
use std::num::NonZeroU64;
use std::num::NonZeroUsize;
#[cfg(not(all(target_arch = "wasm32", target_os = "unknown")))]
use std::panic::{catch_unwind, AssertUnwindSafe};
use std::path::{Path, PathBuf};
#[cfg(not(all(target_arch = "wasm32", target_os = "unknown")))]
use std::sync::atomic::{AtomicUsize, Ordering};
#[cfg(not(all(target_arch = "wasm32", target_os = "unknown")))]
use std::sync::Mutex;
use std::sync::{Arc, OnceLock};

mod checkpoint;
pub(crate) use checkpoint::{CheckpointRangeReadError, CheckpointRangeReadProgress};

pub(crate) const SHARED_SEGMENT_READ_WORKER_LIMIT: usize = 16;

#[derive(Debug)]
pub enum SegmentReadError {
    ArtifactNotFound {
        artifact_id: u64,
    },
    WaveBudgetExceeded {
        wave_index: usize,
        scheduled_bytes: u64,
        max_wave_bytes: u64,
    },
    RangeTooLarge {
        artifact_id: u64,
        length: u64,
    },
    DigestMismatch {
        artifact_id: u64,
        segment_id: u64,
    },
    Cache {
        artifact_id: u64,
        source: SegmentCacheError,
    },
    Io {
        artifact_id: u64,
        offset: u64,
        length: u64,
        source: std::io::Error,
    },
    WorkerPanicked {
        artifact_id: u64,
    },
}

impl Display for SegmentReadError {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> fmt::Result {
        match self {
            Self::ArtifactNotFound { artifact_id } => {
                write!(formatter, "segment artifact {artifact_id} is not registered")
            }
            Self::WaveBudgetExceeded {
                wave_index,
                scheduled_bytes,
                max_wave_bytes,
            } => write!(
                formatter,
                "segment read wave {wave_index} schedules {scheduled_bytes} bytes, exceeding the {max_wave_bytes} byte budget"
            ),
            Self::RangeTooLarge {
                artifact_id,
                length,
            } => write!(
                formatter,
                "segment artifact {artifact_id} range length {length} exceeds the platform address space"
            ),
            Self::DigestMismatch {
                artifact_id,
                segment_id,
            } => write!(
                formatter,
                "segment artifact {artifact_id} segment {segment_id} failed content digest verification"
            ),
            Self::Cache { artifact_id, source } => {
                write!(
                    formatter,
                    "segment artifact {artifact_id} cache operation failed: {source}"
                )
            }
            Self::Io {
                artifact_id,
                offset,
                length,
                source,
            } => write!(
                formatter,
                "segment artifact {artifact_id} range read failed at offset {offset} for {length} bytes: {source}"
            ),
            Self::WorkerPanicked { artifact_id } => {
                write!(formatter, "segment artifact {artifact_id} range reader panicked")
            }
        }
    }
}

impl Error for SegmentReadError {
    fn source(&self) -> Option<&(dyn Error + 'static)> {
        match self {
            Self::Io { source, .. } => Some(source),
            Self::Cache { source, .. } => Some(source),
            _ => None,
        }
    }
}

#[derive(Debug)]
pub enum SegmentReadExecutionError<E> {
    Pool(SegmentReadPoolError),
    Read(SegmentReadError),
    Consume(E),
    Stopped(RuntimeCancellationReason),
    RuntimeIo(RuntimeIoWaveError),
}

impl<E: Display> Display for SegmentReadExecutionError<E> {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> fmt::Result {
        match self {
            Self::Pool(error) => Display::fmt(error, formatter),
            Self::Read(error) => Display::fmt(error, formatter),
            Self::Consume(error) => write!(formatter, "segment payload consumer failed: {error}"),
            Self::Stopped(reason) => write!(formatter, "segment payload read stopped: {reason}"),
            Self::RuntimeIo(error) => Display::fmt(error, formatter),
        }
    }
}

impl<E: Error + 'static> Error for SegmentReadExecutionError<E> {
    fn source(&self) -> Option<&(dyn Error + 'static)> {
        match self {
            Self::Pool(error) => Some(error),
            Self::Read(error) => Some(error),
            Self::Consume(error) => Some(error),
            Self::Stopped(reason) => Some(reason),
            Self::RuntimeIo(error) => Some(error),
        }
    }
}

pub trait SegmentRangeReader: Sync {
    fn read_range(&self, range: &SegmentReadRange) -> Result<SegmentBytes, SegmentReadError>;
}

#[derive(Debug, Clone)]
pub struct SegmentRangeRead {
    pub payload: SegmentBytes,
    pub cache_hit: bool,
    pub cache_miss: bool,
}

#[derive(Debug, Clone, Default)]
pub struct FileSegmentRangeReader {
    artifacts: BTreeMap<u64, Arc<RegisteredArtifact>>,
    cache: Option<Arc<SegmentCache>>,
    store_id: StoreId,
    manifest_generation: ManifestGeneration,
}

#[derive(Debug)]
struct RegisteredArtifact {
    path: PathBuf,
    file: OnceLock<File>,
    registration: OnceLock<ArtifactFileRegistration>,
}

#[derive(Debug)]
struct ArtifactFileRegistration {
    context: crate::file_descriptors::FileOpenContext,
    handles: Arc<crate::immutable_files::ImmutableFileHandles>,
    binding: Option<crate::immutable_files::ImmutableFileBinding>,
}

impl ArtifactFileRegistration {
    fn capture(path: &Path) -> std::io::Result<Self> {
        let context = crate::file_descriptors::context_for_path(path)?;
        let handles = context.state.immutable_handles();
        let binding = handles.binding(path)?;
        Ok(Self {
            context,
            handles,
            binding,
        })
    }
}

impl RegisteredArtifact {
    fn registration(&self) -> std::io::Result<&ArtifactFileRegistration> {
        if let Some(registration) = self.registration.get() {
            return Ok(registration);
        }
        let registration = ArtifactFileRegistration::capture(&self.path)?;
        let _ = self.registration.set(registration);
        Ok(self
            .registration
            .get()
            .expect("the current or a concurrent reader registered the artifact"))
    }
}

impl FileSegmentRangeReader {
    /// Capacity of this registry and its artifact metadata, excluding the
    /// independently owned shared segment cache and project file controller.
    pub fn retained_capacity_bytes(&self) -> usize {
        self.artifacts
            .values()
            .fold(std::mem::size_of::<Self>(), |bytes, artifact| {
                bytes
                    .saturating_add(artifact.path.capacity())
                    .saturating_add(std::mem::size_of::<RegisteredArtifact>())
                    .saturating_add(2048)
            })
    }

    pub fn new() -> Self {
        Self::default()
    }

    pub fn with_cache(
        mut self,
        cache: Arc<SegmentCache>,
        store_id: StoreId,
        manifest_generation: ManifestGeneration,
    ) -> Self {
        self.cache = Some(cache);
        self.store_id = store_id;
        self.manifest_generation = manifest_generation;
        self
    }

    /// The shared cache and identity used for this reader's segment reads.
    pub(crate) fn cache_identity(
        &self,
    ) -> Option<(&Arc<SegmentCache>, StoreId, ManifestGeneration)> {
        self.cache
            .as_ref()
            .map(|cache| (cache, self.store_id, self.manifest_generation))
    }

    pub fn register(&mut self, artifact_id: u64, path: impl Into<PathBuf>) -> Option<PathBuf> {
        let path = path.into();
        // Preserve a captured snapshot identity, but retry transient failures
        // on read instead of poisoning the artifact for its entire lifetime.
        let registration = OnceLock::new();
        if let Ok(captured) = ArtifactFileRegistration::capture(&path) {
            let _ = registration.set(captured);
        }
        self.artifacts
            .insert(
                artifact_id,
                Arc::new(RegisteredArtifact {
                    path,
                    file: OnceLock::new(),
                    registration,
                }),
            )
            .map(|artifact| artifact.path.clone())
    }

    /// Retain an already opened immutable artifact. Reads and reader clones
    /// keep this native file identity even when its pathname is replaced.
    /// The caller must prevent in-place modification of the captured file.
    pub fn register_file(
        &mut self,
        artifact_id: u64,
        path: impl Into<PathBuf>,
        file: File,
    ) -> Option<PathBuf> {
        self.artifacts
            .insert(
                artifact_id,
                Arc::new(RegisteredArtifact {
                    path: path.into(),
                    file: OnceLock::from(file),
                    registration: OnceLock::new(),
                }),
            )
            .map(|artifact| artifact.path.clone())
    }

    pub fn read_range_with_report(
        &self,
        range: &SegmentReadRange,
    ) -> Result<SegmentRangeRead, SegmentReadError> {
        let artifact =
            self.artifacts
                .get(&range.artifact_id)
                .ok_or(SegmentReadError::ArtifactNotFound {
                    artifact_id: range.artifact_id,
                })?;
        let cache_key = range
            .content_digest
            .zip(
                (range.segment_ids.len() == 1)
                    .then(|| range.segment_ids.first().copied())
                    .flatten(),
            )
            .map(|(content_digest, segment_id)| SegmentCacheKey {
                store_id: self.store_id,
                manifest_generation: self.manifest_generation,
                segment_id,
                content_digest,
                representation: RepresentationKind::RawBytes,
            });
        if let (Some(cache), Some(key)) = (&self.cache, cache_key)
            && let Some(lease) = cache.get(&key)
        {
            return Ok(SegmentRangeRead {
                payload: lease.into_bytes(),
                cache_hit: true,
                cache_miss: false,
            });
        }
        let cache_miss = self.cache.is_some() && cache_key.is_some();
        let length =
            usize::try_from(range.length.get()).map_err(|_| SegmentReadError::RangeTooLarge {
                artifact_id: range.artifact_id,
                length: range.length.get(),
            })?;
        let shared;
        let file = if let Some(file) = artifact.file.get() {
            file
        } else {
            let registration = artifact
                .registration()
                .map_err(|source| range_io_error(range, source))?;
            shared = registration
                .binding
                .as_ref()
                .map(|binding| registration.handles.get(binding, &registration.context))
                .transpose()
                .map_err(|source| range_io_error(range, source))?;
            match &shared {
                Some(file) => file.as_ref(),
                None => {
                    let opened = crate::file_io::OpenOptions::new()
                        .read(true)
                        .open_with_context(&artifact.path, &registration.context)
                        .map_err(|source| range_io_error(range, source))?;
                    let _ = artifact.file.set(opened);
                    artifact
                        .file
                        .get()
                        .expect("the current or a concurrent reader opened the artifact")
                }
            }
        };
        let mut read_memory = self
            .cache
            .as_ref()
            .map(|cache| cache.reserve_read_buffer(length))
            .transpose()
            .map_err(|error| range_io_error(range, std::io::Error::other(error)))?
            .flatten();
        let mut payload = vec![0; length];
        read_exact_at(file, &mut payload, range.offset)
            .map_err(|source| range_io_error(range, source))?;
        if let Some(expected) = range.content_digest
            && content_digest(&payload) != expected
        {
            if let Some(cache) = &self.cache {
                cache.record_digest_mismatch();
            }
            return Err(SegmentReadError::DigestMismatch {
                artifact_id: range.artifact_id,
                segment_id: range.segment_ids.first().copied().unwrap_or_default(),
            });
        }
        let payload = if let (Some(cache), Some(key)) = (&self.cache, cache_key) {
            // `cache_key` is only constructed when `range.content_digest` is
            // `Some`, so the digest check above has already verified
            // `content_digest(&payload) == key.content_digest` (#2204).
            match cache.insert_prehashed_admitted(key, payload, &mut read_memory) {
                Ok(lease) => {
                    return Ok(SegmentRangeRead {
                        payload: lease.into_bytes(),
                        cache_hit: false,
                        cache_miss,
                    });
                }
                Err(rejection) => {
                    let (source, payload) = rejection.into_parts();
                    match source {
                        SegmentCacheError::EntryTooLarge { .. }
                        | SegmentCacheError::PinnedCapacity { .. } => payload,
                        source => {
                            return Err(SegmentReadError::Cache {
                                artifact_id: range.artifact_id,
                                source,
                            })
                        }
                    }
                }
            }
        } else {
            payload
        };
        Ok(SegmentRangeRead {
            payload: crate::cache::SegmentBytes::from_admitted(payload, read_memory.take())
                .map_err(|error| range_io_error(range, std::io::Error::other(error)))?,
            cache_hit: false,
            cache_miss,
        })
    }
}

impl SegmentRangeReader for FileSegmentRangeReader {
    fn read_range(&self, range: &SegmentReadRange) -> Result<SegmentBytes, SegmentReadError> {
        self.read_range_with_report(range).map(|read| read.payload)
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SegmentReadPayload {
    pub range: SegmentReadRange,
    pub bytes: SegmentBytes,
}

pub use hawdb_storage_contracts::scan::SegmentReadExecutionReport;

#[derive(Clone)]
pub struct SegmentReadPool {
    #[cfg(not(all(target_arch = "wasm32", target_os = "unknown")))]
    inner: Arc<rayon::ThreadPool>,
    worker_count: NonZeroUsize,
}

impl fmt::Debug for SegmentReadPool {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("SegmentReadPool")
            .field("worker_count", &self.worker_count)
            .finish_non_exhaustive()
    }
}

impl SegmentReadPool {
    #[cfg(all(target_arch = "wasm32", target_os = "unknown"))]
    pub fn new(_worker_count: NonZeroUsize) -> Result<Self, SegmentReadPoolError> {
        Ok(Self {
            worker_count: NonZeroUsize::MIN,
        })
    }

    #[cfg(not(all(target_arch = "wasm32", target_os = "unknown")))]
    pub fn new(worker_count: NonZeroUsize) -> Result<Self, SegmentReadPoolError> {
        let inner = rayon::ThreadPoolBuilder::new()
            .num_threads(worker_count.get())
            .thread_name(|index| format!("hawdb-segment-read-{index}"))
            .build()
            .map_err(|error| SegmentReadPoolError(error.to_string()))?;
        Ok(Self {
            inner: Arc::new(inner),
            worker_count,
        })
    }

    pub fn worker_count(&self) -> NonZeroUsize {
        self.worker_count
    }

    fn shared_default() -> Result<Self, SegmentReadPoolError> {
        Self::shared_bounded(default_segment_read_worker_count())
    }

    pub fn shared_bounded(worker_limit: NonZeroUsize) -> Result<Self, SegmentReadPoolError> {
        static SHARED: OnceLock<Result<SegmentReadPool, SegmentReadPoolError>> = OnceLock::new();
        let base = SHARED
            .get_or_init(|| Self::new(default_segment_read_worker_count()))
            .as_ref()
            .map_err(Clone::clone)?;
        Ok(Self {
            #[cfg(not(all(target_arch = "wasm32", target_os = "unknown")))]
            inner: Arc::clone(&base.inner),
            worker_count: base.worker_count.min(worker_limit),
        })
    }

    #[cfg(all(target_arch = "wasm32", target_os = "unknown"))]
    fn read_wave<R: SegmentRangeReader>(
        &self,
        reader: &R,
        ranges: &[SegmentReadRange],
        _max_parallelism: NonZeroUsize,
    ) -> Vec<Result<SegmentReadPayload, SegmentReadError>> {
        ranges
            .iter()
            .map(|range| {
                reader.read_range(range).map(|bytes| SegmentReadPayload {
                    range: range.clone(),
                    bytes,
                })
            })
            .collect()
    }

    #[cfg(not(all(target_arch = "wasm32", target_os = "unknown")))]
    fn read_wave<R: SegmentRangeReader>(
        &self,
        reader: &R,
        ranges: &[SegmentReadRange],
        max_parallelism: NonZeroUsize,
    ) -> Vec<Result<SegmentReadPayload, SegmentReadError>> {
        let worker_count = self
            .worker_count
            .get()
            .min(max_parallelism.get())
            .min(ranges.len());
        let read_one = |range: &SegmentReadRange| {
            catch_unwind(AssertUnwindSafe(|| reader.read_range(range)))
                .map(|result| {
                    result.map(|bytes| SegmentReadPayload {
                        range: range.clone(),
                        bytes,
                    })
                })
                .unwrap_or_else(|_| {
                    Err(SegmentReadError::WorkerPanicked {
                        artifact_id: range.artifact_id,
                    })
                })
        };
        if worker_count <= 1 {
            return ranges.iter().map(read_one).collect();
        }
        let next = AtomicUsize::new(0);
        let worker_results = Mutex::new(Vec::<
            Vec<(usize, Result<SegmentReadPayload, SegmentReadError>)>,
        >::with_capacity(worker_count));
        let per_worker_hint = ranges.len().div_ceil(worker_count);
        self.inner.scope(|scope| {
            for _ in 0..worker_count {
                let worker_results = &worker_results;
                let next = &next;
                let read_one = &read_one;
                scope.spawn(move |_| {
                    let mut local = Vec::with_capacity(per_worker_hint);
                    loop {
                        let index = next.fetch_add(1, Ordering::Relaxed);
                        let Some(range) = ranges.get(index) else {
                            break;
                        };
                        local.push((index, read_one(range)));
                    }
                    if !local.is_empty() {
                        worker_results
                            .lock()
                            .unwrap_or_else(|poisoned| poisoned.into_inner())
                            .push(local);
                    }
                });
            }
        });
        let mut ordered: Vec<Option<Result<SegmentReadPayload, SegmentReadError>>> =
            (0..ranges.len()).map(|_| None).collect();
        for batch in worker_results
            .into_inner()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
        {
            for (index, result) in batch {
                ordered[index] = Some(result);
            }
        }
        ordered
            .into_iter()
            .map(|result| result.expect("segment read worker always records a result"))
            .collect()
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SegmentReadPoolError(String);

impl Display for SegmentReadPoolError {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> fmt::Result {
        write!(formatter, "segment read pool creation failed: {}", self.0)
    }
}

impl Error for SegmentReadPoolError {}

fn default_segment_read_worker_count() -> NonZeroUsize {
    std::thread::available_parallelism()
        .unwrap_or(NonZeroUsize::MIN)
        .min(
            NonZeroUsize::new(SHARED_SEGMENT_READ_WORKER_LIMIT)
                .expect("shared segment read limit is non-zero"),
        )
}

#[derive(Debug, Clone)]
enum SegmentReadPoolSource {
    Shared,
    Explicit(SegmentReadPool),
}

#[derive(Debug, Clone)]
pub struct SegmentReadExecutor {
    max_wave_bytes: NonZeroU64,
    pool: SegmentReadPoolSource,
}

/// Controls whether a segment reader should continue past the current payload.
///
/// A stop is successful completion. It is used by bounded consumers such as a
/// `LIMIT` operator, which must not turn normal early termination into an I/O
/// error.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SegmentReadControl {
    Continue,
    Stop,
}

impl SegmentReadExecutor {
    pub fn new(max_wave_bytes: NonZeroU64) -> Self {
        Self {
            max_wave_bytes,
            pool: SegmentReadPoolSource::Shared,
        }
    }

    pub fn with_pool(max_wave_bytes: NonZeroU64, pool: SegmentReadPool) -> Self {
        Self {
            max_wave_bytes,
            pool: SegmentReadPoolSource::Explicit(pool),
        }
    }

    pub fn execute<R, F, E>(
        self,
        reader: &R,
        schedule: &SegmentReadSchedule,
        mut consume: F,
    ) -> Result<SegmentReadExecutionReport, SegmentReadExecutionError<E>>
    where
        R: SegmentRangeReader,
        F: FnMut(SegmentReadPayload) -> Result<(), E>,
    {
        self.execute_control(reader, schedule, |payload| {
            consume(payload).map(|()| SegmentReadControl::Continue)
        })
    }

    pub fn execute_with_context<R, F, E>(
        self,
        reader: &R,
        schedule: &SegmentReadSchedule,
        context: &RuntimeTaskContext,
        mut consume: F,
    ) -> Result<SegmentReadExecutionReport, SegmentReadExecutionError<E>>
    where
        R: SegmentRangeReader,
        F: FnMut(SegmentReadPayload) -> Result<(), E>,
    {
        self.execute_with_context_control(reader, schedule, context, |payload| {
            consume(payload).map(|()| SegmentReadControl::Continue)
        })
    }

    pub fn execute_control<R, F, E>(
        self,
        reader: &R,
        schedule: &SegmentReadSchedule,
        consume: F,
    ) -> Result<SegmentReadExecutionReport, SegmentReadExecutionError<E>>
    where
        R: SegmentRangeReader,
        F: FnMut(SegmentReadPayload) -> Result<SegmentReadControl, E>,
    {
        self.execute_control_inner(reader, schedule, None, consume)
    }

    pub fn execute_with_context_control<R, F, E>(
        self,
        reader: &R,
        schedule: &SegmentReadSchedule,
        context: &RuntimeTaskContext,
        consume: F,
    ) -> Result<SegmentReadExecutionReport, SegmentReadExecutionError<E>>
    where
        R: SegmentRangeReader,
        F: FnMut(SegmentReadPayload) -> Result<SegmentReadControl, E>,
    {
        self.execute_control_inner(reader, schedule, Some(context), consume)
    }

    fn execute_control_inner<R, F, E>(
        self,
        reader: &R,
        schedule: &SegmentReadSchedule,
        context: Option<&RuntimeTaskContext>,
        mut consume: F,
    ) -> Result<SegmentReadExecutionReport, SegmentReadExecutionError<E>>
    where
        R: SegmentRangeReader,
        F: FnMut(SegmentReadPayload) -> Result<SegmentReadControl, E>,
    {
        segment_read_checkpoint(context)?;
        let pool = match self.pool {
            SegmentReadPoolSource::Shared => {
                match context.and_then(RuntimeTaskContext::executor_thread_limit) {
                    Some(worker_limit) => SegmentReadPool::shared_bounded(worker_limit),
                    None => SegmentReadPool::shared_default(),
                }
            }
            SegmentReadPoolSource::Explicit(pool) => Ok(pool),
        }
        .map_err(SegmentReadExecutionError::Pool)?;
        let max_parallelism = context.map_or(pool.worker_count(), |context| {
            context.admitted_parallelism()
        });
        let mut executed_wave_count = 0usize;
        let mut range_count = 0usize;
        let mut bytes_read = 0u64;
        let mut max_wave_bytes_read = 0u64;
        for (wave_index, wave) in schedule.waves.iter().enumerate() {
            segment_read_checkpoint(context)?;
            let wave_bytes = wave
                .ranges
                .iter()
                .map(|range| range.length.get())
                .fold(0u64, u64::saturating_add);
            if wave_bytes > self.max_wave_bytes.get() {
                return Err(SegmentReadExecutionError::Read(
                    SegmentReadError::WaveBudgetExceeded {
                        wave_index,
                        scheduled_bytes: wave_bytes,
                        max_wave_bytes: self.max_wave_bytes.get(),
                    },
                ));
            }

            let payloads = {
                let _io_permit = match (context, NonZeroUsize::new(wave.ranges.len())) {
                    (Some(context), Some(slots)) => {
                        context
                            .acquire_io_wave(slots)
                            .map_err(|error| match error {
                                RuntimeIoWaveError::Stopped(reason) => {
                                    SegmentReadExecutionError::Stopped(reason)
                                }
                                error => SegmentReadExecutionError::RuntimeIo(error),
                            })?
                    }
                    _ => None,
                };
                pool.read_wave(reader, &wave.ranges, max_parallelism)
            }
            .into_iter()
            .collect::<Result<Vec<_>, _>>()
            .map_err(SegmentReadExecutionError::Read)?;

            segment_read_checkpoint(context)?;
            executed_wave_count = executed_wave_count.saturating_add(1);
            range_count = range_count.saturating_add(payloads.len());
            bytes_read = bytes_read.saturating_add(
                payloads
                    .iter()
                    .map(|payload| payload.range.length.get())
                    .fold(0u64, u64::saturating_add),
            );
            max_wave_bytes_read = max_wave_bytes_read.max(wave_bytes);
            let mut stopped = false;
            for payload in payloads {
                segment_read_checkpoint(context)?;
                if consume(payload).map_err(SegmentReadExecutionError::Consume)?
                    == SegmentReadControl::Stop
                {
                    stopped = true;
                    break;
                }
            }
            if stopped {
                break;
            }
        }
        segment_read_checkpoint(context)?;
        Ok(SegmentReadExecutionReport {
            wave_count: executed_wave_count,
            range_count,
            bytes_read,
            max_wave_bytes_read,
        })
    }
}

fn segment_read_checkpoint<E>(
    context: Option<&RuntimeTaskContext>,
) -> Result<(), SegmentReadExecutionError<E>> {
    match context {
        Some(context) => context
            .checkpoint()
            .map_err(SegmentReadExecutionError::Stopped),
        None => Ok(()),
    }
}

fn range_io_error(range: &SegmentReadRange, source: std::io::Error) -> SegmentReadError {
    let source = if source.kind() == std::io::ErrorKind::UnexpectedEof {
        std::io::Error::new(
            std::io::ErrorKind::UnexpectedEof,
            "segment range ended before the admitted length",
        )
    } else {
        source
    };
    SegmentReadError::Io {
        artifact_id: range.artifact_id,
        offset: range.offset,
        length: range.length.get(),
        source,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::scan::SegmentReadScheduler;
    use hawdb_core::{
        RuntimeCancellationReason, RuntimeCancellationToken, RuntimeIoWaveController,
        RuntimeIoWaveError, RuntimeIoWavePermit, RuntimeTaskContext,
    };
    use std::num::NonZeroUsize;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::Barrier;
    use std::time::{SystemTime, UNIX_EPOCH};

    #[derive(Default)]
    struct ConcurrencyTrackingReader {
        active: AtomicUsize,
        peak: AtomicUsize,
        rendezvous: Option<Barrier>,
    }

    #[derive(Debug, Default)]
    struct RecordingIoWaveController {
        active_slots: Arc<AtomicUsize>,
        acquired_slots: Mutex<Vec<usize>>,
    }

    #[derive(Debug)]
    struct RecordingIoWavePermit {
        active_slots: Arc<AtomicUsize>,
        slots: usize,
    }

    impl Drop for RecordingIoWavePermit {
        fn drop(&mut self) {
            self.active_slots.fetch_sub(self.slots, Ordering::AcqRel);
        }
    }

    impl RuntimeIoWaveController for RecordingIoWaveController {
        fn try_acquire(
            &self,
            slots: NonZeroUsize,
            context: &RuntimeTaskContext,
        ) -> Result<Option<Box<dyn RuntimeIoWavePermit>>, RuntimeIoWaveError> {
            self.acquire(slots, context).map(Some)
        }

        fn acquire(
            &self,
            slots: NonZeroUsize,
            context: &RuntimeTaskContext,
        ) -> Result<Box<dyn RuntimeIoWavePermit>, RuntimeIoWaveError> {
            context.checkpoint().map_err(RuntimeIoWaveError::Stopped)?;
            self.acquired_slots
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner())
                .push(slots.get());
            self.active_slots.fetch_add(slots.get(), Ordering::AcqRel);
            Ok(Box::new(RecordingIoWavePermit {
                active_slots: Arc::clone(&self.active_slots),
                slots: slots.get(),
            }))
        }
    }

    impl SegmentRangeReader for ConcurrencyTrackingReader {
        fn read_range(&self, range: &SegmentReadRange) -> Result<SegmentBytes, SegmentReadError> {
            let active = self.active.fetch_add(1, Ordering::AcqRel) + 1;
            self.peak.fetch_max(active, Ordering::AcqRel);
            if let Some(rendezvous) = &self.rendezvous {
                rendezvous.wait();
            }
            self.active.fetch_sub(1, Ordering::AcqRel);
            Ok(vec![0; range.length.get() as usize].into())
        }
    }

    struct IoSlotCheckingReader {
        active_slots: Arc<AtomicUsize>,
        expected_slots: usize,
    }

    impl SegmentRangeReader for IoSlotCheckingReader {
        fn read_range(&self, range: &SegmentReadRange) -> Result<SegmentBytes, SegmentReadError> {
            assert_eq!(
                self.active_slots.load(Ordering::Acquire),
                self.expected_slots
            );
            Ok(vec![0; range.length.get() as usize].into())
        }
    }

    /// Panics for one nominated segment and serves every other range, so a
    /// test can tell a contained panic apart from a wave that gave up.
    struct PanickingReader {
        panic_on_segment: u64,
    }

    impl SegmentRangeReader for PanickingReader {
        fn read_range(&self, range: &SegmentReadRange) -> Result<SegmentBytes, SegmentReadError> {
            assert_ne!(
                range.segment_ids.first().copied(),
                Some(self.panic_on_segment),
                "injected range reader panic"
            );
            Ok(vec![0; range.length.get() as usize].into())
        }
    }

    #[test]
    fn panicking_range_read_preserves_completed_waves_and_returns_typed_error() {
        let reader = PanickingReader {
            panic_on_segment: 2,
        };
        let ranges = (0..4)
            .map(|segment_id| SegmentReadRange::new(1, segment_id, segment_id, NonZeroU64::MIN))
            .collect::<Vec<_>>();
        let schedule = SegmentReadScheduler::new(NonZeroUsize::new(2).unwrap(), NonZeroU64::MIN)
            .schedule(ranges);
        assert_eq!(schedule.wave_count(), 2);
        let pool = SegmentReadPool::new(NonZeroUsize::new(2).unwrap()).unwrap();

        let mut served = Vec::new();
        let error = SegmentReadExecutor::with_pool(NonZeroU64::new(4).unwrap(), pool)
            .execute(&reader, &schedule, |payload| {
                served.push(payload.range.segment_ids.first().copied());
                Ok::<(), std::convert::Infallible>(())
            })
            .expect_err("a panicking range read must surface as an error");

        // The panic becomes a typed error naming the artifact, not a process
        // abort and not a silently dropped range.
        assert!(
            matches!(
                error,
                SegmentReadExecutionError::Read(SegmentReadError::WorkerPanicked {
                    artifact_id: 1
                })
            ),
            "unexpected error: {error}"
        );
        // The message stays free of anything the caller did not already know,
        // matching `file_reader_errors_do_not_expose_registered_paths`.
        assert_eq!(
            error.to_string(),
            "segment artifact 1 range reader panicked"
        );
        // The first wave reached the sink before the second wave failed. The
        // failing wave remains atomic, so none of its payloads are delivered.
        assert_eq!(served, vec![Some(0), Some(1)]);
    }

    #[test]
    fn shared_pool_bounds_parallel_range_reads() {
        // Each pair must overlap even when a worker starts late under CI load.
        let reader = ConcurrencyTrackingReader {
            rendezvous: Some(Barrier::new(2)),
            ..Default::default()
        };
        let ranges = (0..8)
            .map(|segment_id| SegmentReadRange::new(1, segment_id, segment_id, NonZeroU64::MIN))
            .collect::<Vec<_>>();
        let schedule = SegmentReadScheduler::new(NonZeroUsize::new(8).unwrap(), NonZeroU64::MIN)
            .schedule(ranges);
        let pool = SegmentReadPool::new(NonZeroUsize::new(2).unwrap()).unwrap();

        SegmentReadExecutor::with_pool(NonZeroU64::new(8).unwrap(), pool)
            .execute(&reader, &schedule, |_| {
                Ok::<(), std::convert::Infallible>(())
            })
            .unwrap();

        assert_eq!(reader.active.load(Ordering::Acquire), 0);
        assert_eq!(reader.peak.load(Ordering::Acquire), 2);
    }

    #[test]
    fn shared_pool_respects_the_requested_worker_limit() {
        let default_workers = SegmentReadPool::shared_default()
            .unwrap()
            .worker_count()
            .get();
        let bounded_workers = SegmentReadPool::shared_bounded(NonZeroUsize::new(2).unwrap())
            .unwrap()
            .worker_count()
            .get();

        assert_eq!(bounded_workers, default_workers.min(2));
    }

    #[test]
    fn shared_bounded_reuses_single_process_wide_segment_read_pool() {
        let default_pool = SegmentReadPool::shared_default().unwrap();
        let one = SegmentReadPool::shared_bounded(NonZeroUsize::MIN).unwrap();
        let two = SegmentReadPool::shared_bounded(NonZeroUsize::new(2).unwrap()).unwrap();
        let four = SegmentReadPool::shared_bounded(NonZeroUsize::new(4).unwrap()).unwrap();

        #[cfg(not(all(target_arch = "wasm32", target_os = "unknown")))]
        {
            assert!(Arc::ptr_eq(&default_pool.inner, &one.inner));
            assert!(Arc::ptr_eq(&default_pool.inner, &two.inner));
            assert!(Arc::ptr_eq(&default_pool.inner, &four.inner));
        }
        assert_eq!(one.worker_count().get(), 1);
        assert_eq!(
            two.worker_count().get(),
            default_pool.worker_count().get().min(2)
        );
        assert_eq!(
            four.worker_count().get(),
            default_pool.worker_count().get().min(4)
        );
    }

    #[test]
    fn pool_creation_failure_has_a_typed_execution_error() {
        let error = SegmentReadExecutionError::<std::convert::Infallible>::Pool(
            SegmentReadPoolError("injected failure".to_string()),
        );

        assert_eq!(
            error.to_string(),
            "segment read pool creation failed: injected failure"
        );
    }

    #[test]
    fn admitted_parallelism_bounds_active_segment_read_workers() {
        let reader = ConcurrencyTrackingReader::default();
        let ranges = (0..8)
            .map(|segment_id| SegmentReadRange::new(1, segment_id, segment_id, NonZeroU64::MIN))
            .collect::<Vec<_>>();
        let schedule = SegmentReadScheduler::new(NonZeroUsize::new(8).unwrap(), NonZeroU64::MIN)
            .schedule(ranges);
        let context = RuntimeTaskContext::default()
            .with_executor_thread_limit(NonZeroUsize::new(2).unwrap())
            .with_admitted_parallelism(NonZeroUsize::MIN);

        SegmentReadExecutor::new(NonZeroU64::new(8).unwrap())
            .execute_with_context(&reader, &schedule, &context, |_| {
                Ok::<(), std::convert::Infallible>(())
            })
            .unwrap();

        assert_eq!(reader.active.load(Ordering::Acquire), 0);
        assert_eq!(reader.peak.load(Ordering::Acquire), 1);
    }

    #[test]
    fn runtime_io_slots_are_held_only_while_the_read_wave_is_live() {
        let ranges = (0..2)
            .map(|segment_id| SegmentReadRange::new(1, segment_id, segment_id, NonZeroU64::MIN))
            .collect::<Vec<_>>();
        let schedule = SegmentReadScheduler::new(NonZeroUsize::new(2).unwrap(), NonZeroU64::MIN)
            .schedule(ranges);
        let pool = SegmentReadPool::new(NonZeroUsize::new(2).unwrap()).unwrap();
        // Slot lifetime is the same whether the admitted reads run serially or
        // in parallel; worker scheduling must not determine this assertion.
        for parallelism in 1..=2 {
            let controller = Arc::new(RecordingIoWaveController::default());
            let reader = IoSlotCheckingReader {
                active_slots: Arc::clone(&controller.active_slots),
                expected_slots: 2,
            };
            let context = RuntimeTaskContext::default()
                .with_admitted_parallelism(NonZeroUsize::new(parallelism).unwrap())
                .with_io_wave_controller(controller.clone() as Arc<dyn RuntimeIoWaveController>);
            let mut consumed = 0;

            SegmentReadExecutor::with_pool(NonZeroU64::new(2).unwrap(), pool.clone())
                .execute_with_context(&reader, &schedule, &context, |_| {
                    assert_eq!(controller.active_slots.load(Ordering::Acquire), 0);
                    consumed += 1;
                    Ok::<(), std::convert::Infallible>(())
                })
                .unwrap();

            assert_eq!(consumed, 2);
            assert_eq!(controller.active_slots.load(Ordering::Acquire), 0);
            assert_eq!(
                *controller
                    .acquired_slots
                    .lock()
                    .unwrap_or_else(|poisoned| poisoned.into_inner()),
                vec![2]
            );
        }
    }

    #[test]
    fn executes_file_ranges_in_schedule_order() {
        let path = unique_test_file("ordered");
        std::fs::write(&path, b"abcdefghijklmnop").unwrap();
        let mut reader = FileSegmentRangeReader::new();
        reader.register(7, &path);
        let schedule =
            SegmentReadScheduler::new(NonZeroUsize::new(2).unwrap(), NonZeroU64::new(4).unwrap())
                .schedule([
                    SegmentReadRange::new(7, 2, 8, NonZeroU64::new(4).unwrap()),
                    SegmentReadRange::new(7, 1, 0, NonZeroU64::new(4).unwrap()),
                ]);
        let mut payloads = Vec::new();

        let report = SegmentReadExecutor::new(NonZeroU64::new(8).unwrap())
            .execute(&reader, &schedule, |payload| {
                payloads.push(payload.bytes.to_vec());
                Ok::<(), std::convert::Infallible>(())
            })
            .unwrap();

        assert_eq!(payloads, vec![b"abcd".to_vec(), b"ijkl".to_vec()]);
        assert_eq!(report.wave_count, 1);
        assert_eq!(report.range_count, 2);
        assert_eq!(report.bytes_read, 8);
        assert_eq!(report.max_wave_bytes_read, 8);
        std::fs::remove_file(path).unwrap();
    }

    #[test]
    fn captured_file_survives_replacement_before_first_read_and_final_clone_drop() {
        let path = unique_test_file("captured-generation");
        let retired_path = path.with_extension("retired");
        std::fs::write(&path, b"original").unwrap();
        let mut reader = FileSegmentRangeReader::new();
        reader.register_file(7, &path, File::open(&path).unwrap());
        let retired = Arc::downgrade(reader.artifacts.get(&7).unwrap());
        let captured = reader.clone();
        std::fs::rename(&path, &retired_path).unwrap();
        std::fs::write(&path, b"replaced").unwrap();
        std::fs::remove_file(&retired_path).unwrap();
        let range = SegmentReadRange::new(7, 1, 0, NonZeroU64::new(8).unwrap())
            .with_content_digest(content_digest(b"original"));
        assert_eq!(&*captured.read_range(&range).unwrap(), b"original");
        let wrong_digest = range
            .clone()
            .with_content_digest(content_digest(b"replaced"));
        assert!(matches!(
            captured.read_range(&wrong_digest),
            Err(SegmentReadError::DigestMismatch { .. })
        ));
        reader.register_file(7, &path, File::open(&path).unwrap());
        assert_eq!(&*reader.read_range(&wrong_digest).unwrap(), b"replaced");
        drop(reader);
        std::fs::remove_file(path).unwrap();
        assert_eq!(&*captured.read_range(&range).unwrap(), b"original");
        assert!(retired.upgrade().is_some());
        drop(captured);
        assert!(retired.upgrade().is_none());
    }

    #[test]
    fn file_reader_reads_disjoint_ranges_concurrently_without_shared_cursor_state() {
        let path = unique_test_file("positioned-concurrent");
        let payload = (0..64u8).collect::<Vec<_>>();
        std::fs::write(&path, &payload).unwrap();
        let mut reader = FileSegmentRangeReader::new();
        reader.register(7, &path);
        let reader = Arc::new(reader);

        let outputs = std::thread::scope(|scope| {
            (0..16u64)
                .map(|index| {
                    let reader = Arc::clone(&reader);
                    scope.spawn(move || {
                        let range =
                            SegmentReadRange::new(7, index, index * 4, NonZeroU64::new(4).unwrap());
                        reader.read_range(&range).unwrap().to_vec()
                    })
                })
                .collect::<Vec<_>>()
                .into_iter()
                .map(|worker| worker.join().unwrap())
                .collect::<Vec<_>>()
        });

        for (index, output) in outputs.iter().enumerate() {
            assert_eq!(output, &payload[index * 4..index * 4 + 4]);
        }
        std::fs::remove_file(path).unwrap();
    }

    #[test]
    fn file_reader_reports_truncated_positioned_range_as_io_error() {
        let path = unique_test_file("positioned-truncated");
        std::fs::write(&path, b"short").unwrap();
        let mut reader = FileSegmentRangeReader::new();
        reader.register(7, &path);
        let range = SegmentReadRange::new(7, 1, 2, NonZeroU64::new(8).unwrap());

        let error = reader.read_range(&range).unwrap_err();
        assert!(matches!(
            &error,
            SegmentReadError::Io { source, .. }
                if source.kind() == std::io::ErrorKind::UnexpectedEof
        ));
        assert_eq!(
            error.source().unwrap().to_string(),
            "segment range ended before the admitted length"
        );
        std::fs::remove_file(path).unwrap();
    }

    #[test]
    fn elastic_scan_reads_transfer_and_retain_buffer_admission() {
        use hawdb_qos::unstable::{ElasticMemoryPolicy, ElasticMemoryPool};
        let n = |value| NonZeroU64::new(value).unwrap();
        let path = unique_test_file("elastic_read_buffer");
        std::fs::write(&path, b"pagenext").unwrap();
        let pool =
            ElasticMemoryPool::new(n(64 * 1024), n(1), NonZeroUsize::new(2).unwrap()).unwrap();
        let cache = SegmentCache::new_elastic(&pool, n(1), n(8), n(1)).unwrap();
        let mut reader = FileSegmentRangeReader::new().with_cache(
            cache.clone(),
            StoreId(9),
            ManifestGeneration(1),
        );
        reader.register(7, &path);
        let first =
            SegmentReadRange::new(7, 1, 0, n(4)).with_content_digest(content_digest(b"page"));
        let cached = reader.read_range_with_report(&first).unwrap();
        let cached_grant = pool.snapshot().granted_bytes;
        assert!(cached_grant > 4);
        let warm = reader.read_range_with_report(&first).unwrap();
        assert!(warm.cache_hit);
        assert_eq!(pool.snapshot().granted_bytes, cached_grant);
        let probe = cache.reserve_read_buffer(4).unwrap().unwrap();
        let payload_charge = probe.bytes();
        drop(probe);
        let competing_bytes = n(pool.snapshot().limit_bytes - cached_grant - payload_charge);
        let competitor = pool
            .request(
                ElasticMemoryPolicy::new(competing_bytes, competing_bytes, competing_bytes)
                    .unwrap(),
            )
            .unwrap()
            .try_admit()
            .unwrap()
            .unwrap();

        // A range without a digest cannot be cached, but still owns its bytes.
        let raw = SegmentReadRange::new(7, 2, 4, n(4));
        let uncached = reader.read_range_with_report(&raw).unwrap();
        assert_eq!(uncached.payload.as_ref(), b"next");
        assert_eq!(pool.snapshot().granted_bytes, pool.snapshot().limit_bytes);
        assert!(reader.read_range_with_report(&raw).is_err());
        drop(uncached);
        // Idle grants may remain cached; the released live bytes must be
        // immediately reusable without increasing the owner's hard limit.
        let recovered = reader.read_range_with_report(&raw).unwrap();
        assert_eq!(recovered.payload.as_ref(), b"next");
        drop(recovered);

        let corrupt = raw.clone().with_content_digest(content_digest(b"oops"));
        assert!(matches!(
            reader.read_range_with_report(&corrupt),
            Err(SegmentReadError::DigestMismatch { .. })
        ));
        assert_eq!(cache.snapshot().entry_count, 1);
        drop(reader.read_range_with_report(&raw).unwrap());
        drop((reader, cache, cached, competitor));
        assert_eq!(warm.payload.as_ref(), b"page");
        assert_eq!(pool.snapshot().granted_bytes, payload_charge);
        drop(warm);
        assert_eq!(pool.snapshot().granted_bytes, 0);
        std::fs::remove_file(path).unwrap();
    }

    #[test]
    fn file_reader_reuses_digest_verified_cache_by_generation() {
        let path = unique_test_file("cache_generation");
        std::fs::write(&path, b"first").unwrap();
        let cache = Arc::new(SegmentCache::new(64));
        let mut reader = FileSegmentRangeReader::new().with_cache(
            Arc::clone(&cache),
            StoreId(9),
            ManifestGeneration(1),
        );
        reader.register(7, &path);
        let first_bytes = b"first";
        let first_range = SegmentReadRange::new(7, 1, 0, NonZeroU64::new(5).unwrap())
            .with_content_digest(content_digest(first_bytes));
        let cold = reader.read_range_with_report(&first_range).unwrap();
        assert_eq!(&*cold.payload, first_bytes);
        assert!(!cold.cache_hit);
        assert!(cold.cache_miss);

        std::fs::write(&path, b"later").unwrap();
        let warm = reader.read_range_with_report(&first_range).unwrap();
        assert_eq!(&*warm.payload, first_bytes);
        assert!(warm.cache_hit);
        assert!(!warm.cache_miss);
        let snapshot = cache.snapshot();
        assert_eq!(snapshot.hit_count, 1);
        assert_eq!(snapshot.resident_bytes, 5);

        let mut next_reader = FileSegmentRangeReader::new().with_cache(
            Arc::clone(&cache),
            StoreId(9),
            ManifestGeneration(2),
        );
        next_reader.register(7, &path);
        let next_range = SegmentReadRange::new(7, 1, 0, NonZeroU64::new(5).unwrap())
            .with_content_digest(content_digest(b"later"));
        assert_eq!(&*next_reader.read_range(&next_range).unwrap(), b"later");
        assert_eq!(cache.snapshot().entry_count, 2);
        std::fs::remove_file(path).unwrap();
    }

    #[test]
    fn file_reader_fails_closed_on_manifest_digest_mismatch() {
        let path = unique_test_file("digest_mismatch");
        std::fs::write(&path, b"actual").unwrap();
        let cache = Arc::new(SegmentCache::new(64));
        let mut reader = FileSegmentRangeReader::new().with_cache(
            Arc::clone(&cache),
            StoreId(9),
            ManifestGeneration(1),
        );
        reader.register(7, &path);
        let range = SegmentReadRange::new(7, 1, 0, NonZeroU64::new(6).unwrap())
            .with_content_digest(content_digest(b"wanted"));

        let error = reader.read_range(&range).unwrap_err();
        assert!(matches!(error, SegmentReadError::DigestMismatch { .. }));
        assert_eq!(cache.snapshot().digest_mismatch_count, 1);
        std::fs::remove_file(path).unwrap();
    }

    #[test]
    fn cached_scan_payload_clones_pin_bytes_and_rejected_reads_stay_uncached() {
        let path = unique_test_file("tracked_cache_payload");
        std::fs::write(&path, b"pagenext").unwrap();
        let first = SegmentReadRange::new(7, 1, 0, NonZeroU64::new(4).unwrap())
            .with_content_digest(content_digest(b"page"));
        let next = SegmentReadRange::new(7, 2, 4, NonZeroU64::new(4).unwrap())
            .with_content_digest(content_digest(b"next"));
        for capacity in [0, 4] {
            let cache = Arc::new(SegmentCache::new(capacity));
            let mut reader = FileSegmentRangeReader::new().with_cache(
                Arc::clone(&cache),
                StoreId(9),
                ManifestGeneration(1),
            );
            reader.register(7, &path);
            let cold = reader.read_range_with_report(&first).unwrap();
            let clone = cold.clone();
            let delivered = SegmentReadPayload {
                range: first.clone(),
                bytes: clone.payload,
            };
            let delivered_clone = delivered.clone();
            assert_eq!(cold.payload.as_ptr(), delivered_clone.bytes.as_ptr());
            drop((cold, delivered));
            assert_eq!(cache.snapshot().pinned_bytes, capacity);
            let rejected = reader.read_range_with_report(&next).unwrap();
            assert_eq!(&*rejected.payload, b"next");
            assert!(rejected.cache_miss && !rejected.cache_hit);
            assert_eq!(cache.snapshot().resident_bytes, capacity);
            drop(delivered_clone);
            assert_eq!(cache.snapshot().pinned_bytes, 0);
            let admitted = reader.read_range_with_report(&next).unwrap();
            assert_eq!(admitted.payload, rejected.payload);
            assert_eq!(cache.snapshot().pinned_bytes, capacity);
            drop(admitted);
            // An uncached fallback must not pin a later resident copy.
            assert_eq!(cache.snapshot().pinned_bytes, 0);
            assert_eq!(&*rejected.payload, b"next");
        }
        std::fs::remove_file(path).unwrap();
    }

    #[test]
    fn failed_scan_consumer_releases_every_cached_payload_in_the_wave() {
        let path = unique_test_file("tracked_cache_consumer_failure");
        std::fs::write(&path, b"pagenext").unwrap();
        let cache = Arc::new(SegmentCache::new(8));
        let mut reader = FileSegmentRangeReader::new().with_cache(
            Arc::clone(&cache),
            StoreId(9),
            ManifestGeneration(1),
        );
        reader.register(7, &path);
        let schedule = SegmentReadScheduler::new(NonZeroUsize::new(2).unwrap(), NonZeroU64::MIN)
            .schedule([
                SegmentReadRange::new(7, 1, 0, NonZeroU64::new(4).unwrap())
                    .with_content_digest(content_digest(b"page")),
                SegmentReadRange::new(7, 2, 4, NonZeroU64::new(4).unwrap())
                    .with_content_digest(content_digest(b"next")),
            ]);
        assert_eq!(schedule.wave_count(), 1);
        let result = SegmentReadExecutor::new(NonZeroU64::new(8).unwrap()).execute(
            &reader,
            &schedule,
            |payload| {
                assert_eq!(&*payload.bytes, b"page");
                assert_eq!(cache.snapshot().pinned_bytes, 8);
                Err("consumer stopped")
            },
        );
        assert!(matches!(
            result,
            Err(SegmentReadExecutionError::Consume("consumer stopped"))
        ));
        assert_eq!(cache.snapshot().pinned_bytes, 0);
        assert_eq!(cache.snapshot().reclaimable_bytes, 8);
        std::fs::remove_file(path).unwrap();
    }

    #[test]
    fn rejects_wave_before_allocating_over_budget_payloads() {
        let schedule =
            SegmentReadScheduler::new(NonZeroUsize::new(2).unwrap(), NonZeroU64::new(8).unwrap())
                .schedule([
                    SegmentReadRange::new(1, 1, 0, NonZeroU64::new(8).unwrap()),
                    SegmentReadRange::new(2, 2, 0, NonZeroU64::new(8).unwrap()),
                ]);
        let reader = FileSegmentRangeReader::new();

        let error = SegmentReadExecutor::new(NonZeroU64::new(8).unwrap())
            .execute(
                &reader,
                &schedule,
                |_| Ok::<_, std::convert::Infallible>(()),
            )
            .unwrap_err();

        assert!(matches!(
            error,
            SegmentReadExecutionError::Read(SegmentReadError::WaveBudgetExceeded {
                wave_index: 0,
                scheduled_bytes: 16,
                max_wave_bytes: 8,
            })
        ));
    }

    #[test]
    fn byte_budgeted_schedule_executes_ranges_in_separate_waves() {
        let path = unique_test_file("byte_budgeted");
        std::fs::write(&path, b"abcdefghijklmnop").unwrap();
        let mut reader = FileSegmentRangeReader::new();
        reader.register(7, &path);
        let schedule =
            SegmentReadScheduler::new(NonZeroUsize::new(2).unwrap(), NonZeroU64::new(8).unwrap())
                .schedule_with_wave_budget(
                    [
                        SegmentReadRange::new(7, 1, 0, NonZeroU64::new(8).unwrap()),
                        SegmentReadRange::new(7, 2, 8, NonZeroU64::new(8).unwrap()),
                    ],
                    NonZeroU64::new(8).unwrap(),
                );
        let mut payloads = Vec::new();

        let report = SegmentReadExecutor::new(NonZeroU64::new(8).unwrap())
            .execute(&reader, &schedule, |payload| {
                payloads.push(payload.bytes.to_vec());
                Ok::<(), std::convert::Infallible>(())
            })
            .unwrap();

        assert_eq!(payloads, vec![b"abcdefgh".to_vec(), b"ijklmnop".to_vec()]);
        assert_eq!(report.wave_count, 2);
        assert_eq!(report.max_wave_bytes_read, 8);
        std::fs::remove_file(path).unwrap();
    }

    #[test]
    fn execution_control_stops_before_scheduling_the_next_wave() {
        let path = unique_test_file("controlled-stop");
        std::fs::write(&path, b"abcdefghijklmnop").unwrap();
        let mut reader = FileSegmentRangeReader::new();
        reader.register(7, &path);
        let schedule =
            SegmentReadScheduler::new(NonZeroUsize::new(2).unwrap(), NonZeroU64::new(8).unwrap())
                .schedule_with_wave_budget(
                    [
                        SegmentReadRange::new(7, 1, 0, NonZeroU64::new(8).unwrap()),
                        SegmentReadRange::new(7, 2, 8, NonZeroU64::new(8).unwrap()),
                    ],
                    NonZeroU64::new(8).unwrap(),
                );
        let mut payloads = Vec::new();

        let report = SegmentReadExecutor::new(NonZeroU64::new(8).unwrap())
            .execute_control(&reader, &schedule, |payload| {
                payloads.push(payload.bytes.to_vec());
                Ok::<_, std::convert::Infallible>(SegmentReadControl::Stop)
            })
            .unwrap();

        assert_eq!(payloads, vec![b"abcdefgh".to_vec()]);
        assert_eq!(report.wave_count, 1);
        assert_eq!(report.range_count, 1);
        assert_eq!(report.bytes_read, 8);
        std::fs::remove_file(path).unwrap();
    }

    #[test]
    fn execution_report_accounts_for_the_entire_wave_before_consumer_stop() {
        let path = unique_test_file("controlled-wave-accounting");
        std::fs::write(&path, b"abcdefghijklmnop").unwrap();
        let mut reader = FileSegmentRangeReader::new();
        reader.register(7, &path);
        reader.register(8, &path);
        let schedule =
            SegmentReadScheduler::new(NonZeroUsize::new(2).unwrap(), NonZeroU64::new(4).unwrap())
                .schedule_with_wave_budget(
                    [
                        SegmentReadRange::new(7, 1, 0, NonZeroU64::new(4).unwrap()),
                        SegmentReadRange::new(8, 2, 4, NonZeroU64::new(4).unwrap()),
                    ],
                    NonZeroU64::new(8).unwrap(),
                );
        assert_eq!(schedule.wave_count(), 1);
        let mut payloads = Vec::new();

        let report = SegmentReadExecutor::new(NonZeroU64::new(8).unwrap())
            .execute_control(&reader, &schedule, |payload| {
                payloads.push(payload.bytes.to_vec());
                Ok::<_, std::convert::Infallible>(SegmentReadControl::Stop)
            })
            .unwrap();

        assert_eq!(payloads, vec![b"abcd".to_vec()]);
        assert_eq!(report.wave_count, 1);
        assert_eq!(report.range_count, 2);
        assert_eq!(report.bytes_read, 8);
        assert_eq!(report.max_wave_bytes_read, 8);
        std::fs::remove_file(path).unwrap();
    }

    #[test]
    fn controlled_reader_stops_between_io_waves() {
        let path = unique_test_file("cancelled");
        std::fs::write(&path, b"abcdefgh").unwrap();
        let mut reader = FileSegmentRangeReader::new();
        reader.register(1, &path);
        let schedule = SegmentReadScheduler::new(NonZeroUsize::MIN, NonZeroU64::new(4).unwrap())
            .schedule([
                SegmentReadRange::new(1, 1, 0, NonZeroU64::new(4).unwrap()),
                SegmentReadRange::new(1, 2, 4, NonZeroU64::new(4).unwrap()),
            ]);
        let token = RuntimeCancellationToken::new();
        let context = RuntimeTaskContext::without_deadline(token.clone());
        let mut consumed = 0usize;

        let result = SegmentReadExecutor::new(NonZeroU64::new(4).unwrap()).execute_with_context(
            &reader,
            &schedule,
            &context,
            |_| {
                consumed += 1;
                token.cancel();
                Ok::<(), std::convert::Infallible>(())
            },
        );

        assert!(matches!(
            result,
            Err(SegmentReadExecutionError::Stopped(
                RuntimeCancellationReason::Cancelled
            ))
        ));
        assert_eq!(consumed, 1);
        std::fs::remove_file(path).unwrap();
    }

    #[test]
    fn file_reader_errors_do_not_expose_registered_paths() {
        let path = unique_test_file("short");
        std::fs::write(&path, b"short").unwrap();
        let mut reader = FileSegmentRangeReader::new();
        reader.register(9, &path);
        let range = SegmentReadRange::new(9, 1, 2, NonZeroU64::new(8).unwrap());

        let error = reader.read_range(&range).unwrap_err();

        assert_eq!(
            error.to_string(),
            "segment artifact 9 range read failed at offset 2 for 8 bytes: segment range ended before the admitted length"
        );
        assert!(!error.to_string().contains(path.to_string_lossy().as_ref()));
        std::fs::remove_file(path).unwrap();
    }

    fn unique_test_file(name: &str) -> PathBuf {
        let nonce = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        std::env::temp_dir().join(format!(
            "hawdb_storage_segment_reader_{name}_{}_{}",
            std::process::id(),
            nonce
        ))
    }

    #[cfg(unix)]
    #[test]
    fn registration_retries_after_current_directory_resolution_failure() {
        const CHILD_MARKER: &str = "HAWDB_READER_REGISTRATION_RETRY_CHILD";
        if std::env::var_os(CHILD_MARKER).is_none() {
            let status = std::process::Command::new(std::env::current_exe().unwrap())
                .args(["--exact", "scan::reader::tests::registration_retries_after_current_directory_resolution_failure", "--nocapture", "--test-threads=1"])
                .env(CHILD_MARKER, "1").status().unwrap();
            assert!(status.success());
            return;
        }
        // Isolate the process-wide cwd fault from other parallel tests.
        let original = std::env::current_dir().unwrap();
        let directory = unique_test_file("registration-retry");
        let removed = directory.join("removed");
        std::fs::create_dir_all(&removed).unwrap();
        std::env::set_current_dir(&removed).unwrap();
        std::fs::remove_dir(&removed).unwrap();
        assert!(std::env::current_dir().is_err());
        let mut reader = FileSegmentRangeReader::new();
        reader.register(7, "artifact");
        let range = SegmentReadRange::new(7, 1, 0, NonZeroU64::new(4).unwrap());
        assert!(reader.read_range(&range).is_err());
        std::env::set_current_dir(&directory).unwrap();
        std::fs::write("artifact", b"data").unwrap();
        let bytes = reader.read_range(&range).unwrap();
        assert_eq!(bytes.as_ref(), b"data");
        drop(reader);
        std::env::set_current_dir(original).unwrap();
        std::fs::remove_dir_all(directory).unwrap();
    }
}
