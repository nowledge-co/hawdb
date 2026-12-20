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

use crate::binding::Binding;
use crate::kernel::{ensure_operator_item_fits, OperatorMemoryTracker, SpillBudgetTracker};
use crate::QueryMemoryLease;
use hawdb_core::{HawDBError, LabelId, RelTypeId, Result, Value};
use hawdb_storage_contracts::{NodeId, NodeRecord, RelId, RelRecord};
use pool::{process_marker, RunLease, SPILL_FILE_PREFIX, SPILL_FILE_SUFFIX};
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::io::{BufRead, BufReader, BufWriter, Cursor, ErrorKind, Read, Write};
use std::num::NonZeroUsize;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, OnceLock};

mod compaction;
pub(crate) mod pool;
mod sort_keys;
pub(crate) mod workspace;

pub(crate) use compaction::{
    compact_runs_serial, compact_runs_with_memory, default_compaction_worker_limit,
    CompactionMemory,
};
pub use pool::SpillPoolSnapshot;
pub(crate) use pool::{spill_pool_snapshot, SpillPool, SpillWriteReservation};

const MAX_SPILL_RECORD_BYTES: usize = 1024 * 1024 * 1024;
const MAX_VALUE_DEPTH: usize = 64;
const MAX_SPILL_KEY_DICT_ENTRIES: usize = 4096;
const MAX_SPILL_KEY_DICT_BYTES: usize = 256 * 1024;
const SPILL_KEY_TAG_DICT: u8 = 0;
const SPILL_KEY_TAG_INLINE: u8 = 1;
pub(crate) const SPILL_IO_BUFFER_BYTES: usize = 8 * 1024;
static NEXT_SPILL_ID: AtomicU64 = AtomicU64::new(0);
const MAX_SPILL_OPERATOR_NAME_BYTES: usize = 64;

fn spill_io_error(action: &str, path: &std::path::Path, error: std::io::Error) -> HawDBError {
    match hawdb_core::error::file_descriptor_error(&error) {
        Some(error) => HawDBError::FileDescriptors(error),
        None => HawDBError::Execution(format!("failed to {action} '{}': {error}", path.display())),
    }
}

#[derive(Debug)]
pub(crate) struct SpillKeyDict {
    strings: Box<[Arc<str>]>,
    _lease: Option<QueryMemoryLease>,
}

const MAX_SHARED_SLICE_DICT_LEN: usize = 16;

#[derive(Clone, Copy)]
enum SpillKeyLookup<'a> {
    Map(&'a HashMap<Arc<str>, u32>),
    Slice(&'a [Arc<str>]),
}

impl SpillKeyLookup<'_> {
    #[inline]
    fn get(self, key: &str) -> Option<u32> {
        match self {
            Self::Map(map) => map.get(key).copied(),
            Self::Slice(slice) => slice
                .iter()
                .position(|s| s.as_ref() == key)
                .map(|idx| idx as u32),
        }
    }

    #[inline]
    fn contains_key(self, key: &str) -> bool {
        self.get(key).is_some()
    }
}

impl SpillKeyDict {
    fn as_slice(&self) -> &[Arc<str>] {
        &self.strings
    }

    fn matches_prefix(&self, src: &[Arc<str>]) -> bool {
        self.strings.len() >= src.len()
            && self
                .strings
                .iter()
                .zip(src.iter())
                .all(|(lhs, rhs)| lhs == rhs)
    }
}

#[derive(Default)]
struct SpillKeyDictBuilder {
    ids: HashMap<Arc<str>, u32>,
    strings: Vec<Arc<str>>,
    total_bytes: usize,
    arc_bytes: usize,
    lease: Option<QueryMemoryLease>,
    admission_exhausted: bool,
    last_verified_prefix: Option<std::sync::Weak<SpillKeyDict>>,
}

impl SpillKeyDictBuilder {
    fn new(lease: Option<QueryMemoryLease>) -> Self {
        Self {
            lease,
            ..Self::default()
        }
    }

    #[inline]
    fn arc_str_heap_bytes(len: usize) -> usize {
        // ArcInner header (strong + weak atomic counts) plus UTF-8 payload.
        (2 * std::mem::size_of::<usize>()).saturating_add(len)
    }

    fn map_table_bytes(entries: usize) -> usize {
        if entries == 0 {
            return 0;
        }
        let buckets = entries
            .saturating_mul(8)
            .saturating_div(7)
            .saturating_add(1)
            .checked_next_power_of_two()
            .unwrap_or(usize::MAX / 64)
            .max(4);
        buckets
            .saturating_mul(std::mem::size_of::<(Arc<str>, u32)>().saturating_add(1))
            .saturating_add(64)
    }

    fn builder_memory_bound(&self, next_key_len: usize) -> usize {
        let next_len = self.strings.len().saturating_add(1);
        let cur_vec_cap = self.strings.capacity();
        let vec_bytes = if self.strings.len() == cur_vec_cap {
            let next_cap = cur_vec_cap.saturating_mul(2).max(4);
            cur_vec_cap
                .saturating_add(next_cap)
                .saturating_mul(std::mem::size_of::<Arc<str>>())
        } else {
            cur_vec_cap.saturating_mul(std::mem::size_of::<Arc<str>>())
        };
        let cur_map_cap = self.ids.capacity();
        let map_bytes = if self.ids.len() == cur_map_cap {
            Self::map_table_bytes(cur_map_cap).saturating_add(Self::map_table_bytes(
                next_len.max(cur_map_cap.saturating_mul(2)),
            ))
        } else {
            Self::map_table_bytes(cur_map_cap)
        };
        let string_bytes = self
            .arc_bytes
            .saturating_add(Self::arc_str_heap_bytes(next_key_len));
        std::mem::size_of::<SpillKeyDict>()
            .saturating_add(2 * std::mem::size_of::<usize>())
            .saturating_add(vec_bytes)
            .saturating_add(map_bytes)
            .saturating_add(string_bytes)
    }

    fn intern(&mut self, key: &str) {
        if self.admission_exhausted
            || self.ids.contains_key(key)
            || self.strings.len() >= MAX_SPILL_KEY_DICT_ENTRIES
            || self.total_bytes.saturating_add(key.len()) > MAX_SPILL_KEY_DICT_BYTES
        {
            return;
        }
        if self.lease.is_some() {
            let required = self.builder_memory_bound(key.len());
            if let Some(lease) = &mut self.lease
                && required > lease.bytes()
                && !lease.try_grow_opportunistic(required - lease.bytes())
            {
                self.admission_exhausted = true;
                return;
            }
        }
        let id = self.strings.len() as u32;
        self.total_bytes = self.total_bytes.saturating_add(key.len());
        self.arc_bytes = self
            .arc_bytes
            .saturating_add(Self::arc_str_heap_bytes(key.len()));
        let owned: Arc<str> = Arc::from(key);
        self.strings.push(Arc::clone(&owned));
        self.ids.insert(owned, id);
    }

    fn intern_arc(&mut self, key: &Arc<str>) {
        if self.admission_exhausted
            || self.ids.contains_key(key.as_ref())
            || self.strings.len() >= MAX_SPILL_KEY_DICT_ENTRIES
            || self.total_bytes.saturating_add(key.len()) > MAX_SPILL_KEY_DICT_BYTES
        {
            return;
        }
        if self.lease.is_some() {
            let required = self.builder_memory_bound(key.len());
            if let Some(lease) = &mut self.lease
                && required > lease.bytes()
                && !lease.try_grow_opportunistic(required - lease.bytes())
            {
                self.admission_exhausted = true;
                return;
            }
        }
        let id = self.strings.len() as u32;
        self.total_bytes = self.total_bytes.saturating_add(key.len());
        self.arc_bytes = self
            .arc_bytes
            .saturating_add(Self::arc_str_heap_bytes(key.len()));
        self.strings.push(Arc::clone(key));
        self.ids.insert(Arc::clone(key), id);
    }

    fn freeze(mut self) -> Arc<SpillKeyDict> {
        drop(self.ids);
        let strings = self.strings.into_boxed_slice();
        if let Some(lease) = &mut self.lease {
            let retained = std::mem::size_of::<SpillKeyDict>()
                .saturating_add(2 * std::mem::size_of::<usize>())
                .saturating_add(
                    strings
                        .len()
                        .saturating_mul(std::mem::size_of::<Arc<str>>()),
                )
                .saturating_add(self.arc_bytes);
            lease.shrink(lease.bytes().saturating_sub(retained));
        }
        Arc::new(SpillKeyDict {
            strings,
            _lease: self.lease,
        })
    }

    fn intern_value_map(&mut self, values: &BTreeMap<String, Value>, depth: usize) {
        if depth >= MAX_VALUE_DEPTH {
            return;
        }
        for (k, v) in values {
            self.intern(k);
            self.intern_value(v, depth + 1);
        }
    }

    fn intern_value(&mut self, value: &Value, depth: usize) {
        if depth >= MAX_VALUE_DEPTH {
            return;
        }
        match value {
            Value::List(items) => {
                for item in items {
                    self.intern_value(item, depth + 1);
                }
            }
            Value::Map(map) => self.intern_value_map(map, depth + 1),
            _ => {}
        }
    }

    fn intern_binding(&mut self, binding: &Binding) {
        self.intern_value_map(&binding.values, 0);
        for (name, node) in &binding.nodes {
            self.intern(name);
            self.intern_value_map(&node.properties, 0);
        }
        for (name, rel) in &binding.relationships {
            self.intern(name);
            self.intern_value_map(&rel.properties, 0);
        }
    }

    fn adopt(&mut self, src: &[Arc<str>]) {
        for key in src {
            self.intern_arc(key);
        }
    }

    fn matches_prefix(&self, src: &[Arc<str>]) -> bool {
        self.strings.len() >= src.len()
            && self
                .strings
                .iter()
                .zip(src.iter())
                .all(|(lhs, rhs)| lhs == rhs)
    }

    fn matches_prefix_arc(&mut self, src: &Arc<SpillKeyDict>) -> bool {
        if self
            .last_verified_prefix
            .as_ref()
            .and_then(std::sync::Weak::upgrade)
            .is_some_and(|cached| Arc::ptr_eq(&cached, src))
        {
            return true;
        }
        if self.matches_prefix(src.as_slice()) {
            self.last_verified_prefix = Some(Arc::downgrade(src));
            true
        } else {
            false
        }
    }
}

pub struct SpillRun {
    lease: Arc<RunLease>,
    memory: Arc<RunMemory>,
}

// Ephemeral bounds collected while producing a run; never persisted or inferred
// from file lengths. Codecs without a mapped-row bound use serial admission.
#[derive(Debug, Default)]
struct RunMemory {
    record: AtomicUsize,
    staging: AtomicUsize,
    sort_key: AtomicUsize,
    key_dict: OnceLock<Arc<SpillKeyDict>>,
    _metadata: Option<QueryMemoryLease>,
}

impl SpillRun {
    pub(crate) fn random_reader(
        &self,
    ) -> Result<Box<dyn hawdb_storage_contracts::spill_io::SpillRandomRead>> {
        let context = self.lease.file_descriptors();
        let memory = self
            .memory
            ._metadata
            .as_ref()
            .map(|lease| {
                let bytes = context.random_reader_heap_bytes().ok_or_else(|| {
                    HawDBError::Execution(
                        "random spill reader has no memory footprint contract".into(),
                    )
                })?;
                lease.reserve_related(
                    bytes.saturating_add(std::mem::size_of::<AdmittedRandomReader>()),
                )
            })
            .transpose()?;
        let file = context
            .open_random_read(self.lease.path())
            .map_err(|error| spill_io_error("open indexed spill run", self.lease.path(), error))?;
        Ok(Box::new(AdmittedRandomReader {
            file,
            _run: Arc::clone(&self.lease),
            _memory: memory,
        }))
    }

    pub(crate) fn metadata_bytes(pool: &SpillPool, operator: &str) -> usize {
        Self::metadata_bound(pool, operator.len().min(MAX_SPILL_OPERATOR_NAME_BYTES))
    }

    pub(crate) fn max_metadata_bytes(pool: &SpillPool) -> usize {
        Self::metadata_bound(pool, MAX_SPILL_OPERATOR_NAME_BYTES)
    }

    fn metadata_bound(pool: &SpillPool, operator_bytes: usize) -> usize {
        let name = SPILL_FILE_PREFIX
            .len()
            .saturating_add(process_marker().len())
            .saturating_add(operator_bytes)
            .saturating_add(22)
            .saturating_add(SPILL_FILE_SUFFIX.len());
        let path = pool
            .directory()
            .as_os_str()
            .len()
            .saturating_add(name)
            .saturating_add(1);
        // Include Arc headers and peak path construction, not only the retained
        // path. Double capacity covers PathBuf's geometric growth while joining.
        std::mem::size_of::<RunLease>()
            .saturating_add(std::mem::size_of::<RunMemory>())
            .saturating_add(4 * std::mem::size_of::<usize>())
            .saturating_add(operator_bytes.saturating_mul(2).max(8))
            .saturating_add(name.saturating_mul(2))
            .saturating_add(path.saturating_mul(if cfg!(windows) { 4 } else { 2 }))
    }

    pub(crate) fn flushed_bytes(&self) -> u64 {
        self.lease.flushed_bytes()
    }

    pub(crate) fn merge_record_bytes(&self) -> usize {
        self.memory.record.load(Ordering::Relaxed)
    }

    pub(crate) fn staging_bytes(&self) -> usize {
        self.memory.staging.load(Ordering::Relaxed)
    }

    pub(crate) fn sort_key_bytes(&self) -> usize {
        self.memory.sort_key.load(Ordering::Relaxed)
    }

    pub(crate) fn create_with_admission(
        pool: SpillPool,
        operator: &str,
        buffer_bytes: NonZeroUsize,
        memory: Option<workspace::SpillWorkspaceMemory>,
        metadata: Option<QueryMemoryLease>,
        shared_key_dict: Arc<std::sync::Mutex<std::sync::Weak<SpillKeyDict>>>,
    ) -> Result<(Self, SpillWriter)> {
        pool.begin_run(operator)?;
        let safe_operator: String = operator
            .chars()
            .take(MAX_SPILL_OPERATOR_NAME_BYTES)
            .map(|character| {
                if character.is_ascii_alphanumeric() || character == '-' {
                    character
                } else {
                    '-'
                }
            })
            .collect();
        for _ in 0..32 {
            let id = NEXT_SPILL_ID.fetch_add(1, Ordering::Relaxed);
            let path = pool.directory().join(format!(
                "{SPILL_FILE_PREFIX}{}-{safe_operator}-{id}{SPILL_FILE_SUFFIX}",
                process_marker()
            ));
            match pool.file_descriptors().open_create_new_write(&path) {
                Ok(file) => {
                    drop(safe_operator);
                    let metadata = metadata.map(|mut metadata| {
                        let retained = std::mem::size_of::<RunLease>()
                            .saturating_add(std::mem::size_of::<RunMemory>())
                            .saturating_add(4 * std::mem::size_of::<usize>())
                            .saturating_add(path.capacity().saturating_mul(if cfg!(windows) {
                                2
                            } else {
                                1
                            }));
                        metadata.shrink(metadata.bytes().saturating_sub(retained));
                        metadata
                    });
                    // The file wrapper keeps admission through BufWriter's
                    // final flush/drop without enlarging every SpillWriter.
                    let file: Box<dyn Write + Send> = match memory {
                        Some(memory) => Box::new(AdmittedSpillFile {
                            file,
                            _memory: memory,
                        }),
                        None => file,
                    };
                    let dict_lease = metadata
                        .as_ref()
                        .map(|lease| lease.reserve_related(0))
                        .transpose()?;
                    let shared_dict = metadata.as_ref().and_then(|_| {
                        shared_key_dict
                            .lock()
                            .unwrap_or_else(|poisoned| poisoned.into_inner())
                            .upgrade()
                    });
                    let memory = Arc::new(RunMemory {
                        _metadata: metadata,
                        ..RunMemory::default()
                    });
                    let lease = Arc::new(RunLease::new(path, pool, Arc::clone(&memory)));
                    return Ok((
                        Self {
                            lease: Arc::clone(&lease),
                            memory: Arc::clone(&memory),
                        },
                        SpillWriter {
                            writer: BufWriter::with_capacity(buffer_bytes.get(), file),
                            lease,
                            memory,
                            key_dict: SpillWriterKeyDict::Unstarted {
                                shared_candidate: shared_dict,
                                lease: dict_lease,
                            },
                            shared_key_dict_slot: shared_key_dict,
                        },
                    ));
                }
                Err(error) if error.kind() == ErrorKind::AlreadyExists => continue,
                Err(error) => {
                    pool.cancel_run();
                    return Err(spill_io_error("create spill run", &path, error));
                }
            }
        }
        pool.cancel_run();
        Err(HawDBError::Execution(
            "failed to allocate a unique spill run path".to_string(),
        ))
    }

    pub fn reader(&self) -> Result<SpillReader> {
        self.reader_with_buffer_bytes(
            NonZeroUsize::new(SPILL_IO_BUFFER_BYTES).expect("spill buffer is non-zero"),
        )
    }

    pub(crate) fn reader_with_buffer_bytes(
        &self,
        buffer_bytes: NonZeroUsize,
    ) -> Result<SpillReader> {
        self.reader_with_context(buffer_bytes, self.lease.file_descriptors())
    }

    pub(crate) fn reader_with_context(
        &self,
        buffer_bytes: NonZeroUsize,
        context: &hawdb_storage_contracts::spill_io::SpillIoContext,
    ) -> Result<SpillReader> {
        let file = context
            .open_read(self.lease.path())
            .map_err(|error| spill_io_error("open spill run", self.lease.path(), error))?;
        Ok(SpillReader {
            reader: BufReader::with_capacity(buffer_bytes.get(), file),
            _lease: Arc::clone(&self.lease),
            key_dict: self.memory.key_dict.get().cloned(),
        })
    }
}

struct AdmittedSpillFile {
    file: Box<dyn Write + Send>,
    _memory: workspace::SpillWorkspaceMemory,
}

struct AdmittedRandomReader {
    file: Box<dyn hawdb_storage_contracts::spill_io::SpillRandomRead>,
    _run: Arc<RunLease>,
    _memory: Option<QueryMemoryLease>,
}

impl Read for AdmittedRandomReader {
    fn read(&mut self, bytes: &mut [u8]) -> std::io::Result<usize> {
        self.file.read(bytes)
    }
}

impl std::io::Seek for AdmittedRandomReader {
    fn seek(&mut self, position: std::io::SeekFrom) -> std::io::Result<u64> {
        self.file.seek(position)
    }
}

impl Write for AdmittedSpillFile {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        self.file.write(bytes)
    }
    fn flush(&mut self) -> std::io::Result<()> {
        self.file.flush()
    }
    fn write_vectored(&mut self, bytes: &[std::io::IoSlice<'_>]) -> std::io::Result<usize> {
        self.file.write_vectored(bytes)
    }
}

enum SpillRecordWriteMode {
    /// Input record's payload already uses a compatible dictionary prefix (or
    /// both source and destination are inline), so copy payload bytes verbatim.
    CopyPayload,
    /// Input record must be remapped using the writer's active dictionary.
    Remap,
}

/// Explicit dictionary lifecycle for a single `SpillWriter`.
///
/// Encoding the writer's dictionary state as a flat enum makes impossible flag
/// combinations unrepresentable and drops any partial builder lease immediately
/// when tight-budget prefix promotion falls back to `FrozenShared`.
enum SpillWriterKeyDict {
    /// No records written yet; elastic writers may carry an operator-shared
    /// dictionary candidate from an earlier run.
    Unstarted {
        shared_candidate: Option<Arc<SpillKeyDict>>,
        lease: Option<QueryMemoryLease>,
    },
    /// Run emits all keys inline with no dictionary.
    Inline,
    /// Run reuses an existing frozen dictionary; may still promote to
    /// `Building` by copying the prefix if a later record introduces unseen keys.
    Shared {
        dict: Arc<SpillKeyDict>,
        lease: Option<QueryMemoryLease>,
    },
    /// Run reuses an existing frozen dictionary after tight budget refused
    /// prefix promotion; unseen keys encode inline with no further retries.
    FrozenShared(Arc<SpillKeyDict>),
    /// Run builds its own dictionary (and publishes it on finish in elastic mode).
    Building(SpillKeyDictBuilder),
}

impl SpillWriterKeyDict {
    fn activate_shared_if_unstarted(&mut self) {
        if matches!(
            self,
            Self::Unstarted {
                shared_candidate: Some(_),
                ..
            }
        ) {
            let Self::Unstarted {
                shared_candidate: Some(dict),
                lease,
            } = std::mem::replace(self, Self::Inline)
            else {
                unreachable!()
            };
            *self = Self::Shared { dict, lease };
        }
    }

    fn promote_for_binding(&mut self, binding: &Binding) {
        let next = match std::mem::replace(self, Self::Inline) {
            Self::Unstarted { lease, .. } => {
                // Nothing has been emitted yet, so a fresh run without a
                // matching shared dictionary starts with its own keys.
                let mut builder = SpillKeyDictBuilder::new(lease);
                builder.intern_binding(binding);
                if !builder.strings.is_empty() || !builder.admission_exhausted {
                    Self::Building(builder)
                } else {
                    Self::Inline
                }
            }
            Self::Inline => Self::Inline,
            Self::Shared { dict, lease } => {
                // Preserve already-written dict IDs as exact prefix before
                // extending with new keys.
                let mut builder = SpillKeyDictBuilder::new(lease);
                builder.adopt(dict.as_slice());
                if builder.matches_prefix(dict.as_slice()) {
                    builder.intern_binding(binding);
                    Self::Building(builder)
                } else {
                    // Tight budget refused copying the shared prefix;
                    // dropping `builder` immediately releases any partial
                    // lease, and `FrozenShared` encodes unknown keys inline
                    // without per-row retry storms.
                    Self::FrozenShared(dict)
                }
            }
            Self::FrozenShared(dict) => Self::FrozenShared(dict),
            Self::Building(mut builder) => {
                builder.intern_binding(binding);
                Self::Building(builder)
            }
        };
        *self = next;
    }

    fn prepare_for_binding_record(
        &mut self,
        src_dict: Option<&Arc<SpillKeyDict>>,
    ) -> SpillRecordWriteMode {
        let (next, mode) = match (std::mem::replace(self, Self::Inline), src_dict) {
            (Self::Unstarted { .. }, None) => (Self::Inline, SpillRecordWriteMode::CopyPayload),
            (
                Self::Unstarted {
                    shared_candidate: Some(shared),
                    lease,
                },
                Some(src_arc),
            ) if Arc::ptr_eq(&shared, src_arc) || shared.matches_prefix(src_arc.as_slice()) => (
                Self::Shared {
                    dict: shared,
                    lease,
                },
                SpillRecordWriteMode::CopyPayload,
            ),
            (Self::Unstarted { lease, .. }, Some(src_arc)) => {
                let mut builder = SpillKeyDictBuilder::new(lease);
                builder.adopt(src_arc.as_slice());
                if builder.matches_prefix(src_arc.as_slice()) {
                    (Self::Building(builder), SpillRecordWriteMode::CopyPayload)
                } else if !builder.strings.is_empty() {
                    (Self::Building(builder), SpillRecordWriteMode::Remap)
                } else {
                    (Self::Inline, SpillRecordWriteMode::Remap)
                }
            }
            (Self::Inline, None) => (Self::Inline, SpillRecordWriteMode::CopyPayload),
            (Self::Inline, Some(_)) => (Self::Inline, SpillRecordWriteMode::Remap),
            (Self::Shared { dict, lease }, None) => {
                (Self::Shared { dict, lease }, SpillRecordWriteMode::Remap)
            }
            (Self::Shared { dict, lease }, Some(src_arc))
                if Arc::ptr_eq(&dict, src_arc) || dict.matches_prefix(src_arc.as_slice()) =>
            {
                (
                    Self::Shared { dict, lease },
                    SpillRecordWriteMode::CopyPayload,
                )
            }
            (Self::Shared { dict, lease }, Some(src_arc)) => {
                let mut builder = SpillKeyDictBuilder::new(lease);
                builder.adopt(dict.as_slice());
                if builder.matches_prefix(dict.as_slice()) {
                    builder.adopt(src_arc.as_slice());
                    let mode = if builder.matches_prefix(src_arc.as_slice()) {
                        SpillRecordWriteMode::CopyPayload
                    } else {
                        SpillRecordWriteMode::Remap
                    };
                    (Self::Building(builder), mode)
                } else {
                    (Self::FrozenShared(dict), SpillRecordWriteMode::Remap)
                }
            }
            (Self::FrozenShared(dict), None) => {
                (Self::FrozenShared(dict), SpillRecordWriteMode::Remap)
            }
            (Self::FrozenShared(dict), Some(src_arc))
                if Arc::ptr_eq(&dict, src_arc) || dict.matches_prefix(src_arc.as_slice()) =>
            {
                (Self::FrozenShared(dict), SpillRecordWriteMode::CopyPayload)
            }
            (Self::FrozenShared(dict), Some(_)) => {
                (Self::FrozenShared(dict), SpillRecordWriteMode::Remap)
            }
            (Self::Building(builder), None) => {
                (Self::Building(builder), SpillRecordWriteMode::Remap)
            }
            (Self::Building(mut builder), Some(src_arc)) => {
                if builder.matches_prefix_arc(src_arc) {
                    (Self::Building(builder), SpillRecordWriteMode::CopyPayload)
                } else {
                    builder.adopt(src_arc.as_slice());
                    (Self::Building(builder), SpillRecordWriteMode::Remap)
                }
            }
        };
        *self = next;
        mode
    }

    fn mark_raw_payload_written(&mut self) {
        if matches!(self, Self::Unstarted { .. }) {
            *self = Self::Inline;
        }
    }

    fn lookup(&self) -> Option<SpillKeyLookup<'_>> {
        match self {
            Self::Unstarted { .. } | Self::Inline => None,
            Self::Shared { dict, .. } | Self::FrozenShared(dict) => {
                Some(SpillKeyLookup::Slice(dict.as_slice()))
            }
            Self::Building(builder) => Some(SpillKeyLookup::Map(&builder.ids)),
        }
    }

    fn finish(
        self,
        publish_slot: Option<&std::sync::Mutex<std::sync::Weak<SpillKeyDict>>>,
    ) -> Option<Arc<SpillKeyDict>> {
        match self {
            Self::Unstarted { .. } | Self::Inline => None,
            Self::Shared { dict, .. } | Self::FrozenShared(dict) => Some(dict),
            Self::Building(builder) => {
                let frozen = builder.freeze();
                if let Some(slot) = publish_slot
                    && !frozen.strings.is_empty()
                {
                    let mut guard = slot.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
                    *guard = Arc::downgrade(&frozen);
                }
                Some(frozen)
            }
        }
    }
}

pub struct SpillWriter {
    writer: BufWriter<Box<dyn Write + Send>>,
    lease: Arc<RunLease>,
    memory: Arc<RunMemory>,
    key_dict: SpillWriterKeyDict,
    shared_key_dict_slot: Arc<std::sync::Mutex<std::sync::Weak<SpillKeyDict>>>,
}

impl SpillWriter {
    /// Fixed-width private temporary records; callers own framing and indexes.
    pub(crate) fn write_fixed(&mut self, bytes: &[u8], spill: &SpillBudgetTracker) -> Result<()> {
        let (reservation, budget_reservation) = spill.reserve_write(bytes.len() as u64)?;
        self.writer.write_all(bytes)?;
        reservation.commit(&self.lease);
        budget_reservation.commit();
        Ok(())
    }

    pub(crate) fn admission_metadata_bytes() -> usize {
        std::mem::size_of::<Self>() + std::mem::size_of::<AdmittedSpillFile>()
    }

    pub(crate) fn note_sort_key_bytes(&self, bytes: usize) {
        self.memory.sort_key.fetch_max(bytes, Ordering::Relaxed);
    }

    pub(crate) fn note_merge_record_bytes(&self, bytes: usize) {
        self.memory.record.fetch_max(bytes, Ordering::Relaxed);
    }

    pub fn write(
        &mut self,
        ordinal: u64,
        binding: &Binding,
        spill_budget: &SpillBudgetTracker,
    ) -> Result<u64> {
        let encoded_len = match &self.key_dict {
            SpillWriterKeyDict::Unstarted {
                shared_candidate: Some(shared),
                ..
            }
            | SpillWriterKeyDict::Shared { dict: shared, .. }
                if shared.as_slice().len() <= MAX_SHARED_SLICE_DICT_LEN =>
            {
                let (len, all_hit) = binding_record_encoded_len_checking_dict(
                    binding,
                    Some(SpillKeyLookup::Slice(shared.as_slice())),
                )?;
                if all_hit {
                    self.key_dict.activate_shared_if_unstarted();
                    len
                } else {
                    self.key_dict.promote_for_binding(binding);
                    binding_record_encoded_len_with_dict(binding, self.key_dict.lookup())?
                }
            }
            _ => {
                self.key_dict.promote_for_binding(binding);
                binding_record_encoded_len_with_dict(binding, self.key_dict.lookup())?
            }
        };
        let dict = self.key_dict.lookup();
        self.note_merge_record_bytes(crate::binding::binding_memory_bytes(binding));
        self.memory
            .staging
            .fetch_max(encoded_len, Ordering::Relaxed);
        let payload_len = u64::try_from(encoded_len).map_err(|_| {
            HawDBError::Execution("spill record exceeds the supported size".to_string())
        })?;
        let record_bytes = payload_len.saturating_add(8);
        let (reservation, budget_reservation) = spill_budget.reserve_write(record_bytes)?;
        // Preflight above validates the whole binding before changing the run.
        // Encode into the existing IO buffer so spilling a full operator does
        // not need a second, record-sized allocation to make progress.
        write_u64(&mut self.writer, payload_len)?;
        let mut payload = SpillPayloadWriter {
            writer: &mut self.writer,
            remaining: encoded_len,
        };
        write_u64(&mut payload, ordinal)?;
        write_binding_with_dict(&mut payload, binding, dict)?;
        if payload.remaining != 0 {
            return Err(HawDBError::Execution(format!(
                "spill binding codec declared {encoded_len} bytes but encoded {} bytes",
                encoded_len - payload.remaining
            )));
        }
        reservation.commit(&self.lease);
        budget_reservation.commit();
        Ok(record_bytes)
    }

    pub(crate) fn write_record_payload(
        &mut self,
        payload: &[u8],
        spill_budget: &SpillBudgetTracker,
    ) -> Result<u64> {
        self.memory
            .staging
            .fetch_max(payload.len(), Ordering::Relaxed);
        let payload_len = u64::try_from(payload.len()).map_err(|_| {
            HawDBError::Execution("spill record exceeds the supported size".to_string())
        })?;
        let record_bytes = payload_len.saturating_add(8);
        let (reservation, budget_reservation) = spill_budget.reserve_write(record_bytes)?;
        self.writer
            .write_all(&payload_len.to_le_bytes())
            .and_then(|_| self.writer.write_all(payload))
            .map_err(|error| {
                HawDBError::or_stop(&error, || {
                    HawDBError::Execution(format!("failed to write spill run: {error}"))
                })
            })?;
        self.key_dict.mark_raw_payload_written();
        reservation.commit(&self.lease);
        budget_reservation.commit();
        Ok(record_bytes)
    }

    pub(crate) fn write_binding_record(
        &mut self,
        record: &SpillBindingRecord,
        spill_budget: &SpillBudgetTracker,
    ) -> Result<u64> {
        match self
            .key_dict
            .prepare_for_binding_record(record.key_dict.as_ref())
        {
            SpillRecordWriteMode::CopyPayload => {
                self.write_record_payload(record.payload(), spill_budget)
            }
            SpillRecordWriteMode::Remap => self.write_remapped_binding_record(
                record.payload(),
                record.key_dict.as_deref().map(SpillKeyDict::as_slice),
                spill_budget,
            ),
        }
    }

    fn write_remapped_binding_record(
        &mut self,
        src_payload: &[u8],
        src_dict: Option<&[Arc<str>]>,
        spill_budget: &SpillBudgetTracker,
    ) -> Result<u64> {
        let dst_dict = self.key_dict.lookup();
        let encoded_len = remap_binding_record_len(src_payload, src_dict, dst_dict)?;
        self.memory
            .staging
            .fetch_max(encoded_len, Ordering::Relaxed);
        let payload_len = u64::try_from(encoded_len).map_err(|_| {
            HawDBError::Execution("spill record exceeds the supported size".to_string())
        })?;
        let record_bytes = payload_len.saturating_add(8);
        let (reservation, budget_reservation) = spill_budget.reserve_write(record_bytes)?;
        write_u64(&mut self.writer, payload_len)?;
        let mut payload = SpillPayloadWriter {
            writer: &mut self.writer,
            remaining: encoded_len,
        };
        remap_binding_record_write(&mut payload, src_payload, src_dict, dst_dict)?;
        if payload.remaining != 0 {
            return Err(HawDBError::Execution(format!(
                "spill remap codec declared {encoded_len} bytes but encoded {} bytes",
                encoded_len - payload.remaining
            )));
        }
        reservation.commit(&self.lease);
        budget_reservation.commit();
        Ok(record_bytes)
    }

    pub fn finish(mut self) -> Result<()> {
        self.writer.flush().map_err(|error| {
            HawDBError::or_stop(&error, || {
                HawDBError::Execution(format!("failed to flush spill run: {error}"))
            })
        })?;
        let publish_slot = self
            .memory
            ._metadata
            .is_some()
            .then_some(self.shared_key_dict_slot.as_ref());
        if let Some(frozen) = self.key_dict.finish(publish_slot) {
            let _ = self.memory.key_dict.set(frozen);
        }
        self.lease.mark_flushed();
        Ok(())
    }
}

struct SpillPayloadWriter<'a, W> {
    writer: &'a mut W,
    remaining: usize,
}

impl<W: Write> Write for SpillPayloadWriter<'_, W> {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        if bytes.len() > self.remaining {
            return Err(std::io::Error::new(
                ErrorKind::InvalidData,
                "spill binding codec exceeded its declared length",
            ));
        }
        let written = self.writer.write(bytes)?;
        self.remaining -= written;
        Ok(written)
    }

    fn flush(&mut self) -> std::io::Result<()> {
        self.writer.flush()
    }
}

pub struct SpillReader {
    reader: BufReader<Box<dyn Read + Send>>,
    // Close the read handle before removing the run, including on Windows.
    _lease: Arc<RunLease>,
    key_dict: Option<Arc<SpillKeyDict>>,
}

pub(crate) struct SpillRecordPayload {
    bytes: Vec<u8>,
    _lease: Option<QueryMemoryLease>,
}

pub struct SpillBindingRecord {
    payload: SpillRecordPayload,
    decoded_binding_bytes: usize,
    key_dict: Option<Arc<SpillKeyDict>>,
}

impl SpillBindingRecord {
    pub(crate) fn decoded_binding_bytes(&self) -> usize {
        self.decoded_binding_bytes
    }

    pub fn try_map<T>(
        self,
        operator: &str,
        max_item_bytes: usize,
        tracker: &mut OperatorMemoryTracker,
        map: impl FnOnce(u64, Binding) -> Result<T>,
        memory_bytes: impl FnOnce(&T) -> usize,
    ) -> Result<T> {
        self.try_map_with_key_memory(
            operator,
            max_item_bytes,
            tracker,
            |ordinal, binding| map(ordinal, binding).map(|item| (item, None)),
            memory_bytes,
        )
    }

    pub(crate) fn try_map_with_key_memory<T>(
        self,
        operator: &str,
        max_item_bytes: usize,
        tracker: &mut OperatorMemoryTracker,
        map: impl FnOnce(u64, Binding) -> Result<(T, Option<crate::QueryMemoryLease>)>,
        memory_bytes: impl FnOnce(&T) -> usize,
    ) -> Result<T> {
        let Self {
            payload,
            decoded_binding_bytes,
            key_dict,
        } = self;
        tracker.try_charge(decoded_binding_bytes)?;
        let (mut key_allocation, item) = match decode_binding_record_with_dict(
            payload.as_slice(),
            key_dict.as_deref().map(SpillKeyDict::as_slice),
        )
        .and_then(|(ordinal, binding)| map(ordinal, binding))
        {
            Ok((item, allocation)) => (allocation, item),
            Err(error) => {
                tracker.release(decoded_binding_bytes);
                return Err(error);
            }
        };
        let bytes = memory_bytes(&item);
        if bytes > max_item_bytes {
            let error = tracker.limit_error(bytes, 0, max_item_bytes, format!(
                "{operator} spill merge item uses {bytes} bytes, exceeding its {max_item_bytes}-byte allowance"
            ));
            drop(item);
            drop(key_allocation);
            tracker.release(decoded_binding_bytes);
            return Err(error);
        }
        if let Err(error) = ensure_operator_item_fits(operator, bytes, tracker) {
            drop(item);
            drop(key_allocation);
            tracker.release(decoded_binding_bytes);
            return Err(error);
        }
        let additional_bytes = bytes.saturating_sub(decoded_binding_bytes);
        if tracker.would_exceed(additional_bytes) {
            let error = tracker.state_error(
                additional_bytes,
                format!(
                    "{operator} spill merge fan-in uses more than blocking_operator_bytes {}",
                    tracker.budget_bytes
                ),
            );
            drop(item);
            drop(key_allocation);
            tracker.release(decoded_binding_bytes);
            return Err(error);
        }
        let admission = match key_allocation.as_mut() {
            Some(allocation) => tracker.try_charge_from(allocation, additional_bytes),
            None => tracker.try_charge(additional_bytes),
        };
        if let Err(error) = admission {
            drop(item);
            drop(key_allocation);
            tracker.release(decoded_binding_bytes);
            return Err(error);
        }
        if bytes < decoded_binding_bytes {
            tracker.release(decoded_binding_bytes - bytes);
        }
        Ok(item)
    }
}

impl SpillRecordPayload {
    pub(crate) fn as_slice(&self) -> &[u8] {
        &self.bytes
    }
}

impl SpillReader {
    /// Detect a terminal full batch without allocating another decoded record.
    pub(crate) fn is_exhausted(&mut self) -> Result<bool> {
        self.reader
            .fill_buf()
            .map(|bytes| bytes.is_empty())
            .map_err(|error| {
                HawDBError::or_stop(&error, || {
                    HawDBError::Execution(format!(
                        "failed to inspect spill record boundary: {error}"
                    ))
                })
            })
    }

    pub fn read(&mut self, max_record_bytes: usize) -> Result<Option<(u64, Binding)>> {
        let mut encoded_len = [0u8; 8];
        let bytes_read = self.reader.read(&mut encoded_len).map_err(|error| {
            HawDBError::or_stop(&error, || {
                HawDBError::Execution(format!("failed to read spill record length: {error}"))
            })
        })?;
        if bytes_read == 0 {
            return Ok(None);
        }
        self.reader
            .read_exact(&mut encoded_len[bytes_read..])
            .map_err(|error| {
                HawDBError::or_stop(&error, || {
                    HawDBError::Execution(format!("truncated spill record length: {error}"))
                })
            })?;
        let payload_len = usize::try_from(u64::from_le_bytes(encoded_len)).map_err(|_| {
            HawDBError::Execution("spill record length does not fit in memory".to_string())
        })?;
        let safety_limit = MAX_SPILL_RECORD_BYTES.min(max_record_bytes);
        if payload_len > safety_limit {
            return Err(HawDBError::Execution(format!(
                "spill record length {payload_len} exceeds the admitted limit {safety_limit}"
            )));
        }
        let mut payload = vec![0; payload_len];
        self.reader.read_exact(&mut payload).map_err(|error| {
            HawDBError::or_stop(&error, || {
                HawDBError::Execution(format!("truncated spill record payload: {error}"))
            })
        })?;
        let mut cursor = Cursor::new(payload.as_slice());
        let ordinal = read_u64(&mut cursor)?;
        let binding = read_binding_with_dict(
            &mut cursor,
            self.key_dict.as_deref().map(SpillKeyDict::as_slice),
        )?;
        if cursor.position() != payload.len() as u64 {
            return Err(HawDBError::Execution(
                "spill record contains trailing bytes".to_string(),
            ));
        }
        Ok(Some((ordinal, binding)))
    }

    pub(crate) fn read_record_payload(
        &mut self,
        max_record_bytes: usize,
        spill_budget: &SpillBudgetTracker,
    ) -> Result<Option<SpillRecordPayload>> {
        let mut encoded_len = [0u8; 8];
        let bytes_read = self.reader.read(&mut encoded_len).map_err(|error| {
            HawDBError::or_stop(&error, || {
                HawDBError::Execution(format!("failed to read spill record length: {error}"))
            })
        })?;
        if bytes_read == 0 {
            return Ok(None);
        }
        self.reader
            .read_exact(&mut encoded_len[bytes_read..])
            .map_err(|error| {
                HawDBError::or_stop(&error, || {
                    HawDBError::Execution(format!("truncated spill record length: {error}"))
                })
            })?;
        let payload_len = usize::try_from(u64::from_le_bytes(encoded_len)).map_err(|_| {
            HawDBError::Execution("spill record length does not fit in memory".to_string())
        })?;
        let safety_limit = MAX_SPILL_RECORD_BYTES.min(max_record_bytes);
        if payload_len > safety_limit {
            return Err(HawDBError::Execution(format!(
                "spill record length {payload_len} exceeds the admitted limit {safety_limit}"
            )));
        }
        let lease = spill_budget.reserve_staging(payload_len)?;
        let mut bytes = vec![0; payload_len];
        self.reader.read_exact(&mut bytes).map_err(|error| {
            HawDBError::or_stop(&error, || {
                HawDBError::Execution(format!("truncated spill record payload: {error}"))
            })
        })?;
        Ok(Some(SpillRecordPayload {
            bytes,
            _lease: lease,
        }))
    }

    pub fn read_binding_record(
        &mut self,
        max_record_bytes: usize,
        spill_budget: &SpillBudgetTracker,
    ) -> Result<Option<SpillBindingRecord>> {
        let Some(payload) = self.read_record_payload(max_record_bytes, spill_budget)? else {
            return Ok(None);
        };
        let mut cursor = Cursor::new(payload.as_slice());
        read_u64(&mut cursor)?;
        let decoded_binding_bytes = estimate_binding_memory_bytes_with_dict(
            &mut cursor,
            self.key_dict.as_deref().map(SpillKeyDict::as_slice),
        )?;
        if cursor.position() != payload.as_slice().len() as u64 {
            return Err(HawDBError::Execution(
                "spill record contains trailing bytes".to_string(),
            ));
        }
        Ok(Some(SpillBindingRecord {
            payload,
            decoded_binding_bytes,
            key_dict: self.key_dict.clone(),
        }))
    }
}

fn decode_binding_record_with_dict(
    payload: &[u8],
    dict: Option<&[Arc<str>]>,
) -> Result<(u64, Binding)> {
    let mut cursor = Cursor::new(payload);
    let ordinal = read_u64(&mut cursor)?;
    let binding = read_binding_with_dict(&mut cursor, dict)?;
    if cursor.position() != payload.len() as u64 {
        return Err(HawDBError::Execution(
            "spill record contains trailing bytes".to_string(),
        ));
    }
    Ok((ordinal, binding))
}

#[cfg(test)]
fn estimate_binding_memory_bytes(input: &mut Cursor<&[u8]>) -> Result<usize> {
    estimate_binding_memory_bytes_with_dict(input, None)
}

fn estimate_binding_memory_bytes_with_dict(
    input: &mut Cursor<&[u8]>,
    dict: Option<&[Arc<str>]>,
) -> Result<usize> {
    let (mut payload_bytes, values) = estimate_value_map_memory_with_dict(input, 0, false, dict)?;
    let nodes = read_len(input)?;
    for _ in 0..nodes {
        payload_bytes = encoded_len_add(payload_bytes, skip_key(input, dict)?)?;
        read_u64(input)?;
        payload_bytes = encoded_len_add(payload_bytes, std::mem::size_of::<u64>())?;
        let labels = read_len(input)?;
        for _ in 0..labels {
            read_u32(input)?;
        }
        payload_bytes = encoded_len_add(
            payload_bytes,
            encoded_len_mul(labels, std::mem::size_of::<LabelId>())?,
        )?;
        let (properties, _) = estimate_value_map_memory_with_dict(input, 0, true, dict)?;
        payload_bytes = encoded_len_add(payload_bytes, properties)?;
    }
    let relationships = read_len(input)?;
    for _ in 0..relationships {
        payload_bytes = encoded_len_add(payload_bytes, skip_key(input, dict)?)?;
        read_u64(input)?;
        read_u64(input)?;
        read_u64(input)?;
        read_u32(input)?;
        payload_bytes = encoded_len_add(
            payload_bytes,
            std::mem::size_of::<u64>() * 3 + std::mem::size_of::<RelTypeId>(),
        )?;
        let (properties, _) = estimate_value_map_memory_with_dict(input, 0, true, dict)?;
        payload_bytes = encoded_len_add(payload_bytes, properties)?;
    }
    let values_layout = encoded_len_mul(values, std::mem::size_of::<usize>() * 6)?;
    let graph_layout = encoded_len_add(
        crate::binding::graph_slot_memory_bytes(nodes),
        crate::binding::graph_slot_memory_bytes(relationships),
    )?;
    encoded_len_add(
        std::mem::size_of::<Binding>(),
        encoded_len_add(payload_bytes, encoded_len_add(values_layout, graph_layout)?)?,
    )
}

fn estimate_value_map_memory_with_dict(
    input: &mut Cursor<&[u8]>,
    depth: usize,
    include_entry_storage: bool,
    dict: Option<&[Arc<str>]>,
) -> Result<(usize, usize)> {
    check_depth(depth)?;
    let count = read_len(input)?;
    let mut payload_bytes = if include_entry_storage {
        encoded_len_add(
            std::mem::size_of::<BTreeMap<String, Value>>(),
            encoded_len_mul(count, std::mem::size_of::<(String, Value)>() * 3)?,
        )?
    } else {
        0
    };
    for _ in 0..count {
        payload_bytes = encoded_len_add(payload_bytes, skip_key(input, dict)?)?;
        payload_bytes = encoded_len_add(
            payload_bytes,
            estimate_value_memory_with_dict(input, depth + 1, include_entry_storage, dict)?,
        )?;
    }
    Ok((payload_bytes, count))
}

/// Mirror binding retention without decoding or allocating a Value. A nested
/// container owns each Value slot; a binding entry keeps its existing inline
/// scalar charge and admits the container's recursive storage separately.
fn estimate_value_memory_with_dict(
    input: &mut Cursor<&[u8]>,
    depth: usize,
    include_value_slot: bool,
    dict: Option<&[Arc<str>]>,
) -> Result<usize> {
    check_depth(depth)?;
    let (storage_bytes, inline_bytes) = match read_u8(input)? {
        0 => (0, 0),
        1 => match read_u8(input)? {
            0 | 1 => (0, std::mem::size_of::<bool>()),
            value => {
                return Err(HawDBError::Execution(format!(
                    "invalid boolean tag in spill record: {value}"
                )))
            }
        },
        2 => {
            read_i64(input)?;
            (0, std::mem::size_of::<i64>())
        }
        3 => {
            read_u64(input)?;
            (0, std::mem::size_of::<f64>())
        }
        4 => (skip_string(input)?, 0),
        5 => {
            let count = read_len(input)?;
            let mut payload_bytes = std::mem::size_of::<Vec<Value>>();
            for _ in 0..count {
                payload_bytes = encoded_len_add(
                    payload_bytes,
                    estimate_value_memory_with_dict(input, depth + 1, true, dict)?,
                )?;
            }
            (payload_bytes, 0)
        }
        6 => (
            estimate_value_map_memory_with_dict(input, depth + 1, true, dict)?.0,
            0,
        ),
        7 => (skip_binary(input)?, 0),
        9 => {
            let len = read_len(input)?;
            let start = input.position() as usize;
            let end = start
                .checked_add(len)
                .ok_or_else(|| HawDBError::Execution("vector spill length overflow".into()))?;
            let bytes = input
                .get_ref()
                .get(start..end)
                .ok_or_else(|| HawDBError::Execution("truncated vector spill".into()))?;
            hawdb_core::VectorRef::from_encoded(bytes).map_err(HawDBError::from_execution_error)?;
            input.set_position(end as u64);
            (len, 0)
        }
        8 => {
            let mut bytes = [0_u8; 16];
            input.read_exact(&mut bytes).map_err(|error| {
                HawDBError::or_stop(&error, || {
                    HawDBError::Execution(format!("truncated UUID in spill record: {error}"))
                })
            })?;
            (bytes.len(), 0)
        }
        15 => {
            let mut bytes = [0_u8; 17];
            input.read_exact(&mut bytes).map_err(|error| {
                HawDBError::or_stop(&error, || {
                    HawDBError::Execution(format!("truncated Decimal in spill record: {error}"))
                })
            })?;
            hawdb_core::Decimal::from_le_bytes(bytes).map_err(HawDBError::from_execution_error)?;
            (0, 17)
        }
        tag if spill_temporal_kind(tag).is_some() => {
            let kind = spill_temporal_kind(tag).expect("checked tag");
            read_spill_temporal(input, kind)?;
            (kind.payload_len().max(kind.heap_bytes()), 0)
        }
        tag => {
            return Err(HawDBError::Execution(format!(
                "invalid value tag in spill record: {tag}"
            )))
        }
    };
    encoded_len_add(
        storage_bytes,
        if include_value_slot {
            std::mem::size_of::<Value>()
        } else {
            inline_bytes
        },
    )
}

fn skip_string(input: &mut Cursor<&[u8]>) -> Result<usize> {
    let len = read_len(input)?;
    let start = usize::try_from(input.position()).map_err(|_| {
        HawDBError::Execution("spill cursor position does not fit in memory".to_string())
    })?;
    let end = start
        .checked_add(len)
        .ok_or_else(|| HawDBError::Execution("spill string position overflow".to_string()))?;
    let bytes = input
        .get_ref()
        .get(start..end)
        .ok_or_else(|| HawDBError::Execution("truncated string in spill record".to_string()))?;
    std::str::from_utf8(bytes).map_err(|error| {
        HawDBError::or_stop(&error, || {
            HawDBError::Execution(format!("invalid spill string: {error}"))
        })
    })?;
    input.set_position(end as u64);
    Ok(len)
}

fn skip_binary(input: &mut Cursor<&[u8]>) -> Result<usize> {
    let len = read_len(input)?;
    let start = usize::try_from(input.position()).map_err(|_| {
        HawDBError::Execution("spill cursor position does not fit in memory".to_string())
    })?;
    let end = start
        .checked_add(len)
        .ok_or_else(|| HawDBError::Execution("spill binary position overflow".to_string()))?;
    input
        .get_ref()
        .get(start..end)
        .ok_or_else(|| HawDBError::Execution("truncated binary in spill record".to_string()))?;
    input.set_position(end as u64);
    Ok(len)
}

fn skip_key(input: &mut Cursor<&[u8]>, dict: Option<&[Arc<str>]>) -> Result<usize> {
    if let Some(dict) = dict {
        match read_u8(input)? {
            SPILL_KEY_TAG_DICT => {
                let mut buf = [0u8; 4];
                input.read_exact(&mut buf).map_err(|error| {
                    HawDBError::or_stop(&error, || {
                        HawDBError::Execution(format!("truncated spill key dict id: {error}"))
                    })
                })?;
                let id = u32::from_le_bytes(buf) as usize;
                let key = dict.get(id).ok_or_else(|| {
                    HawDBError::Execution(format!("invalid spill key dictionary id {id}"))
                })?;
                Ok(key.len())
            }
            SPILL_KEY_TAG_INLINE => skip_string(input),
            tag => Err(HawDBError::Execution(format!(
                "invalid spill key tag: {tag}"
            ))),
        }
    } else {
        skip_string(input)
    }
}

fn write_key(output: &mut impl Write, key: &str, dict: Option<SpillKeyLookup<'_>>) -> Result<()> {
    if let Some(dict) = dict {
        if let Some(id) = dict.get(key) {
            write_bytes(output, &[SPILL_KEY_TAG_DICT])?;
            write_bytes(output, &id.to_le_bytes())?;
        } else {
            write_bytes(output, &[SPILL_KEY_TAG_INLINE])?;
            write_string(output, key)?;
        }
        Ok(())
    } else {
        write_string(output, key)
    }
}

fn read_key(input: &mut Cursor<&[u8]>, dict: Option<&[Arc<str>]>) -> Result<String> {
    if let Some(dict) = dict {
        match read_u8(input)? {
            SPILL_KEY_TAG_DICT => {
                let mut buf = [0u8; 4];
                input.read_exact(&mut buf).map_err(|error| {
                    HawDBError::or_stop(&error, || {
                        HawDBError::Execution(format!("truncated spill key dict id: {error}"))
                    })
                })?;
                let id = u32::from_le_bytes(buf) as usize;
                dict.get(id).map(|key| key.to_string()).ok_or_else(|| {
                    HawDBError::Execution(format!("invalid spill key dictionary id {id}"))
                })
            }
            SPILL_KEY_TAG_INLINE => read_string(input),
            tag => Err(HawDBError::Execution(format!(
                "invalid spill key tag: {tag}"
            ))),
        }
    } else {
        read_string(input)
    }
}

fn key_encoded_len(key: &str, dict: Option<SpillKeyLookup<'_>>) -> Result<usize> {
    let mut ignored = true;
    key_encoded_len_checking(key, dict, &mut ignored)
}

fn key_encoded_len_checking(
    key: &str,
    dict: Option<SpillKeyLookup<'_>>,
    all_hit: &mut bool,
) -> Result<usize> {
    if let Some(dict) = dict {
        if dict.contains_key(key) {
            Ok(5)
        } else {
            *all_hit = false;
            encoded_len_add(1, string_encoded_len(key)?)
        }
    } else {
        string_encoded_len(key)
    }
}

fn key_ref<'a>(input: &mut Cursor<&'a [u8]>, dict: Option<&'a [Arc<str>]>) -> Result<&'a str> {
    if let Some(dict) = dict {
        match read_u8(input)? {
            SPILL_KEY_TAG_DICT => {
                let mut buf = [0u8; 4];
                input.read_exact(&mut buf).map_err(|error| {
                    HawDBError::or_stop(&error, || {
                        HawDBError::Execution(format!("truncated spill key dict id: {error}"))
                    })
                })?;
                let id = u32::from_le_bytes(buf) as usize;
                dict.get(id).map(Arc::as_ref).ok_or_else(|| {
                    HawDBError::Execution(format!("invalid spill key dictionary id {id}"))
                })
            }
            SPILL_KEY_TAG_INLINE => {
                let start = input.position() as usize + 8;
                let len = skip_string(input)?;
                std::str::from_utf8(&input.get_ref()[start..start + len]).map_err(|error| {
                    HawDBError::or_stop(&error, || {
                        HawDBError::Execution(format!("invalid spill string: {error}"))
                    })
                })
            }
            tag => Err(HawDBError::Execution(format!(
                "invalid spill key tag: {tag}"
            ))),
        }
    } else {
        let start = input.position() as usize + 8;
        let len = skip_string(input)?;
        std::str::from_utf8(&input.get_ref()[start..start + len]).map_err(|error| {
            HawDBError::or_stop(&error, || {
                HawDBError::Execution(format!("invalid spill string: {error}"))
            })
        })
    }
}

fn remap_binding_record_len<'a>(
    payload: &'a [u8],
    src_dict: Option<&'a [Arc<str>]>,
    dst_dict: Option<SpillKeyLookup<'_>>,
) -> Result<usize> {
    let mut input = Cursor::new(payload);
    let _ordinal = read_u64(&mut input)?;
    let mut bytes = 8usize;
    bytes = encoded_len_add(
        bytes,
        remap_value_map_len(&mut input, 0, src_dict, dst_dict)?,
    )?;
    let node_count = read_len(&mut input)?;
    bytes = encoded_len_add(bytes, 8)?;
    for _ in 0..node_count {
        let name = key_ref(&mut input, src_dict)?;
        bytes = encoded_len_add(bytes, key_encoded_len(name, dst_dict)?)?;
        let _id = read_u64(&mut input)?;
        bytes = encoded_len_add(bytes, 8)?;
        let label_count = read_len(&mut input)?;
        bytes = encoded_len_add(bytes, 8)?;
        for _ in 0..label_count {
            read_u32(&mut input)?;
            bytes = encoded_len_add(bytes, 8)?;
        }
        bytes = encoded_len_add(
            bytes,
            remap_value_map_len(&mut input, 0, src_dict, dst_dict)?,
        )?;
    }
    let rel_count = read_len(&mut input)?;
    bytes = encoded_len_add(bytes, 8)?;
    for _ in 0..rel_count {
        let name = key_ref(&mut input, src_dict)?;
        bytes = encoded_len_add(bytes, key_encoded_len(name, dst_dict)?)?;
        let _id = read_u64(&mut input)?;
        let _src = read_u64(&mut input)?;
        let _dst = read_u64(&mut input)?;
        let _rel_type = read_u32(&mut input)?;
        bytes = encoded_len_add(bytes, 8 * 4)?;
        bytes = encoded_len_add(
            bytes,
            remap_value_map_len(&mut input, 0, src_dict, dst_dict)?,
        )?;
    }
    Ok(bytes)
}

fn remap_value_map_len<'a>(
    input: &mut Cursor<&'a [u8]>,
    depth: usize,
    src_dict: Option<&'a [Arc<str>]>,
    dst_dict: Option<SpillKeyLookup<'_>>,
) -> Result<usize> {
    check_depth(depth)?;
    let count = read_len(input)?;
    let mut bytes = 8usize;
    for _ in 0..count {
        let key = key_ref(input, src_dict)?;
        bytes = encoded_len_add(bytes, key_encoded_len(key, dst_dict)?)?;
        bytes = encoded_len_add(
            bytes,
            remap_value_len(input, depth + 1, src_dict, dst_dict)?,
        )?;
    }
    Ok(bytes)
}

fn remap_value_len<'a>(
    input: &mut Cursor<&'a [u8]>,
    depth: usize,
    src_dict: Option<&'a [Arc<str>]>,
    dst_dict: Option<SpillKeyLookup<'_>>,
) -> Result<usize> {
    check_depth(depth)?;
    let start = input.position() as usize;
    match read_u8(input)? {
        5 => {
            let count = read_len(input)?;
            let mut bytes = 9usize;
            for _ in 0..count {
                bytes = encoded_len_add(
                    bytes,
                    remap_value_len(input, depth + 1, src_dict, dst_dict)?,
                )?;
            }
            Ok(bytes)
        }
        6 => encoded_len_add(
            1,
            remap_value_map_len(input, depth + 1, src_dict, dst_dict)?,
        ),
        _ => {
            input.set_position(start as u64);
            estimate_value_memory_with_dict(input, depth, false, src_dict)?;
            Ok(input.position() as usize - start)
        }
    }
}

fn remap_binding_record_write<'a>(
    output: &mut impl Write,
    payload: &'a [u8],
    src_dict: Option<&'a [Arc<str>]>,
    dst_dict: Option<SpillKeyLookup<'_>>,
) -> Result<()> {
    let mut input = Cursor::new(payload);
    write_u64(output, read_u64(&mut input)?)?;
    remap_value_map_write(output, &mut input, 0, src_dict, dst_dict)?;
    let node_count = read_len(&mut input)?;
    write_len(output, node_count)?;
    for _ in 0..node_count {
        let name = key_ref(&mut input, src_dict)?;
        write_key(output, name, dst_dict)?;
        write_u64(output, read_u64(&mut input)?)?;
        let label_count = read_len(&mut input)?;
        write_len(output, label_count)?;
        for _ in 0..label_count {
            write_u64(output, read_u32(&mut input)? as u64)?;
        }
        remap_value_map_write(output, &mut input, 0, src_dict, dst_dict)?;
    }
    let rel_count = read_len(&mut input)?;
    write_len(output, rel_count)?;
    for _ in 0..rel_count {
        let name = key_ref(&mut input, src_dict)?;
        write_key(output, name, dst_dict)?;
        write_u64(output, read_u64(&mut input)?)?;
        write_u64(output, read_u64(&mut input)?)?;
        write_u64(output, read_u64(&mut input)?)?;
        write_u64(output, read_u32(&mut input)? as u64)?;
        remap_value_map_write(output, &mut input, 0, src_dict, dst_dict)?;
    }
    Ok(())
}

fn remap_value_map_write<'a>(
    output: &mut impl Write,
    input: &mut Cursor<&'a [u8]>,
    depth: usize,
    src_dict: Option<&'a [Arc<str>]>,
    dst_dict: Option<SpillKeyLookup<'_>>,
) -> Result<()> {
    check_depth(depth)?;
    let count = read_len(input)?;
    write_len(output, count)?;
    for _ in 0..count {
        let key = key_ref(input, src_dict)?;
        write_key(output, key, dst_dict)?;
        remap_value_write(output, input, depth + 1, src_dict, dst_dict)?;
    }
    Ok(())
}

fn remap_value_write<'a>(
    output: &mut impl Write,
    input: &mut Cursor<&'a [u8]>,
    depth: usize,
    src_dict: Option<&'a [Arc<str>]>,
    dst_dict: Option<SpillKeyLookup<'_>>,
) -> Result<()> {
    check_depth(depth)?;
    let start = input.position() as usize;
    match read_u8(input)? {
        5 => {
            write_bytes(output, &[5])?;
            let count = read_len(input)?;
            write_len(output, count)?;
            for _ in 0..count {
                remap_value_write(output, input, depth + 1, src_dict, dst_dict)?;
            }
            Ok(())
        }
        6 => {
            write_bytes(output, &[6])?;
            remap_value_map_write(output, input, depth + 1, src_dict, dst_dict)
        }
        _ => {
            input.set_position(start as u64);
            estimate_value_memory_with_dict(input, depth, false, src_dict)?;
            let end = input.position() as usize;
            write_bytes(output, &input.get_ref()[start..end])
        }
    }
}

#[cfg(test)]
pub(crate) fn binding_record_encoded_len(binding: &Binding) -> Result<usize> {
    binding_record_encoded_len_with_dict(binding, None)
}

#[cfg(test)]
fn binding_encoded_len(binding: &Binding) -> Result<usize> {
    let mut ignored = true;
    binding_encoded_len_with_dict(binding, None, &mut ignored)
}

#[cfg(test)]
fn value_encoded_len(value: &Value, depth: usize) -> Result<usize> {
    let mut ignored = true;
    value_encoded_len_with_dict(value, depth, None, &mut ignored)
}

#[cfg(test)]
fn write_value(output: &mut impl Write, value: &Value, depth: usize) -> Result<()> {
    write_value_with_dict(output, value, depth, None)
}

#[cfg(test)]
fn read_binding(input: &mut Cursor<&[u8]>) -> Result<Binding> {
    read_binding_with_dict(input, None)
}

#[cfg(test)]
fn read_value(input: &mut Cursor<&[u8]>, depth: usize) -> Result<Value> {
    read_value_with_dict(input, depth, None)
}

#[cfg(test)]
fn estimate_value_memory(input: &mut Cursor<&[u8]>, depth: usize, validate: bool) -> Result<usize> {
    estimate_value_memory_with_dict(input, depth, validate, None)
}

fn binding_record_encoded_len_with_dict(
    binding: &Binding,
    dict: Option<SpillKeyLookup<'_>>,
) -> Result<usize> {
    let mut ignored = true;
    encoded_len_add(
        8,
        binding_encoded_len_with_dict(binding, dict, &mut ignored)?,
    )
}

fn binding_record_encoded_len_checking_dict(
    binding: &Binding,
    dict: Option<SpillKeyLookup<'_>>,
) -> Result<(usize, bool)> {
    let mut all_hit = true;
    let len = encoded_len_add(
        8,
        binding_encoded_len_with_dict(binding, dict, &mut all_hit)?,
    )?;
    Ok((len, all_hit))
}

fn binding_encoded_len_with_dict(
    binding: &Binding,
    dict: Option<SpillKeyLookup<'_>>,
    all_hit: &mut bool,
) -> Result<usize> {
    let mut bytes = value_map_encoded_len_with_dict(&binding.values, 0, dict, all_hit)?;
    bytes = encoded_len_add(bytes, 8)?;
    for (name, node) in &binding.nodes {
        bytes = encoded_len_add(bytes, key_encoded_len_checking(name, dict, all_hit)?)?;
        bytes = encoded_len_add(bytes, 8)?;
        bytes = encoded_len_add(bytes, 8)?;
        bytes = encoded_len_add(bytes, encoded_len_mul(node.labels.len(), 8)?)?;
        bytes = encoded_len_add(
            bytes,
            value_map_encoded_len_with_dict(&node.properties, 0, dict, all_hit)?,
        )?;
    }
    bytes = encoded_len_add(bytes, 8)?;
    for (name, relationship) in &binding.relationships {
        bytes = encoded_len_add(bytes, key_encoded_len_checking(name, dict, all_hit)?)?;
        bytes = encoded_len_add(bytes, 8 * 4)?;
        bytes = encoded_len_add(
            bytes,
            value_map_encoded_len_with_dict(&relationship.properties, 0, dict, all_hit)?,
        )?;
    }
    Ok(bytes)
}

fn value_map_encoded_len_with_dict(
    values: &BTreeMap<String, Value>,
    depth: usize,
    dict: Option<SpillKeyLookup<'_>>,
    all_hit: &mut bool,
) -> Result<usize> {
    check_depth(depth)?;
    values.iter().try_fold(8usize, |bytes, (name, value)| {
        encoded_len_add(
            encoded_len_add(bytes, key_encoded_len_checking(name, dict, all_hit)?)?,
            value_encoded_len_with_dict(value, depth + 1, dict, all_hit)?,
        )
    })
}

fn value_encoded_len_with_dict(
    value: &Value,
    depth: usize,
    dict: Option<SpillKeyLookup<'_>>,
    all_hit: &mut bool,
) -> Result<usize> {
    check_depth(depth)?;
    match value {
        Value::Null => Ok(1),
        Value::Bool(_) => Ok(2),
        Value::Int(_) | Value::Float(_) => Ok(9),
        Value::String(value) => encoded_len_add(1, string_encoded_len(value)?),
        Value::Binary(value) => encoded_len_add(9, value.len()),
        Value::Vector(value) => encoded_len_add(9, value.encoded().len()),
        Value::Uuid(_) => Ok(17),
        Value::Decimal(_) => Ok(18),
        Value::Date(_)
        | Value::LocalTime(_)
        | Value::LocalDateTime(_)
        | Value::DateTime(_)
        | Value::Duration(_) => Ok(
            1 + hawdb_core::temporal::codec::TemporalValueKind::of(value)
                .expect("temporal value")
                .payload_len(),
        ),
        Value::List(values) => values.iter().try_fold(9usize, |bytes, value| {
            encoded_len_add(
                bytes,
                value_encoded_len_with_dict(value, depth + 1, dict, all_hit)?,
            )
        }),
        Value::Map(values) => encoded_len_add(
            1,
            value_map_encoded_len_with_dict(values, depth + 1, dict, all_hit)?,
        ),
    }
}

fn string_encoded_len(value: &str) -> Result<usize> {
    encoded_len_add(8, value.len())
}

fn encoded_len_add(left: usize, right: usize) -> Result<usize> {
    left.checked_add(right)
        .ok_or_else(|| HawDBError::Execution("spill record encoded length overflow".to_string()))
}

fn encoded_len_mul(left: usize, right: usize) -> Result<usize> {
    left.checked_mul(right)
        .ok_or_else(|| HawDBError::Execution("spill record encoded length overflow".to_string()))
}

#[cfg(test)]
fn write_binding(output: &mut impl Write, binding: &Binding) -> Result<()> {
    write_binding_with_dict(output, binding, None)
}

fn write_binding_with_dict(
    output: &mut impl Write,
    binding: &Binding,
    dict: Option<SpillKeyLookup<'_>>,
) -> Result<()> {
    write_value_map_with_dict(output, &binding.values, 0, dict)?;
    write_len(output, binding.nodes.len())?;
    for (name, node) in &binding.nodes {
        write_key(output, name, dict)?;
        write_u64(output, node.id.0)?;
        write_len(output, node.labels.len())?;
        for label in &node.labels {
            write_u64(output, label.0 as u64)?;
        }
        write_value_map_with_dict(output, &node.properties, 0, dict)?;
    }
    write_len(output, binding.relationships.len())?;
    for (name, relationship) in &binding.relationships {
        write_key(output, name, dict)?;
        write_u64(output, relationship.id.0)?;
        write_u64(output, relationship.source.0)?;
        write_u64(output, relationship.target.0)?;
        write_u64(output, relationship.rel_type.0 as u64)?;
        write_value_map_with_dict(output, &relationship.properties, 0, dict)?;
    }
    Ok(())
}

/// Writes and reads `binding` with the spill record codec.
#[cfg(test)]
pub(crate) fn round_trip_binding_for_tests(binding: &Binding) -> Result<Binding> {
    let mut encoded = Vec::new();
    write_binding(&mut encoded, binding)?;
    read_binding_with_dict(&mut Cursor::new(encoded.as_slice()), None)
}

fn read_binding_with_dict(input: &mut Cursor<&[u8]>, dict: Option<&[Arc<str>]>) -> Result<Binding> {
    let values = read_value_map_with_dict(input, 0, dict)?;
    let mut nodes = BTreeMap::new();
    for _ in 0..read_len(input)? {
        let name = read_key(input, dict)?;
        let id = NodeId(read_u64(input)?);
        let mut labels = BTreeSet::new();
        for _ in 0..read_len(input)? {
            labels.insert(LabelId(read_u32(input)?));
        }
        let properties = read_value_map_with_dict(input, 0, dict)?;
        nodes.insert(
            name,
            NodeRecord {
                id,
                labels,
                properties,
            },
        );
    }
    let mut relationships = BTreeMap::new();
    for _ in 0..read_len(input)? {
        let name = read_key(input, dict)?;
        relationships.insert(
            name,
            RelRecord {
                id: RelId(read_u64(input)?),
                source: NodeId(read_u64(input)?),
                target: NodeId(read_u64(input)?),
                rel_type: RelTypeId(read_u32(input)?),
                properties: read_value_map_with_dict(input, 0, dict)?,
            },
        );
    }
    Ok(Binding {
        values,
        nodes: nodes.into(),
        relationships: relationships.into(),
    })
}

fn write_value_map_with_dict(
    output: &mut impl Write,
    values: &BTreeMap<String, Value>,
    depth: usize,
    dict: Option<SpillKeyLookup<'_>>,
) -> Result<()> {
    check_depth(depth)?;
    write_len(output, values.len())?;
    for (name, value) in values {
        write_key(output, name, dict)?;
        write_value_with_dict(output, value, depth + 1, dict)?;
    }
    Ok(())
}

fn read_value_map_with_dict(
    input: &mut Cursor<&[u8]>,
    depth: usize,
    dict: Option<&[Arc<str>]>,
) -> Result<BTreeMap<String, Value>> {
    check_depth(depth)?;
    let mut values = BTreeMap::new();
    for _ in 0..read_len(input)? {
        values.insert(
            read_key(input, dict)?,
            read_value_with_dict(input, depth + 1, dict)?,
        );
    }
    Ok(values)
}

fn write_value_with_dict(
    output: &mut impl Write,
    value: &Value,
    depth: usize,
    dict: Option<SpillKeyLookup<'_>>,
) -> Result<()> {
    check_depth(depth)?;
    match value {
        Value::Null => write_bytes(output, &[0])?,
        Value::Bool(value) => {
            write_bytes(output, &[1, u8::from(*value)])?;
        }
        Value::Int(value) => {
            write_bytes(output, &[2])?;
            write_bytes(output, &value.to_le_bytes())?;
        }
        Value::Float(value) => {
            write_bytes(output, &[3])?;
            write_bytes(output, &value.to_bits().to_le_bytes())?;
        }
        Value::Decimal(value) => {
            write_bytes(output, &[15])?;
            write_bytes(output, &value.to_le_bytes())?;
        }
        Value::String(value) => {
            write_bytes(output, &[4])?;
            write_string(output, value)?;
        }
        Value::Binary(value) => {
            write_bytes(output, &[7])?;
            write_len(output, value.len())?;
            write_bytes(output, value)?;
        }
        Value::Vector(value) => {
            write_bytes(output, &[9])?;
            write_len(output, value.encoded().len())?;
            write_bytes(output, value.encoded())?;
        }
        Value::Uuid(value) => {
            write_bytes(output, &[8])?;
            write_bytes(output, value.as_bytes())?;
        }
        Value::Date(_)
        | Value::LocalTime(_)
        | Value::LocalDateTime(_)
        | Value::DateTime(_)
        | Value::Duration(_) => {
            let mut encoded = Vec::with_capacity(29);
            encoded.push(0);
            let kind = hawdb_core::temporal::codec::encode_payload(value, &mut encoded)
                .expect("temporal values have a payload");
            encoded[0] = SPILL_TEMPORAL_TAGS
                .iter()
                .find(|(_, candidate)| *candidate == kind)
                .map(|(tag, _)| *tag)
                .expect("every temporal kind has a spill tag");
            write_bytes(output, &encoded)?;
        }
        Value::List(values) => {
            write_bytes(output, &[5])?;
            write_len(output, values.len())?;
            for value in values {
                write_value_with_dict(output, value, depth + 1, dict)?;
            }
        }
        Value::Map(values) => {
            write_bytes(output, &[6])?;
            write_value_map_with_dict(output, values, depth + 1, dict)?;
        }
    }
    Ok(())
}

fn read_value_with_dict(
    input: &mut Cursor<&[u8]>,
    depth: usize,
    dict: Option<&[Arc<str>]>,
) -> Result<Value> {
    check_depth(depth)?;
    Ok(match read_u8(input)? {
        0 => Value::Null,
        1 => Value::Bool(match read_u8(input)? {
            0 => false,
            1 => true,
            value => {
                return Err(HawDBError::Execution(format!(
                    "invalid boolean tag in spill record: {value}"
                )));
            }
        }),
        2 => Value::Int(read_i64(input)?),
        3 => Value::Float(f64::from_bits(read_u64(input)?)),
        4 => Value::String(read_string(input)?),
        5 => {
            let mut values = Vec::new();
            for _ in 0..read_len(input)? {
                values.push(read_value_with_dict(input, depth + 1, dict)?);
            }
            Value::List(values)
        }
        6 => Value::Map(read_value_map_with_dict(input, depth + 1, dict)?),
        7 => {
            let len = read_len(input)?;
            let mut bytes = vec![0; len];
            input.read_exact(&mut bytes).map_err(|error| {
                HawDBError::or_stop(&error, || {
                    HawDBError::Execution(format!("truncated binary in spill record: {error}"))
                })
            })?;
            Value::Binary(bytes)
        }
        9 => {
            let len = read_len(input)?;
            let start = input.position() as usize;
            let end = start
                .checked_add(len)
                .ok_or_else(|| HawDBError::Execution("vector spill length overflow".into()))?;
            let bytes = input
                .get_ref()
                .get(start..end)
                .ok_or_else(|| HawDBError::Execution("truncated vector spill".into()))?;
            let value = hawdb_core::VectorRef::from_encoded(bytes)
                .map_err(HawDBError::from_execution_error)?
                .to_owned();
            input.set_position(end as u64);
            Value::Vector(value)
        }
        8 => {
            let mut bytes = [0_u8; 16];
            input.read_exact(&mut bytes).map_err(|error| {
                HawDBError::or_stop(&error, || {
                    HawDBError::Execution(format!("truncated UUID in spill record: {error}"))
                })
            })?;
            Value::Uuid(hawdb_core::Uuid::from_bytes(bytes))
        }
        15 => {
            let mut bytes = [0_u8; 17];
            input.read_exact(&mut bytes).map_err(|error| {
                HawDBError::or_stop(&error, || {
                    HawDBError::Execution(format!("truncated Decimal in spill record: {error}"))
                })
            })?;
            Value::Decimal(
                hawdb_core::Decimal::from_le_bytes(bytes)
                    .map_err(HawDBError::from_execution_error)?,
            )
        }
        tag if spill_temporal_kind(tag).is_some() => {
            read_spill_temporal(input, spill_temporal_kind(tag).expect("checked tag"))?
        }
        tag => {
            return Err(HawDBError::Execution(format!(
                "invalid value tag in spill record: {tag}"
            )));
        }
    })
}

/// Spill tags 10..=14 carry temporal values as their fixed-width
/// `hawdb_core::temporal::codec` payload.
const SPILL_TEMPORAL_TAGS: [(u8, hawdb_core::temporal::codec::TemporalValueKind); 5] = [
    (10, hawdb_core::temporal::codec::TemporalValueKind::Date),
    (
        11,
        hawdb_core::temporal::codec::TemporalValueKind::LocalTime,
    ),
    (
        12,
        hawdb_core::temporal::codec::TemporalValueKind::LocalDateTime,
    ),
    (13, hawdb_core::temporal::codec::TemporalValueKind::DateTime),
    (14, hawdb_core::temporal::codec::TemporalValueKind::Duration),
];

fn spill_temporal_kind(tag: u8) -> Option<hawdb_core::temporal::codec::TemporalValueKind> {
    SPILL_TEMPORAL_TAGS
        .iter()
        .find(|(candidate, _)| *candidate == tag)
        .map(|(_, kind)| *kind)
}

fn read_spill_temporal(
    input: &mut Cursor<&[u8]>,
    kind: hawdb_core::temporal::codec::TemporalValueKind,
) -> Result<Value> {
    let mut bytes = [0_u8; 28];
    let bytes = &mut bytes[..kind.payload_len()];
    input.read_exact(bytes).map_err(|error| {
        HawDBError::or_stop(&error, || {
            HawDBError::Execution(format!("truncated temporal value in spill record: {error}"))
        })
    })?;
    hawdb_core::temporal::codec::decode_payload(kind, bytes).map_err(|error| {
        HawDBError::or_stop(&error, || {
            HawDBError::Execution(format!("spill record {error}"))
        })
    })
}

fn check_depth(depth: usize) -> Result<()> {
    if depth > MAX_VALUE_DEPTH {
        return Err(HawDBError::Execution(
            "spill value nesting exceeds the safety limit".to_string(),
        ));
    }
    Ok(())
}

fn write_string(output: &mut impl Write, value: &str) -> Result<()> {
    write_len(output, value.len())?;
    write_bytes(output, value.as_bytes())
}

fn read_string(input: &mut Cursor<&[u8]>) -> Result<String> {
    let len = read_len(input)?;
    let mut bytes = vec![0; len];
    input.read_exact(&mut bytes).map_err(|error| {
        HawDBError::or_stop(&error, || {
            HawDBError::Execution(format!("truncated string in spill record: {error}"))
        })
    })?;
    String::from_utf8(bytes).map_err(|error| {
        HawDBError::or_stop(&error, || {
            HawDBError::Execution(format!("invalid spill string: {error}"))
        })
    })
}

fn write_len(output: &mut impl Write, value: usize) -> Result<()> {
    write_u64(
        output,
        u64::try_from(value).map_err(|_| {
            HawDBError::Execution("spill collection length is too large".to_string())
        })?,
    )
}

fn read_len(input: &mut Cursor<&[u8]>) -> Result<usize> {
    let value = usize::try_from(read_u64(input)?).map_err(|_| {
        HawDBError::Execution("spill collection length does not fit in memory".to_string())
    })?;
    let remaining = input
        .get_ref()
        .len()
        .saturating_sub(input.position() as usize);
    if value > remaining {
        return Err(HawDBError::Execution(format!(
            "spill collection length {value} exceeds remaining payload {remaining}"
        )));
    }
    Ok(value)
}

fn write_u64(output: &mut impl Write, value: u64) -> Result<()> {
    write_bytes(output, &value.to_le_bytes())
}

fn write_bytes(output: &mut impl Write, bytes: &[u8]) -> Result<()> {
    output.write_all(bytes).map_err(|error| {
        HawDBError::or_stop(&error, || {
            HawDBError::Execution(format!("failed to write spill record: {error}"))
        })
    })
}

fn read_u8(input: &mut Cursor<&[u8]>) -> Result<u8> {
    let mut bytes = [0; 1];
    input.read_exact(&mut bytes).map_err(|error| {
        HawDBError::or_stop(&error, || {
            HawDBError::Execution(format!("truncated spill tag: {error}"))
        })
    })?;
    Ok(bytes[0])
}

fn read_u32(input: &mut Cursor<&[u8]>) -> Result<u32> {
    u32::try_from(read_u64(input)?)
        .map_err(|_| HawDBError::Execution("spill identifier exceeds u32".to_string()))
}

fn read_u64(input: &mut Cursor<&[u8]>) -> Result<u64> {
    let mut bytes = [0; 8];
    input.read_exact(&mut bytes).map_err(|error| {
        HawDBError::or_stop(&error, || {
            HawDBError::Execution(format!("truncated spill integer: {error}"))
        })
    })?;
    Ok(u64::from_le_bytes(bytes))
}

fn read_i64(input: &mut Cursor<&[u8]>) -> Result<i64> {
    let mut bytes = [0; 8];
    input.read_exact(&mut bytes).map_err(|error| {
        HawDBError::or_stop(&error, || {
            HawDBError::Execution(format!("truncated spill integer: {error}"))
        })
    })?;
    Ok(i64::from_le_bytes(bytes))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::binding::binding_memory_bytes;
    use crate::kernel::OperatorMemoryTracker;
    use crate::{ExecutionMemoryConfig, QueryMemoryClass, QueryMemoryLedger};
    use std::num::{NonZeroU64, NonZeroUsize};
    use std::time::Duration;

    fn test_memory(name: &str) -> ExecutionMemoryConfig {
        let nonce = NEXT_SPILL_ID.fetch_add(1, Ordering::Relaxed);
        ExecutionMemoryConfig {
            max_spill_bytes: NonZeroU64::new(1024 * 1024).unwrap(),
            max_spill_runs: NonZeroUsize::new(16).unwrap(),
            max_total_spill_bytes: NonZeroU64::new(4 * 1024 * 1024).unwrap(),
            max_total_spill_runs: NonZeroUsize::new(64).unwrap(),
            min_spill_free_bytes: NonZeroU64::new(1).unwrap(),
            spill_orphan_grace_period: Duration::ZERO,
            spill_directory: std::env::temp_dir().join(format!(
                "hawdb-spill-test-{}-{name}-{nonce}",
                std::process::id()
            )),
            ..ExecutionMemoryConfig::default()
        }
    }

    #[test]
    fn temporal_spill_values_round_trip_with_exact_lengths_and_reject_corruption() {
        use hawdb_core::temporal;
        let values = vec![
            Value::Date(temporal::parse_date("-0044-03-15").unwrap()),
            Value::LocalTime(temporal::parse_local_time("23:59:59.999999999").unwrap()),
            Value::LocalDateTime(temporal::parse_local_datetime("2026-10-30T12:00").unwrap()),
            Value::DateTime(temporal::parse_datetime("2026-10-30T12:00:00-05:30").unwrap()),
            Value::duration(temporal::parse_duration("-P1Y2M3DT4.5S").unwrap()),
        ];
        for value in values.iter().cloned().chain([Value::List(values.clone())]) {
            let mut encoded = Vec::new();
            write_value(&mut encoded, &value, 0).unwrap();
            assert_eq!(encoded.len(), value_encoded_len(&value, 0).unwrap());
            assert_eq!(
                read_value(&mut Cursor::new(encoded.as_slice()), 0).unwrap(),
                value
            );
            assert!(estimate_value_memory(&mut Cursor::new(encoded.as_slice()), 0, true).is_ok());
        }
        // Tag 10 (date) with an out-of-range day, a truncated duration, and
        // an unknown tag all fail closed.
        for corrupt in [
            vec![10, 0xff, 0xff, 0xff, 0x7f],
            vec![14, 0, 0, 0],
            vec![15, 0, 0, 0, 0],
        ] {
            assert!(read_value(&mut Cursor::new(corrupt.as_slice()), 0).is_err());
            assert!(estimate_value_memory(&mut Cursor::new(corrupt.as_slice()), 0, true).is_err());
        }
    }

    #[test]
    fn spill_write_does_not_stage_a_second_copy_of_a_large_binding() {
        let mut memory = test_memory("query-ledger");
        let binding = Binding {
            values: BTreeMap::from([(
                "payload".to_string(),
                Value::String("x".repeat(256 * 1024)),
            )]),
            nodes: BTreeMap::new().into(),
            relationships: BTreeMap::new().into(),
        };
        let binding_bytes = binding_memory_bytes(&binding);
        memory.query_memory_bytes = NonZeroUsize::new(binding_bytes).unwrap();
        memory.blocking_operator_bytes = memory.query_memory_bytes;
        let ledger = QueryMemoryLedger::new(memory.query_memory_bytes);
        let mut tracker = OperatorMemoryTracker::with_account(
            memory.blocking_operator_bytes,
            ledger.account(
                QueryMemoryClass::BlockingState,
                "test state",
                memory.blocking_operator_bytes,
            ),
        );
        tracker.try_charge(binding_bytes).unwrap();
        let spill_budget = SpillBudgetTracker::with_ledger("Test", &memory, &ledger);
        let (run, mut writer) = spill_budget.create_run("query-ledger").unwrap();

        let mut dict = SpillKeyDictBuilder::default();
        dict.intern_binding(&binding);
        let encoded_len =
            binding_record_encoded_len_with_dict(&binding, Some(SpillKeyLookup::Map(&dict.ids)))
                .unwrap();
        assert_eq!(
            writer.write(42, &binding, &spill_budget).unwrap(),
            (encoded_len + 8) as u64
        );
        writer.finish().unwrap();
        assert_eq!(spill_budget.staging_peak_bytes(), 0);
        assert_eq!(ledger.snapshot().peak_bytes, binding_bytes);
        // Merge admission still needs the encoded-size bound for reading.
        assert_eq!(run.staging_bytes(), encoded_len);
        let mut reader = run.reader().unwrap();
        assert_eq!(reader.read(usize::MAX).unwrap(), Some((42, binding)));
        assert_eq!(reader.read(usize::MAX).unwrap(), None);
        drop(reader);
        drop(run);
        drop(tracker);
        assert_eq!(ledger.snapshot().used_bytes, 0);
        assert_eq!(memory.spill_pool_snapshot().unwrap().active_bytes, 0);
        std::fs::remove_dir_all(&memory.spill_directory).unwrap();
    }

    #[test]
    fn spill_read_staging_shares_the_query_root_with_operator_state() {
        let mut memory = test_memory("read-query-ledger");
        memory.query_memory_bytes = NonZeroUsize::new(200).unwrap();
        memory.blocking_operator_bytes = NonZeroUsize::new(256).unwrap();
        let ledger = QueryMemoryLedger::new(memory.query_memory_bytes);
        let spill_budget = SpillBudgetTracker::with_ledger("Test", &memory, &ledger);
        let (run, mut writer) = spill_budget.create_run("read-query-ledger").unwrap();
        let binding = Binding {
            values: BTreeMap::from([("payload".to_string(), Value::String("x".repeat(64)))]),
            nodes: BTreeMap::new().into(),
            relationships: BTreeMap::new().into(),
        };

        writer.write(0, &binding, &spill_budget).unwrap();
        writer.finish().unwrap();
        let mut tracker = OperatorMemoryTracker::with_account(
            memory.blocking_operator_bytes,
            ledger.account(
                QueryMemoryClass::BlockingState,
                "test state",
                memory.blocking_operator_bytes,
            ),
        );
        tracker.try_charge(100).unwrap();
        let mut reader = run.reader().unwrap();
        let error = reader
            .read_record_payload(memory.blocking_operator_bytes.get(), &spill_budget)
            .err()
            .expect("reading must still admit the record payload");

        assert!(
            error.to_string().contains("query_memory_bytes 200"),
            "{error}"
        );
        assert_eq!(ledger.snapshot().used_bytes, 100);
        drop(reader);
        drop(run);
        drop(tracker);
        assert_eq!(ledger.snapshot().used_bytes, 0);
        std::fs::remove_dir_all(&memory.spill_directory).unwrap();
    }

    #[test]
    fn decoded_spill_state_is_admitted_before_payload_staging_is_released() {
        let mut memory = test_memory("decode-query-ledger");
        memory.query_memory_bytes = NonZeroUsize::new(300).unwrap();
        memory.blocking_operator_bytes = NonZeroUsize::new(300).unwrap();
        let ledger = QueryMemoryLedger::new(memory.query_memory_bytes);
        let spill_budget = SpillBudgetTracker::with_ledger("Test", &memory, &ledger);
        let binding = Binding {
            values: BTreeMap::from([("payload".to_string(), Value::String("x".repeat(64)))]),
            nodes: BTreeMap::new().into(),
            relationships: BTreeMap::new().into(),
        };
        let (run, mut writer) = spill_budget.create_run("decode-query-ledger").unwrap();
        writer.write(0, &binding, &spill_budget).unwrap();
        writer.finish().unwrap();

        let mut retained = OperatorMemoryTracker::with_account(
            memory.blocking_operator_bytes,
            ledger.account(
                QueryMemoryClass::BlockingState,
                "retained state",
                memory.blocking_operator_bytes,
            ),
        );
        retained.try_charge(100).unwrap();
        let mut decoded = OperatorMemoryTracker::with_account(
            memory.blocking_operator_bytes,
            ledger.account(
                QueryMemoryClass::BlockingState,
                "decoded state",
                memory.blocking_operator_bytes,
            ),
        );
        let mut reader = run.reader().unwrap();
        let record = reader
            .read_binding_record(memory.blocking_operator_bytes.get(), &spill_budget)
            .unwrap()
            .expect("spill record");
        let error = record
            .try_map(
                "Test merge",
                memory.blocking_operator_bytes.get(),
                &mut decoded,
                |_, binding| Ok(binding),
                binding_memory_bytes,
            )
            .unwrap_err();

        assert!(
            error.to_string().contains("query_memory_bytes 300"),
            "{error}"
        );
        assert_eq!(decoded.used_bytes, 0);
        assert_eq!(ledger.snapshot().used_bytes, 100);
        drop(reader);
        drop(run);
        drop(decoded);
        drop(retained);
        assert_eq!(ledger.snapshot().used_bytes, 0);
        std::fs::remove_dir_all(&memory.spill_directory).unwrap();
    }

    #[test]
    fn spill_merge_refusals_report_effective_limits_before_releasing_decode_charge() {
        use hawdb_core::{ResourceBudgetKind, ResourceBudgetScope};

        let binding = empty_binding();
        let decoded = binding_memory_bytes(&binding);
        let mut memory = test_memory("merge-refusal-metadata");
        memory.blocking_operator_bytes = NonZeroUsize::new(decoded * 3).unwrap();
        let ledger = QueryMemoryLedger::new(memory.query_memory_bytes);
        let spill_budget = SpillBudgetTracker::with_ledger("MergeTest", &memory, &ledger);
        let (run, mut writer) = spill_budget.create_run("merge-refusal").unwrap();
        writer.write(0, &binding, &spill_budget).unwrap();
        writer.finish().unwrap();
        let account = ledger.account(
            QueryMemoryClass::BlockingState,
            "MergeTest",
            memory.blocking_operator_bytes,
        );
        let mut tracker =
            OperatorMemoryTracker::with_blocking_account(memory.blocking_operator_bytes, account);
        tracker.try_charge(decoded).unwrap();

        for item_limit in [decoded * 2, decoded * 4] {
            let mut reader = run.reader().unwrap();
            let record = reader
                .read_binding_record(memory.blocking_operator_bytes.get(), &spill_budget)
                .unwrap()
                .unwrap();
            let error = record
                .try_map(
                    "MergeTest",
                    item_limit,
                    &mut tracker,
                    |_, binding| Ok((binding, vec![0u8; decoded * 2])),
                    |(binding, extra)| binding_memory_bytes(binding) + extra.capacity(),
                )
                .unwrap_err();
            let HawDBError::ResourceBudgetExceeded(cause) = error else {
                panic!("expected typed merge refusal, got {error}");
            };
            assert_eq!(cause.resource, ResourceBudgetKind::MemoryBytes);
            assert_eq!(cause.scope, ResourceBudgetScope::Operator);
            assert_eq!(cause.owner, "MergeTest");
            assert_eq!(cause.memory_class, Some("blocking_state"));
            assert_eq!(
                cause.budget_option,
                "ExecutionMemoryConfig.blocking_operator_bytes"
            );
            let expected = if item_limit == decoded * 2 {
                (decoded * 3, 0, item_limit)
            } else {
                (decoded * 2, decoded * 2, decoded * 3)
            };
            assert_eq!(
                (cause.requested, cause.used, cause.budget),
                (expected.0 as u64, expected.1 as u64, expected.2 as u64)
            );
            assert_eq!(tracker.used_bytes, decoded);
            assert_eq!(ledger.snapshot().used_bytes, decoded);
        }
        drop(tracker);
        assert_eq!(ledger.snapshot().used_bytes, 0);
        drop(run);
        assert_eq!(memory.spill_pool_snapshot().unwrap().active_bytes, 0);
        std::fs::remove_dir(&memory.spill_directory).unwrap();
    }

    fn empty_binding() -> Binding {
        Binding {
            values: BTreeMap::new(),
            nodes: BTreeMap::new().into(),
            relationships: BTreeMap::new().into(),
        }
    }

    #[test]
    fn external_spill_descriptor_exhaustion_preserves_runs_and_retries_on_workers() {
        use crate::spill::pool::test_descriptors::TestSpillDescriptors;
        use hawdb_core::error::FileDescriptorError;

        let memory = test_memory("project-descriptors");
        let project_path = memory.spill_directory.with_extension("project");
        let project = TestSpillDescriptors::new(&project_path, 4).unwrap();
        assert!(!memory.spill_directory.starts_with(project.root()));
        let ledger = QueryMemoryLedger::new(memory.query_memory_bytes)
            .with_file_descriptors(Some(project.io_context()));
        let full = project.reserve(4).unwrap();
        let tracker = SpillBudgetTracker::with_ledger("Test", &memory, &ledger);
        assert!(
            !memory.spill_directory.exists(),
            "queries that do not spill perform no spill IO"
        );
        assert!(matches!(
            tracker.create_run("initial"),
            Err(HawDBError::FileDescriptors(
                FileDescriptorError::BudgetExceeded {
                    requested: 1,
                    available: 0,
                    limit: 4,
                }
            ))
        ));
        assert_eq!(tracker.run_count(), 0);
        assert_eq!(tracker.used_bytes(), 0);
        assert_eq!(project.metrics().open, 0);
        drop(full);

        let (run, mut writer) = tracker.create_run("retry").unwrap();
        let run = Arc::new(run);
        let path = run.lease.path().to_path_buf();
        let full = project.reserve(3).unwrap();
        assert!(matches!(
            tracker.create_run("exhausted"),
            Err(HawDBError::FileDescriptors(_))
        ));
        assert_eq!(tracker.run_count(), 1);
        assert_eq!(project.metrics().open, 1);
        drop(full);
        writer.write(42, &empty_binding(), &tracker).unwrap();
        writer.finish().unwrap();
        assert_eq!(project.metrics().open, 0);

        // The worker does not inherit thread-local reservations or path-based
        // project lookup: the external run retains its originating IO context.
        let worker_run = Arc::clone(&run);
        let mut reader = std::thread::spawn(move || worker_run.reader().unwrap())
            .join()
            .unwrap();
        assert_eq!(project.metrics().open, 1);
        let full = project.reserve(3).unwrap();
        assert!(matches!(run.reader(), Err(HawDBError::FileDescriptors(_))));
        assert_eq!(reader.read(1024).unwrap().unwrap().0, 42);
        drop(full);
        let another_reader = run.reader().unwrap();
        assert_eq!(project.metrics().open, 2);
        drop(run);
        assert!(
            path.exists(),
            "readers pin the run until their handles close"
        );
        drop(reader);
        drop(another_reader);
        assert!(!path.exists());
        assert_eq!(memory.spill_pool_snapshot().unwrap().active_runs, 0);
        assert_eq!(project.metrics().open, 0);
        assert_eq!(project.metrics().reserved, 0);
        assert!(project.metrics().high_water <= 4);
        std::fs::remove_dir_all(&memory.spill_directory).unwrap();
        std::fs::remove_dir(&project_path).unwrap();
    }

    #[test]
    fn shared_spill_directory_charges_each_queries_project() {
        use crate::spill::pool::test_descriptors::TestSpillDescriptors;

        let memory = test_memory("shared-project-descriptors");
        let first_path = memory.spill_directory.with_extension("first-project");
        let second_path = memory.spill_directory.with_extension("second-project");
        let first = TestSpillDescriptors::new(&first_path, 4).unwrap();
        let second = TestSpillDescriptors::new(&second_path, 4).unwrap();
        let first_ledger = QueryMemoryLedger::new(memory.query_memory_bytes)
            .with_file_descriptors(Some(first.io_context()));
        let second_ledger = QueryMemoryLedger::new(memory.query_memory_bytes)
            .with_file_descriptors(Some(second.io_context()));
        let first_tracker = SpillBudgetTracker::with_ledger("First", &memory, &first_ledger);
        let second_tracker = SpillBudgetTracker::with_ledger("Second", &memory, &second_ledger);
        let (first_run, writer) = first_tracker.create_run("first").unwrap();
        writer.finish().unwrap();
        let full_first = first.reserve(4).unwrap();
        let (second_run, writer) = second_tracker.create_run("second").unwrap();
        assert_eq!(first.metrics().open, 0);
        assert_eq!(first.metrics().reserved, 4);
        assert_eq!(second.metrics().open, 1);
        assert!(matches!(
            first_run.reader(),
            Err(HawDBError::FileDescriptors(_))
        ));
        writer.finish().unwrap();
        drop(second_run);
        drop(full_first);
        drop(first_run);
        assert_eq!(first.metrics().open, 0);
        assert_eq!(second.metrics().open, 0);
        assert_eq!(memory.spill_pool_snapshot().unwrap().active_runs, 0);
        std::fs::remove_dir_all(&memory.spill_directory).unwrap();
        std::fs::remove_dir(&first_path).unwrap();
        std::fs::remove_dir(&second_path).unwrap();
    }

    #[test]
    fn spill_round_trip_preserves_bindings() {
        let uuid = Value::Uuid(hawdb_core::Uuid::from_bytes([0xa5; 16]));
        let vector = Value::Vector(hawdb_core::Vector::new(&[1.0, -0.0, 0.5]).unwrap());
        let binding = Binding {
            values: BTreeMap::from([
                ("vector".to_string(), vector.clone()),
                ("null".to_string(), Value::Null),
                ("false".to_string(), Value::Bool(false)),
                ("negative".to_string(), Value::Int(i64::MIN)),
                (
                    "decimal".to_string(),
                    Value::Decimal("9007199254740993.0100".parse().unwrap()),
                ),
                ("uuid".to_string(), uuid.clone()),
                ("binary".to_string(), Value::Binary(vec![0, 1, 0xfe, 0xff])),
                (
                    "nested".to_string(),
                    Value::Map(BTreeMap::from([(
                        "items".to_string(),
                        Value::List(vec![
                            Value::Int(1),
                            uuid.clone(),
                            vector.clone(),
                            Value::String("two".to_string()),
                        ]),
                    )])),
                ),
            ]),
            nodes: BTreeMap::from([(
                "n".to_string(),
                NodeRecord {
                    id: NodeId(7),
                    labels: BTreeSet::from([LabelId(3)]),
                    properties: BTreeMap::from([
                        ("score".to_string(), Value::Float(1.5)),
                        ("uuid".to_string(), uuid.clone()),
                        ("vector".to_string(), vector.clone()),
                    ]),
                },
            )])
            .into(),
            relationships: BTreeMap::from([(
                "r".to_string(),
                RelRecord {
                    id: RelId(11),
                    source: NodeId(7),
                    target: NodeId(8),
                    rel_type: RelTypeId(4),
                    properties: BTreeMap::from([
                        ("active".to_string(), Value::Bool(true)),
                        ("uuid".to_string(), uuid),
                        ("vector".to_string(), vector),
                    ]),
                },
            )])
            .into(),
        };
        let memory = test_memory("codec");
        let spill_budget = SpillBudgetTracker::new("CodecTest", &memory);
        let (run, mut writer) = spill_budget.create_run("codec-test").unwrap();
        writer.write(42, &binding, &spill_budget).unwrap();
        writer.finish().unwrap();
        let mut reader = run.reader().unwrap();
        assert_eq!(
            reader.read(usize::MAX).unwrap(),
            Some((42, binding.clone()))
        );
        assert_eq!(reader.read(usize::MAX).unwrap(), None);
        drop(reader);
        let mut accounted_reader = run.reader().unwrap();
        let mut tracker = OperatorMemoryTracker::new(memory.blocking_operator_bytes);
        let record = accounted_reader
            .read_binding_record(memory.blocking_operator_bytes.get(), &spill_budget)
            .unwrap()
            .expect("spill record");
        assert_eq!(
            record.decoded_binding_bytes(),
            binding_memory_bytes(&binding)
        );
        let decoded = record
            .try_map(
                "CodecTest merge",
                memory.blocking_operator_bytes.get(),
                &mut tracker,
                |ordinal, binding| Ok((ordinal, binding)),
                |(_, binding)| binding_memory_bytes(binding),
            )
            .unwrap();
        assert_eq!(decoded, (42, binding));
        let Value::Decimal(value) = decoded.1.values["decimal"] else {
            panic!("native Decimal");
        };
        assert_eq!(value.to_string(), "9007199254740993.0100");
        assert_eq!(tracker.used_bytes, binding_memory_bytes(&decoded.1));
        tracker.reset();
        drop(accounted_reader);
        drop(run);
        assert_eq!(memory.spill_pool_snapshot().unwrap().active_bytes, 0);
        std::fs::remove_dir(&memory.spill_directory).unwrap();
    }

    #[test]
    fn shared_vector_spill_preflight_rejects_corruption_and_preserves_alignment() {
        let vector = hawdb_core::Vector::new(&[1.0, -0.0]).unwrap();
        let mut encoded = Vec::new();
        write_value(&mut encoded, &Value::Vector(vector.clone()), 0).unwrap();
        for end in 0..encoded.len() {
            assert!(estimate_value_memory(&mut Cursor::new(&encoded[..end]), 0, false).is_err());
        }
        for (offset, replacement) in [(9, 0u32), (9, 3), (13, f32::NAN.to_bits())] {
            let mut corrupt = encoded.clone();
            corrupt[offset..offset + 4].copy_from_slice(&replacement.to_le_bytes());
            assert!(estimate_value_memory(&mut Cursor::new(&corrupt), 0, false).is_err());
            assert!(read_value(&mut Cursor::new(&corrupt), 0).is_err());
        }
        let size = encoded.len();
        write_value(&mut encoded, &Value::Int(42), 0).unwrap();
        let mut cursor = Cursor::new(encoded.as_slice());
        assert_eq!(
            estimate_value_memory(&mut cursor, 0, false).unwrap(),
            vector.encoded().len()
        );
        assert_eq!(cursor.position() as usize, size);
        assert_eq!(read_value(&mut cursor, 0).unwrap(), Value::Int(42));
    }

    #[test]
    fn elastic_spill_admits_key_dictionary_and_falls_back_inline_under_tight_budget() {
        use hawdb_qos::unstable::{ElasticMemoryPolicy, ElasticMemoryPool};

        let memory = test_memory("elastic-dict");
        let fixed = SpillBudgetTracker::new("Fixed", &memory);
        let binding = Binding::scalar(
            "shared_long_property_key_name",
            Value::String("value".into()),
        );
        let (fixed_run, mut writer) = fixed.create_run("fixed").unwrap();
        writer.write(1, &binding, &fixed).unwrap();
        writer.finish().unwrap();
        let record = fixed_run
            .reader()
            .unwrap()
            .read_binding_record(4096, &fixed)
            .unwrap()
            .unwrap();
        assert!(record.key_dict.is_some());

        // With ample elastic budget, elastic runs admit and retain a frozen key
        // dictionary whose lease stays charged while any SpillBindingRecord lives.
        let capacity = NonZeroU64::new(64 * 1024).unwrap();
        let pool = ElasticMemoryPool::new(capacity, NonZeroU64::MIN, NonZeroUsize::MIN).unwrap();
        let policy = ElasticMemoryPolicy::new(NonZeroU64::MIN, NonZeroU64::MIN, capacity).unwrap();
        let owner = pool.request(policy).unwrap().try_admit().unwrap().unwrap();
        let task = owner
            .bind_task_context(hawdb_core::RuntimeTaskContext::default())
            .unwrap();
        let ledger = QueryMemoryLedger::for_query(&memory, Some(&task)).unwrap();
        let elastic = SpillBudgetTracker::with_ledger("Elastic", &memory, &ledger);
        let (run, mut writer) = elastic.create_run("elastic").unwrap();
        writer.write_binding_record(&record, &elastic).unwrap();
        writer.write(2, &binding, &elastic).unwrap();
        writer.finish().unwrap();

        let frozen_dict = run
            .memory
            .key_dict
            .get()
            .expect("elastic run with headroom should freeze an admitted key dictionary");
        assert_eq!(
            frozen_dict
                .as_slice()
                .iter()
                .map(Arc::as_ref)
                .collect::<Vec<_>>(),
            vec!["shared_long_property_key_name"]
        );
        let dict_lease_bytes = frozen_dict
            ._lease
            .as_ref()
            .expect("elastic key dictionary must carry its own lease")
            .bytes();
        assert!(dict_lease_bytes > 0);
        // A second run on the same tracker with the same keys reuses the frozen
        // Arc<SpillKeyDict> with zero extra dictionary allocation or charge.
        let (run2, mut writer2) = elastic.create_run("elastic-shared").unwrap();
        let before_run2_write = ledger.snapshot().used_bytes;
        writer2.write(3, &binding, &elastic).unwrap();
        assert_eq!(ledger.snapshot().used_bytes, before_run2_write);
        writer2.finish().unwrap();
        assert!(Arc::ptr_eq(
            frozen_dict,
            run2.memory.key_dict.get().expect("shared dict reused")
        ));
        drop(run2);
        assert_eq!(
            run.flushed_bytes(),
            fixed_run.flushed_bytes() * 2,
            "elastic dictionary encoding must match fixed interned size"
        );

        let mut reader = run.reader().unwrap();
        let elastic_rec = reader.read_binding_record(4096, &elastic).unwrap().unwrap();
        assert_eq!(reader.read(4096).unwrap(), Some((2, binding.clone())));
        assert_eq!(reader.read(4096).unwrap(), None);
        // Drop the run and reader while retaining one SpillBindingRecord; the
        // dictionary's lease must remain charged until the last record drops.
        drop((reader, run));
        assert!(ledger.snapshot().used_bytes >= dict_lease_bytes);
        let mut tracker = OperatorMemoryTracker::new(NonZeroUsize::new(64 * 1024).unwrap());
        let decoded = elastic_rec
            .try_map(
                "ElasticDictTest",
                4096,
                &mut tracker,
                |ordinal, decoded| Ok((ordinal, decoded)),
                |_| 0,
            )
            .unwrap();
        assert_eq!(decoded, (1, binding.clone()));
        assert_eq!(ledger.snapshot().used_bytes, 0);

        // Under a tight budget that covers run metadata but cannot admit the
        // dictionary builder, elastic writes must degrade cleanly to inline keys
        // without failing or corrupting records.
        let tight_account = ledger.account(
            crate::QueryMemoryClass::BlockingState,
            "tight-spill-holder",
            ledger.budget_bytes(),
        );
        let (tight_run, mut tight_writer) = elastic.create_run("elastic-tight").unwrap();
        let remaining = (capacity.get() as usize).saturating_sub(ledger.snapshot().used_bytes);
        let _exhaust = tight_account.reserve(remaining).unwrap();
        tight_writer
            .write_binding_record(&record, &elastic)
            .unwrap();
        tight_writer.write(2, &binding, &elastic).unwrap();
        tight_writer.finish().unwrap();
        assert!(
            tight_run.memory.key_dict.get().is_none(),
            "tight-budget run must fall back to untagged inline encoding"
        );
        let mut tight_reader = tight_run.reader().unwrap();
        assert_eq!(tight_reader.read(4096).unwrap(), Some((1, binding.clone())));
        assert_eq!(tight_reader.read(4096).unwrap(), Some((2, binding)));
        assert_eq!(tight_reader.read(4096).unwrap(), None);
        drop((tight_reader, tight_run, _exhaust, record, fixed_run));
        assert_eq!(ledger.snapshot().used_bytes, 0);
        assert_eq!(memory.spill_pool_snapshot().unwrap().active_runs, 0);
        std::fs::remove_dir(&memory.spill_directory).unwrap();
    }

    #[test]
    fn fixed_and_elastic_disjoint_runs_keep_run_local_dictionaries_without_exceeding_exact_spill_budget(
    ) {
        use hawdb_qos::unstable::{ElasticMemoryPolicy, ElasticMemoryPool};

        let probe_key = "disjoint_probe_key_32_bytes_0001";
        assert_eq!(probe_key.len(), 32);
        let probe_binding = Binding::scalar(probe_key, Value::Int(7));
        let probe_rows = 1_000usize;

        // Compute the exact encoded byte size for the 4,096-key build run plus
        // 1,000 probe rows whose single disjoint 32-byte key is interned (5 B
        // dict ID per occurrence rather than 41 B inline).
        let mut probe_dict = SpillKeyDictBuilder::default();
        probe_dict.intern_binding(&probe_binding);
        let probe_record_bytes = (binding_record_encoded_len_with_dict(
            &probe_binding,
            Some(SpillKeyLookup::Map(&probe_dict.ids)),
        )
        .unwrap()
            + 8) as u64;

        let mut build_dict = SpillKeyDictBuilder::default();
        let mut build_total_bytes = 0u64;
        for idx in 0..MAX_SPILL_KEY_DICT_ENTRIES {
            let b = Binding::scalar(format!("k{idx}"), Value::Int(idx as i64));
            build_dict.intern_binding(&b);
            build_total_bytes += (binding_record_encoded_len_with_dict(
                &b,
                Some(SpillKeyLookup::Map(&build_dict.ids)),
            )
            .unwrap()
                + 8) as u64;
        }
        let exact_budget = build_total_bytes + probe_record_bytes * probe_rows as u64;

        // Fixed mode: build run keeps 4,096 short keys alive while probe run
        // writes 1,000 rows with a disjoint 32-byte key on the same tracker
        // under the exact run-local spill byte budget.
        let mut fixed_mem = test_memory("fixed-disjoint-dict");
        fixed_mem.max_spill_bytes = NonZeroU64::new(exact_budget).unwrap();
        let fixed = SpillBudgetTracker::new("FixedJoin", &fixed_mem);
        let (build_run, mut build_writer) = fixed.create_run("build").unwrap();
        for idx in 0..MAX_SPILL_KEY_DICT_ENTRIES {
            let b = Binding::scalar(format!("k{idx}"), Value::Int(idx as i64));
            build_writer.write(idx as u64, &b, &fixed).unwrap();
        }
        build_writer.finish().unwrap();
        assert_eq!(build_run.flushed_bytes(), build_total_bytes);

        let (probe_run, mut probe_writer) = fixed.create_run("probe").unwrap();
        for idx in 0..probe_rows {
            probe_writer
                .write(idx as u64, &probe_binding, &fixed)
                .unwrap();
        }
        probe_writer.finish().unwrap();
        assert_eq!(
            probe_run.flushed_bytes(),
            probe_record_bytes * probe_rows as u64
        );
        assert_eq!(
            probe_run
                .memory
                .key_dict
                .get()
                .unwrap()
                .as_slice()
                .iter()
                .map(Arc::as_ref)
                .collect::<Vec<_>>(),
            vec![probe_key]
        );
        let mut build_reader = build_run.reader().unwrap();
        assert_eq!(
            build_reader.read(4096).unwrap(),
            Some((0, Binding::scalar("k0", Value::Int(0))))
        );
        drop(build_reader);
        let mut probe_reader = probe_run.reader().unwrap();
        for idx in 0..probe_rows {
            assert_eq!(
                probe_reader.read(4096).unwrap(),
                Some((idx as u64, probe_binding.clone()))
            );
        }
        assert_eq!(probe_reader.read(4096).unwrap(), None);
        drop((probe_reader, probe_run, build_run));
        assert_eq!(fixed_mem.spill_pool_snapshot().unwrap().active_runs, 0);
        assert_eq!(fixed_mem.spill_pool_snapshot().unwrap().active_bytes, 0);
        std::fs::remove_dir(&fixed_mem.spill_directory).unwrap();

        // Elastic mode: a fresh writer whose first row misses the previous
        // run's full 4,096-key shared dictionary must start its own dictionary
        // rather than inheriting the previous run's keys.
        let mut elastic_mem = test_memory("elastic-disjoint-dict");
        elastic_mem.max_spill_bytes = NonZeroU64::new(exact_budget).unwrap();
        let capacity = NonZeroU64::new(4 * 1024 * 1024).unwrap();
        let pool = ElasticMemoryPool::new(capacity, NonZeroU64::MIN, NonZeroUsize::MIN).unwrap();
        let policy = ElasticMemoryPolicy::new(NonZeroU64::MIN, NonZeroU64::MIN, capacity).unwrap();
        let owner = pool.request(policy).unwrap().try_admit().unwrap().unwrap();
        let task = owner
            .bind_task_context(hawdb_core::RuntimeTaskContext::default())
            .unwrap();
        let ledger = QueryMemoryLedger::for_query(&elastic_mem, Some(&task)).unwrap();
        let elastic = SpillBudgetTracker::with_ledger("ElasticJoin", &elastic_mem, &ledger);

        let (e_build, mut e_build_writer) = elastic.create_run("build").unwrap();
        for idx in 0..MAX_SPILL_KEY_DICT_ENTRIES {
            let b = Binding::scalar(format!("k{idx}"), Value::Int(idx as i64));
            e_build_writer.write(idx as u64, &b, &elastic).unwrap();
        }
        e_build_writer.finish().unwrap();

        let (e_probe, mut e_probe_writer) = elastic.create_run("probe").unwrap();
        for idx in 0..probe_rows {
            e_probe_writer
                .write(idx as u64, &probe_binding, &elastic)
                .unwrap();
        }
        e_probe_writer.finish().unwrap();
        assert_eq!(
            e_probe.flushed_bytes(),
            probe_record_bytes * probe_rows as u64
        );
        assert_eq!(
            e_probe
                .memory
                .key_dict
                .get()
                .unwrap()
                .as_slice()
                .iter()
                .map(Arc::as_ref)
                .collect::<Vec<_>>(),
            vec![probe_key]
        );
        let mut e_probe_reader = e_probe.reader().unwrap();
        for idx in 0..probe_rows {
            assert_eq!(
                e_probe_reader.read(4096).unwrap(),
                Some((idx as u64, probe_binding.clone()))
            );
        }
        assert_eq!(e_probe_reader.read(4096).unwrap(), None);
        drop((e_probe_reader, e_probe, e_build));
        assert_eq!(ledger.snapshot().used_bytes, 0);
        assert_eq!(elastic_mem.spill_pool_snapshot().unwrap().active_runs, 0);
        assert_eq!(elastic_mem.spill_pool_snapshot().unwrap().active_bytes, 0);
        std::fs::remove_dir(&elastic_mem.spill_directory).unwrap();
    }

    #[test]
    fn elastic_spill_partial_shared_dict_adopt_releases_lease_and_freezes_inline_fallback() {
        use hawdb_qos::unstable::{ElasticMemoryPolicy, ElasticMemoryPool};

        let memory = test_memory("elastic-partial-adopt");
        let capacity = NonZeroU64::new(64 * 1024).unwrap();
        let pool = ElasticMemoryPool::new(capacity, NonZeroU64::MIN, NonZeroUsize::MIN).unwrap();
        let policy = ElasticMemoryPolicy::new(NonZeroU64::MIN, NonZeroU64::MIN, capacity).unwrap();
        let owner = pool.request(policy).unwrap().try_admit().unwrap().unwrap();
        let task = owner
            .bind_task_context(hawdb_core::RuntimeTaskContext::default())
            .unwrap();
        let ledger = QueryMemoryLedger::for_query(&memory, Some(&task)).unwrap();
        let elastic = SpillBudgetTracker::with_ledger("PartialAdopt", &memory, &ledger);

        // Run 1 populates and publishes a 6-key shared dictionary.
        let (run1, mut writer1) = elastic.create_run("run1").unwrap();
        let mut seed_binding = Binding::values(BTreeMap::new());
        for idx in 0..6 {
            seed_binding
                .values
                .insert(format!("shared_prefix_key_{idx:02}"), Value::Int(idx));
        }
        writer1.write(0, &seed_binding, &elastic).unwrap();
        writer1.finish().unwrap();
        let dict1 = run1
            .memory
            .key_dict
            .get()
            .expect("run1 published shared dict");
        assert_eq!(dict1.as_slice().len(), 6);

        // Run 2 emits row 1 through the shared dictionary, then encounters an
        // unknown key while headroom can cover only a partial prefix copy.
        let (run2, mut writer2) = elastic.create_run("run2").unwrap();
        let row1 = Binding::scalar("shared_prefix_key_00", Value::Int(1));
        writer2.write(1, &row1, &elastic).unwrap();
        assert!(matches!(
            &writer2.key_dict,
            SpillWriterKeyDict::Shared { lease: Some(lease), .. } if lease.bytes() == 0
        ));

        let full_probe = {
            let mut probe = SpillKeyDictBuilder::default();
            let mut single_key_bound = 0usize;
            for (idx, key) in dict1.as_slice().iter().enumerate() {
                if idx == 0 {
                    single_key_bound = probe.builder_memory_bound(key.len());
                }
                probe.intern_arc(key);
            }
            let full_bound = probe.builder_memory_bound(1);
            (single_key_bound, full_bound)
        };
        assert!(full_probe.0 < full_probe.1);

        let holder_account = ledger.account(
            crate::QueryMemoryClass::BlockingState,
            "partial-adopt-holder",
            ledger.budget_bytes(),
        );
        let available = (capacity.get() as usize).saturating_sub(ledger.snapshot().used_bytes);
        // Leave enough room to adopt at least key 0, but not the full 6-key prefix.
        let allow_partial = full_probe.0 + 32;
        assert!(allow_partial < full_probe.1);
        let exhaust = holder_account
            .reserve(available.saturating_sub(allow_partial))
            .unwrap();
        let used_before_row2 = ledger.snapshot().used_bytes;

        let row2 = Binding::scalar("unseen_extra_key_a", Value::Int(2));
        writer2.write(2, &row2, &elastic).unwrap();
        assert!(
            matches!(writer2.key_dict, SpillWriterKeyDict::FrozenShared(_)),
            "failed partial adopt must freeze shared dict to avoid per-row retry storms"
        );
        assert_eq!(
            ledger.snapshot().used_bytes,
            used_before_row2,
            "failed partial adopt must immediately release partial builder lease back to zero"
        );

        // Even after headroom returns, subsequent unknown keys stay frozen inline
        // without re-attempting prefix adoption.
        drop(exhaust);
        let used_before_row3 = ledger.snapshot().used_bytes;
        let row3 = Binding::scalar("unseen_extra_key_b", Value::Int(3));
        writer2.write(3, &row3, &elastic).unwrap();
        assert!(matches!(
            writer2.key_dict,
            SpillWriterKeyDict::FrozenShared(_)
        ));
        assert_eq!(ledger.snapshot().used_bytes, used_before_row3);
        writer2.finish().unwrap();
        assert!(Arc::ptr_eq(
            dict1,
            run2.memory
                .key_dict
                .get()
                .expect("run2 retains shared dict")
        ));

        let mut reader2 = run2.reader().unwrap();
        assert_eq!(reader2.read(4096).unwrap(), Some((1, row1)));
        assert_eq!(reader2.read(4096).unwrap(), Some((2, row2)));
        assert_eq!(reader2.read(4096).unwrap(), Some((3, row3)));
        assert_eq!(reader2.read(4096).unwrap(), None);
        drop((reader2, run2, run1, owner));
        assert_eq!(ledger.snapshot().used_bytes, 0);
        assert_eq!(pool.snapshot().granted_bytes, 0);
        std::fs::remove_dir(&memory.spill_directory).unwrap();
    }

    #[test]
    fn spill_write_preflight_rejections_leave_record_boundaries_intact() {
        let mut memory = test_memory("stream-preflight");
        let binding = Binding::scalar("payload", Value::String("x".repeat(8193)));
        let mut dict = SpillKeyDictBuilder::default();
        dict.intern_binding(&binding);
        let record_bytes =
            (binding_record_encoded_len_with_dict(&binding, Some(SpillKeyLookup::Map(&dict.ids)))
                .unwrap()
                + 8) as u64;
        memory.max_spill_bytes = NonZeroU64::new(record_bytes).unwrap();
        let spill_budget = SpillBudgetTracker::new("Preflight", &memory);
        let (run, mut writer) = spill_budget.create_run("preflight").unwrap();

        let too_large = Binding::scalar("payload", Value::String("x".repeat(8194)));
        let error = writer.write(0, &too_large, &spill_budget).unwrap_err();
        assert!(error.to_string().contains("max_spill_bytes"));
        let mut too_deep = Value::Null;
        for _ in 0..=MAX_VALUE_DEPTH {
            too_deep = Value::List(vec![too_deep]);
        }
        let error = writer
            .write(1, &Binding::scalar("nested", too_deep), &spill_budget)
            .unwrap_err();
        assert!(error
            .to_string()
            .contains("nesting exceeds the safety limit"));
        assert_eq!(spill_budget.used_bytes(), 0);
        let snapshot = memory.spill_pool_snapshot().unwrap();
        assert_eq!(snapshot.active_bytes, 0);
        assert_eq!(snapshot.pending_write_bytes, 0);

        assert_eq!(
            writer.write(2, &binding, &spill_budget).unwrap(),
            record_bytes
        );
        let error = writer
            .write(3, &empty_binding(), &spill_budget)
            .unwrap_err();
        assert!(error.to_string().contains("max_spill_bytes"));
        writer.finish().unwrap();
        assert_eq!(
            std::fs::metadata(run.lease.path()).unwrap().len(),
            record_bytes
        );
        let mut reader = run.reader().unwrap();
        assert_eq!(reader.read(usize::MAX).unwrap(), Some((2, binding)));
        assert_eq!(reader.read(usize::MAX).unwrap(), None);
        drop(reader);
        drop(run);
        let snapshot = memory.spill_pool_snapshot().unwrap();
        assert_eq!(snapshot.active_bytes, 0);
        assert_eq!(snapshot.active_runs, 0);
        std::fs::remove_dir(&memory.spill_directory).unwrap();
    }

    #[test]
    fn streaming_binding_codec_propagates_short_writes_and_io_errors() {
        struct ShortWriter {
            bytes: Vec<u8>,
            fail_after: usize,
        }

        impl Write for ShortWriter {
            fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
                if self.bytes.len() == self.fail_after {
                    return Err(std::io::Error::other("injected spill IO failure"));
                }
                let count = bytes.len().min(3).min(self.fail_after - self.bytes.len());
                self.bytes.extend_from_slice(&bytes[..count]);
                Ok(count)
            }

            fn flush(&mut self) -> std::io::Result<()> {
                Ok(())
            }
        }

        let binding = Binding::scalar(
            "nested",
            Value::List(vec![
                Value::Null,
                Value::Bool(true),
                Value::Int(-7),
                Value::Float(1.5),
                Value::String("payload".to_string()),
                Value::Binary(vec![0, 255, 1]),
                Value::Vector(hawdb_core::Vector::new(&[1.0, -0.0]).unwrap()),
                Value::Uuid(hawdb_core::Uuid::from_bytes([0xa5; 16])),
                Value::Map(BTreeMap::new()),
            ]),
        );
        let encoded_len = binding_encoded_len(&binding).unwrap();
        for fail_after in 0..=encoded_len {
            let mut sink = ShortWriter {
                bytes: Vec::new(),
                fail_after,
            };
            let mut payload = SpillPayloadWriter {
                writer: &mut sink,
                remaining: encoded_len,
            };
            let result = write_binding(&mut payload, &binding);
            assert_eq!(payload.remaining, encoded_len - fail_after);
            if fail_after == encoded_len {
                result.unwrap();
                assert_eq!(
                    read_binding(&mut Cursor::new(sink.bytes.as_slice())).unwrap(),
                    binding
                );
            } else {
                assert!(result
                    .unwrap_err()
                    .to_string()
                    .contains("injected spill IO failure"));
            }
        }
    }

    #[test]
    fn uuid_spill_preflight_checks_every_truncation_and_preserves_alignment() {
        for fill in [0, 8, 0x80, 0xff] {
            let value = Value::Uuid(hawdb_core::Uuid::from_bytes([fill; 16]));
            let mut encoded = Vec::new();
            write_value(&mut encoded, &value, 0).unwrap();
            assert_eq!(encoded.len(), 17);
            for end in 1..encoded.len() {
                let error =
                    estimate_value_memory(&mut Cursor::new(&encoded[..end]), 0, false).unwrap_err();
                assert!(error.to_string().contains("truncated UUID"), "{error}");
            }
            write_value(&mut encoded, &Value::Int(42), 0).unwrap();
            let mut cursor = Cursor::new(encoded.as_slice());
            assert_eq!(estimate_value_memory(&mut cursor, 0, false).unwrap(), 16);
            assert_eq!(cursor.position(), 17);
            assert_eq!(read_value(&mut cursor, 0).unwrap(), Value::Int(42));
            assert_eq!(cursor.position() as usize, encoded.len());
        }
    }

    #[test]
    fn decimal_spill_preflight_rejects_corruption_and_preserves_alignment() {
        let value = Value::Decimal("-9007199254740993.0100".parse().unwrap());
        let mut encoded = Vec::new();
        write_value(&mut encoded, &value, 0).unwrap();
        assert_eq!(encoded.len(), 18);
        assert_eq!(encoded[0], 15);
        for end in 0..encoded.len() {
            assert!(estimate_value_memory(&mut Cursor::new(&encoded[..end]), 0, false).is_err());
            assert!(read_value(&mut Cursor::new(&encoded[..end]), 0).is_err());
        }
        let mut corrupt = encoded.clone();
        corrupt[17] = 39;
        assert!(estimate_value_memory(&mut Cursor::new(corrupt.as_slice()), 0, false).is_err());
        assert!(read_value(&mut Cursor::new(corrupt.as_slice()), 0).is_err());
        let date = Value::Date(hawdb_core::temporal::parse_date("2026-11-01").unwrap());
        write_value(&mut encoded, &date, 0).unwrap();
        write_value(&mut encoded, &Value::Int(42), 0).unwrap();
        let mut cursor = Cursor::new(encoded.as_slice());
        assert_eq!(estimate_value_memory(&mut cursor, 0, false).unwrap(), 17);
        assert_eq!(read_value(&mut cursor, 0).unwrap(), date);
        assert_eq!(read_value(&mut cursor, 0).unwrap(), Value::Int(42));
        assert_eq!(cursor.position() as usize, encoded.len());
    }

    #[test]
    fn shared_pool_rejects_concurrent_bytes_above_global_budget() {
        let mut memory = test_memory("global-bytes");
        memory.max_total_spill_bytes = NonZeroU64::new(80).unwrap();
        let first_budget = SpillBudgetTracker::new("First", &memory);
        let (first_run, mut first_writer) = first_budget.create_run("first").unwrap();
        first_writer
            .write(0, &empty_binding(), &first_budget)
            .unwrap();
        first_writer.finish().unwrap();

        let second_budget = SpillBudgetTracker::new("Second", &memory);
        let (second_run, mut second_writer) = second_budget.create_run("second").unwrap();
        second_writer
            .write(0, &empty_binding(), &second_budget)
            .unwrap();
        let error = second_writer
            .write(1, &empty_binding(), &second_budget)
            .unwrap_err();
        assert!(error
            .to_string()
            .contains("shared max_total_spill_bytes 80"));
        let HawDBError::ResourceBudgetExceeded(details) = error else {
            panic!("expected typed shared spill byte rejection");
        };
        assert_eq!(details.resource, hawdb_core::ResourceBudgetKind::SpillBytes);
        assert_eq!(details.scope, hawdb_core::ResourceBudgetScope::SharedPool);
        assert_eq!(
            (details.requested, details.used, details.budget),
            (40, 80, 80)
        );
        assert_eq!(details.owner, "Second");
        assert_eq!(
            details.budget_option,
            "ExecutionMemoryConfig.max_total_spill_bytes"
        );
        assert_eq!(second_budget.used_bytes(), 40);
        second_writer.finish().unwrap();

        let snapshot = memory.spill_pool_snapshot().unwrap();
        assert_eq!(snapshot.active_bytes, 80);
        assert_eq!(snapshot.active_runs, 2);
        assert_eq!(snapshot.pending_write_bytes, 0);
        drop(second_run);
        drop(first_run);
        let snapshot = memory.spill_pool_snapshot().unwrap();
        assert_eq!(snapshot.active_bytes, 0);
        assert_eq!(snapshot.active_runs, 0);
        std::fs::remove_dir(&memory.spill_directory).unwrap();
    }

    #[test]
    fn shared_pool_releases_run_quota_when_run_is_removed() {
        let mut memory = test_memory("global-runs");
        memory.max_total_spill_runs = NonZeroUsize::new(1).unwrap();
        let first_budget = SpillBudgetTracker::new("First", &memory);
        let (first_run, first_writer) = first_budget.create_run("first").unwrap();
        first_writer.finish().unwrap();

        let second_budget = SpillBudgetTracker::new("Second", &memory);
        let error = match second_budget.create_run("second") {
            Ok(_) => panic!("shared run budget should reject a second live run"),
            Err(error) => error,
        };
        assert!(error.to_string().contains("shared max_total_spill_runs 1"));
        let HawDBError::ResourceBudgetExceeded(details) = error else {
            panic!("expected typed shared spill run rejection");
        };
        assert_eq!(details.resource, hawdb_core::ResourceBudgetKind::SpillRuns);
        assert_eq!(details.scope, hawdb_core::ResourceBudgetScope::SharedPool);
        assert_eq!((details.requested, details.used, details.budget), (1, 1, 1));
        assert_eq!(
            details.budget_option,
            "ExecutionMemoryConfig.max_total_spill_runs"
        );
        assert_eq!(second_budget.run_count(), 0);
        drop(first_run);
        let (second_run, second_writer) = second_budget.create_run("second").unwrap();
        second_writer.finish().unwrap();
        drop(second_run);
        std::fs::remove_dir(&memory.spill_directory).unwrap();
    }

    #[test]
    fn reserve_write_rejects_overflow_without_changing_existing_usage() {
        for pool_limit in [1, 32] {
            let mut memory = test_memory("operator-byte-overflow");
            memory.max_spill_bytes = NonZeroU64::new(u64::MAX).unwrap();
            memory.max_total_spill_bytes = NonZeroU64::new(pool_limit).unwrap();
            let tracker = SpillBudgetTracker::new("Overflow", &memory);
            // Model cumulative usage near the limit without writing exabytes.
            tracker.seed_usage(u64::MAX - 8, 0);

            let result = tracker.reserve_write(16);
            assert!(
                result.is_err(),
                "overflow must fail even when the pool has room"
            );
            assert_eq!(tracker.used_bytes(), u64::MAX - 8);
            let error = result.err().unwrap();
            assert!(error.to_string().contains("max_spill_bytes"));
            let HawDBError::ResourceBudgetExceeded(details) = error else {
                panic!("expected typed operator spill byte overflow");
            };
            assert_eq!(details.resource, hawdb_core::ResourceBudgetKind::SpillBytes);
            assert_eq!(details.scope, hawdb_core::ResourceBudgetScope::Operator);
            assert_eq!(
                (details.requested, details.used, details.budget),
                (16, u64::MAX - 8, u64::MAX)
            );
            assert_eq!(
                details.budget_option,
                "ExecutionMemoryConfig.max_spill_bytes"
            );
            let snapshot = memory.spill_pool_snapshot().unwrap();
            assert_eq!(snapshot.active_bytes, 0);
            assert_eq!(snapshot.pending_write_bytes, 0);
            std::fs::remove_dir(&memory.spill_directory).unwrap();
        }
    }

    #[test]
    fn reserve_write_at_u64_limit_rolls_back_exactly() {
        let mut memory = test_memory("operator-byte-limit");
        memory.max_spill_bytes = NonZeroU64::new(u64::MAX).unwrap();
        let tracker = SpillBudgetTracker::new("Boundary", &memory);
        tracker.seed_usage(u64::MAX - 8, 0);

        let reservation = tracker.reserve_write(8).unwrap();
        assert_eq!(tracker.used_bytes(), u64::MAX);
        assert!(tracker.reserve_write(1).is_err());
        assert_eq!(tracker.used_bytes(), u64::MAX);
        drop(reservation);
        assert_eq!(tracker.used_bytes(), u64::MAX - 8);
        let snapshot = memory.spill_pool_snapshot().unwrap();
        assert_eq!(snapshot.active_bytes, 0);
        assert_eq!(snapshot.pending_write_bytes, 0);
        std::fs::remove_dir(&memory.spill_directory).unwrap();
    }

    #[test]
    fn reserve_write_rolls_back_operator_bytes_when_pool_is_unavailable() {
        let memory = test_memory("pool-unavailable");
        // A regular file occupies the spill directory path, so SpillPool::open's
        // create_dir_all fails during construction and the tracker's `pool`
        // stays `Err` for its whole lifetime.
        std::fs::write(&memory.spill_directory, b"not a directory").unwrap();
        let tracker = SpillBudgetTracker::new("PoolUnavailable", &memory);

        let error = match tracker.reserve_write(1024) {
            Ok(_) => panic!("reserve_write should fail when the spill pool is unavailable"),
            Err(error) => error,
        };
        assert!(error.to_string().contains("spill pool unavailable"));
        assert!(matches!(error, HawDBError::Execution(_)));
        assert_eq!(
            tracker.used_bytes(),
            0,
            "a reservation that fails because the pool is unavailable must not leak operator bytes"
        );

        std::fs::remove_file(&memory.spill_directory).unwrap();
    }

    #[test]
    fn shared_pool_preserves_configured_free_space() {
        let mut memory = test_memory("free-space");
        memory.min_spill_free_bytes = NonZeroU64::new(u64::MAX).unwrap();
        let spill_budget = SpillBudgetTracker::new("FreeSpace", &memory);
        let (run, mut writer) = spill_budget.create_run("free-space").unwrap();
        let error = writer
            .write(0, &empty_binding(), &spill_budget)
            .unwrap_err();
        assert!(error.to_string().contains("min_spill_free_bytes"));
        assert!(
            matches!(error, HawDBError::ResourceBudgetExceeded(ref details)
            if details.scope == hawdb_core::ResourceBudgetScope::FileSystem)
        );
        assert_eq!(spill_budget.used_bytes(), 0);
        drop(writer);
        drop(run);
        let snapshot = memory.spill_pool_snapshot().unwrap();
        assert_eq!(
            (
                snapshot.active_bytes,
                snapshot.pending_write_bytes,
                snapshot.active_runs
            ),
            (0, 0, 0)
        );
        std::fs::remove_dir(&memory.spill_directory).unwrap();
    }

    #[test]
    fn operator_run_quota_is_typed_and_cumulative_after_cleanup() {
        let mut memory = test_memory("operator-run-quota");
        memory.max_spill_runs = NonZeroUsize::MIN;
        let tracker = SpillBudgetTracker::new("Sort", &memory);
        let (run, writer) = tracker.create_run("sort").unwrap();
        drop(writer);
        drop(run);
        let error = tracker
            .create_run("sort")
            .err()
            .expect("cumulative run quota");
        assert_eq!(
            error.to_string(),
            "execution error: Sort exceeded max_spill_runs 1"
        );
        let HawDBError::ResourceBudgetExceeded(details) = error else {
            panic!("expected typed operator run rejection");
        };
        assert_eq!(details.resource, hawdb_core::ResourceBudgetKind::SpillRuns);
        assert_eq!(details.scope, hawdb_core::ResourceBudgetScope::Operator);
        assert_eq!((details.requested, details.used, details.budget), (1, 1, 1));
        assert_eq!(
            details.budget_option,
            "ExecutionMemoryConfig.max_spill_runs"
        );
        assert_eq!(tracker.run_count(), 1);
        assert_eq!(memory.spill_pool_snapshot().unwrap().active_runs, 0);
        std::fs::remove_dir(&memory.spill_directory).unwrap();
    }

    #[test]
    fn pool_startup_removes_only_eligible_hawdb_orphans() {
        let memory = test_memory("orphan-cleanup");
        std::fs::create_dir_all(&memory.spill_directory).unwrap();
        let orphan = memory
            .spill_directory
            .join("hawdb-spill-v1-stale-process-sort-1.spill");
        let unrelated = memory.spill_directory.join("application.data");
        std::fs::write(&orphan, b"orphan").unwrap();
        std::fs::write(&unrelated, b"keep").unwrap();

        let snapshot = memory.spill_pool_snapshot().unwrap();

        assert!(!orphan.exists());
        assert!(unrelated.exists());
        assert_eq!(snapshot.orphan_files_removed, 1);
        assert_eq!(snapshot.orphan_bytes_removed, 6);
        std::fs::remove_file(unrelated).unwrap();
        std::fs::remove_dir(&memory.spill_directory).unwrap();
    }
}
