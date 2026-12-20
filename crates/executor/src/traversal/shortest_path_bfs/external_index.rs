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

const MIN_BUFFER_ENTRIES: usize = 256;
const MAX_BUFFER_ENTRIES: usize = 2048;
const HASH_SLOTS_PER_ENTRY: usize = 2;
const EMPTY_SLOT: u16 = u16::MAX;
const ENTRY_BYTES: usize =
    size_of::<NodeId>() + size_of::<u32>() + HASH_SLOTS_PER_ENTRY * size_of::<u16>();
const LEVELS: usize = 32;
const RECORD_BYTES: u64 = 12;

pub(super) struct Index {
    // Compact Structure-of-Arrays layout paired with an open-addressed `u16`
    // slot table (<= 50% load factor, 16 B/entry total) for O(1) resident
    // probes even at `MAX_BUFFER_ENTRIES = 2048`.
    keys: Vec<NodeId>,
    values: Vec<u32>,
    hash_slots: Vec<u16>,
    capacity: usize,
    // Set once `flush` sorts `keys`/`values` in place so lookups after a
    // failed or cancelled flush remain exact via binary search without
    // rebuilding `hash_slots`.
    sorted: bool,
    runs: [Option<SortedRun>; LEVELS],
    spill: Arc<SpillBudgetTracker>,
}

#[inline]
fn hash_slot(node: NodeId, mask: usize) -> usize {
    let mut x = node.0;
    x = (x ^ (x >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
    x = (x ^ (x >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
    x ^= x >> 31;
    (x as usize) & mask
}

struct SortedRun {
    run: SpillRun,
    count: u64,
    first: NodeId,
    last: NodeId,
}

impl Index {
    pub(super) fn new_min(
        spill: Arc<SpillBudgetTracker>,
        tracker: &mut OperatorMemoryTracker,
    ) -> Result<Self> {
        charge(tracker, Self::min_memory_bytes())?;
        Ok(Self {
            keys: Vec::new(),
            values: Vec::new(),
            hash_slots: Vec::new(),
            capacity: MIN_BUFFER_ENTRIES,
            sorted: false,
            runs: std::array::from_fn(|_| None),
            spill,
        })
    }

    pub(super) fn try_grow_to_budget(&mut self, tracker: &mut OperatorMemoryTracker) {
        debug_assert!(self.keys.is_empty() && self.values.is_empty() && self.hash_slots.is_empty());
        let mut capacity = Self::target_capacity(tracker.budget_bytes);
        while capacity > self.capacity {
            let delta =
                Self::memory_bytes_for_capacity(capacity).saturating_sub(self.memory_bytes());
            if tracker.try_charge_opportunistic(delta) {
                self.capacity = capacity;
                return;
            }
            capacity /= 2;
        }
    }

    /// Materializes the resident SoA buffers once at their final admitted
    /// capacity, falling back cleanly to `MIN_BUFFER_ENTRIES` if an
    /// opportunistic wider allocation hits OS OOM.
    pub(super) fn materialize(&mut self, tracker: &mut OperatorMemoryTracker) -> Result<()> {
        if !self.hash_slots.is_empty() {
            return Ok(());
        }
        match Self::allocate_buffers(self.capacity) {
            Ok((keys, values, hash_slots)) => {
                self.keys = keys;
                self.values = values;
                self.hash_slots = hash_slots;
                Ok(())
            }
            Err(error) => {
                if self.capacity == MIN_BUFFER_ENTRIES {
                    return Err(error);
                }
                let extra = self.memory_bytes().saturating_sub(Self::min_memory_bytes());
                tracker.release(extra);
                self.capacity = MIN_BUFFER_ENTRIES;
                let (keys, values, hash_slots) = Self::allocate_buffers(MIN_BUFFER_ENTRIES)?;
                self.keys = keys;
                self.values = values;
                self.hash_slots = hash_slots;
                Ok(())
            }
        }
    }

    #[cfg(test)]
    pub(super) fn new(
        spill: Arc<SpillBudgetTracker>,
        tracker: &mut OperatorMemoryTracker,
    ) -> Result<Self> {
        let mut index = Self::new_min(spill, tracker)?;
        index.try_grow_to_budget(tracker);
        index.materialize(tracker)?;
        Ok(index)
    }

    #[cfg(test)]
    fn with_capacity(
        spill: Arc<SpillBudgetTracker>,
        tracker: &mut OperatorMemoryTracker,
        capacity: usize,
    ) -> Result<Self> {
        assert!(capacity.is_power_of_two() && capacity <= MAX_BUFFER_ENTRIES);
        charge(tracker, Self::memory_bytes_for_capacity(capacity))?;
        let (keys, values, hash_slots) = Self::allocate_buffers(capacity)?;
        Ok(Self {
            keys,
            values,
            hash_slots,
            capacity,
            sorted: false,
            runs: std::array::from_fn(|_| None),
            spill,
        })
    }

    fn allocate_buffers(capacity: usize) -> Result<(Vec<NodeId>, Vec<u32>, Vec<u16>)> {
        debug_assert!(capacity.is_power_of_two() && capacity <= MAX_BUFFER_ENTRIES);
        let mut keys = Vec::new();
        keys.try_reserve_exact(capacity).map_err(|error| {
            HawDBError::or_stop(&error, || {
                HawDBError::Execution(format!("cannot allocate external visited keys: {error}"))
            })
        })?;
        let mut values = Vec::new();
        values.try_reserve_exact(capacity).map_err(|error| {
            HawDBError::or_stop(&error, || {
                HawDBError::Execution(format!("cannot allocate external visited values: {error}"))
            })
        })?;
        let slot_count = capacity * HASH_SLOTS_PER_ENTRY;
        let mut hash_slots = Vec::new();
        hash_slots.try_reserve_exact(slot_count).map_err(|error| {
            HawDBError::or_stop(&error, || {
                HawDBError::Execution(format!(
                    "cannot allocate external visited hash slots: {error}"
                ))
            })
        })?;
        hash_slots.resize(slot_count, EMPTY_SLOT);
        Ok((keys, values, hash_slots))
    }

    fn target_capacity(budget_bytes: usize) -> usize {
        // Reserve at most 1/8 of the operator budget per side (1/4 across both
        // bidirectional sides), leaving headroom for entries, links, and chains.
        let raw = (budget_bytes / 8) / ENTRY_BYTES;
        let clamped = raw.clamp(MIN_BUFFER_ENTRIES, MAX_BUFFER_ENTRIES);
        (1usize << clamped.ilog2()).max(MIN_BUFFER_ENTRIES)
    }

    fn memory_bytes_for_capacity(capacity: usize) -> usize {
        size_of::<Self>() + capacity * ENTRY_BYTES
    }

    pub(super) fn min_memory_bytes() -> usize {
        Self::memory_bytes_for_capacity(MIN_BUFFER_ENTRIES)
    }

    pub(super) fn memory_bytes(&self) -> usize {
        Self::memory_bytes_for_capacity(self.capacity)
    }

    pub(super) fn get(
        &self,
        node: NodeId,
        checkpoint: &mut dyn FnMut() -> Result<()>,
    ) -> Result<Option<u32>> {
        checkpoint()?;
        if self.sorted {
            if let Ok(pos) = self.keys.binary_search(&node) {
                return Ok(Some(self.values[pos]));
            }
        } else if !self.keys.is_empty() {
            let mask = self.hash_slots.len() - 1;
            let mut slot = hash_slot(node, mask);
            loop {
                let idx = self.hash_slots[slot];
                if idx == EMPTY_SLOT {
                    break;
                }
                let pos = usize::from(idx);
                if self.keys[pos] == node {
                    return Ok(Some(self.values[pos]));
                }
                slot = (slot + 1) & mask;
            }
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
        if self.keys.len() == self.capacity {
            self.flush(checkpoint)?;
        }
        debug_assert!(!self.sorted);
        let pos = self.keys.len();
        let mask = self.hash_slots.len() - 1;
        let mut slot = hash_slot(node, mask);
        while self.hash_slots[slot] != EMPTY_SLOT {
            slot = (slot + 1) & mask;
        }
        self.hash_slots[slot] = pos as u16;
        self.keys.push(node);
        self.values.push(value);
        Ok(())
    }

    fn flush(&mut self, checkpoint: &mut dyn FnMut() -> Result<()>) -> Result<()> {
        checkpoint()?;
        let level = self.runs.iter().position(Option::is_none).ok_or_else(|| {
            HawDBError::Execution("external visited index exceeds its level limit".into())
        })?;
        if !self.sorted {
            sort_soa_by_key(&mut self.keys, &mut self.values);
            self.sorted = true;
        }
        // When level >= 1, merge level 0 directly with the sorted resident
        // buffer into one run instead of spilling the buffer to a throwaway file.
        let (mut candidate, start_level) = if level > 0 {
            let first_run = self.runs[0]
                .as_ref()
                .expect("occupied prefix has level 0 run");
            (
                merge_run_and_slice(first_run, &self.keys, &self.values, &self.spill, checkpoint)?,
                1,
            )
        } else {
            let (run, mut writer) = self.spill.create_run("graph-visited")?;
            let mut out = BufferedRecordWriter::new(&mut writer, &self.spill);
            for (&node, &value) in self.keys.iter().zip(self.values.iter()) {
                out.push(node, value, checkpoint)?;
            }
            out.flush()?;
            writer.finish()?;
            checkpoint()?;
            (
                SortedRun {
                    run,
                    count: self.keys.len() as u64,
                    first: self.keys[0],
                    last: self.keys[self.keys.len() - 1],
                },
                0,
            )
        };
        // A later merge can fail after an earlier one finishes. Keep all
        // published runs until the entire replacement has been flushed.
        for previous in self.runs[start_level..level].iter().flatten() {
            candidate = merge(previous, &candidate, &self.spill, checkpoint)?;
        }
        self.runs[level] = Some(candidate);
        self.runs[..level].fill_with(|| None);
        self.keys.clear();
        self.values.clear();
        self.hash_slots.fill(EMPTY_SLOT);
        self.sorted = false;
        Ok(())
    }
}

/// Zero-allocation in-place introsort (median-of-three quicksort + insertion
/// sort for small partitions + heapsort depth guard) over parallel
/// `(keys, values)` slices.
fn sort_soa_by_key(keys: &mut [NodeId], values: &mut [u32]) {
    debug_assert_eq!(keys.len(), values.len());
    let len = keys.len();
    if len < 2 {
        return;
    }
    let max_depth = (usize::BITS - len.leading_zeros()) * 2;
    introsort_soa(keys, values, max_depth);
}

fn insertion_sort_soa(keys: &mut [NodeId], values: &mut [u32]) {
    for i in 1..keys.len() {
        let key = keys[i];
        let val = values[i];
        let mut j = i;
        while j > 0 && keys[j - 1] > key {
            keys[j] = keys[j - 1];
            values[j] = values[j - 1];
            j -= 1;
        }
        keys[j] = key;
        values[j] = val;
    }
}

fn heapsort_soa(keys: &mut [NodeId], values: &mut [u32]) {
    let len = keys.len();
    fn sift_down(keys: &mut [NodeId], values: &mut [u32], mut root: usize, end: usize) {
        loop {
            let left = root * 2 + 1;
            if left >= end {
                break;
            }
            let right = left + 1;
            let largest = if right < end && keys[right] > keys[left] {
                right
            } else {
                left
            };
            if keys[root] >= keys[largest] {
                break;
            }
            keys.swap(root, largest);
            values.swap(root, largest);
            root = largest;
        }
    }
    for start in (0..len / 2).rev() {
        sift_down(keys, values, start, len);
    }
    for end in (1..len).rev() {
        keys.swap(0, end);
        values.swap(0, end);
        sift_down(keys, values, 0, end);
    }
}

fn introsort_soa(mut keys: &mut [NodeId], mut values: &mut [u32], mut depth_limit: u32) {
    const INSERTION_THRESHOLD: usize = 24;
    while keys.len() > INSERTION_THRESHOLD {
        if depth_limit == 0 {
            heapsort_soa(keys, values);
            return;
        }
        depth_limit -= 1;
        let last = keys.len() - 1;
        let mid = last / 2;
        if keys[mid] < keys[0] {
            keys.swap(0, mid);
            values.swap(0, mid);
        }
        if keys[last] < keys[0] {
            keys.swap(0, last);
            values.swap(0, last);
        }
        if keys[last] < keys[mid] {
            keys.swap(mid, last);
            values.swap(mid, last);
        }
        let pivot = keys[mid];
        keys.swap(mid, last - 1);
        values.swap(mid, last - 1);
        let mut i = 0usize;
        let mut j = last - 1;
        loop {
            loop {
                i += 1;
                if keys[i] >= pivot {
                    break;
                }
            }
            loop {
                j -= 1;
                if keys[j] <= pivot {
                    break;
                }
            }
            if i >= j {
                break;
            }
            keys.swap(i, j);
            values.swap(i, j);
        }
        keys.swap(i, last - 1);
        values.swap(i, last - 1);

        let (left_keys, right_with_pivot_keys) = keys.split_at_mut(i);
        let (left_values, right_with_pivot_values) = values.split_at_mut(i);
        let right_keys = &mut right_with_pivot_keys[1..];
        let right_values = &mut right_with_pivot_values[1..];
        // Always recurse on the smaller partition to guarantee O(log n) stack.
        if left_keys.len() < right_keys.len() {
            introsort_soa(left_keys, left_values, depth_limit);
            keys = right_keys;
            values = right_values;
        } else {
            introsort_soa(right_keys, right_values, depth_limit);
            keys = left_keys;
            values = left_values;
        }
    }
    insertion_sort_soa(keys, values);
}

impl SortedRun {
    fn get(&self, node: NodeId, checkpoint: &mut dyn FnMut() -> Result<()>) -> Result<Option<u32>> {
        if node < self.first || node > self.last {
            return Ok(None);
        }
        let mut reader = self.run.random_reader()?;
        let mut low = 0u64;
        let mut high = self.count;
        const WINDOW_RECORDS: usize = 32;
        while high - low > WINDOW_RECORDS as u64 {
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
        if low < high {
            checkpoint()?;
            let len = (high - low) as usize;
            let mut window = [0u8; WINDOW_RECORDS * RECORD_BYTES as usize];
            let slice = &mut window[..len * RECORD_BYTES as usize];
            reader.seek(SeekFrom::Start(low * RECORD_BYTES))?;
            reader.read_exact(slice)?;
            let mut lo = 0usize;
            let mut hi = len;
            while lo < hi {
                let mid = lo + (hi - lo) / 2;
                let rec = &slice[mid * RECORD_BYTES as usize..(mid + 1) * RECORD_BYTES as usize];
                let key = NodeId(u64::from_le_bytes(rec[..8].try_into().unwrap()));
                match key.cmp(&node) {
                    std::cmp::Ordering::Less => lo = mid + 1,
                    std::cmp::Ordering::Greater => hi = mid,
                    std::cmp::Ordering::Equal => {
                        return Ok(Some(u32::from_le_bytes(rec[8..].try_into().unwrap())));
                    }
                }
            }
        }
        Ok(None)
    }
}

const STREAM_BATCH_RECORDS: usize = 128;
const STREAM_BATCH_BYTES: usize = STREAM_BATCH_RECORDS * RECORD_BYTES as usize;

struct BufferedRecordReader<'a> {
    reader: &'a mut dyn SpillRandomRead,
    remaining: u64,
    buf: [u8; STREAM_BATCH_BYTES],
    pos: usize,
    len: usize,
}

impl<'a> BufferedRecordReader<'a> {
    fn new(reader: &'a mut dyn SpillRandomRead, count: u64) -> Self {
        Self {
            reader,
            remaining: count,
            buf: [0u8; STREAM_BATCH_BYTES],
            pos: 0,
            len: 0,
        }
    }

    fn next(&mut self) -> Result<Option<(NodeId, u32)>> {
        if self.pos == self.len {
            if self.remaining == 0 {
                return Ok(None);
            }
            let take = (self.remaining as usize).min(STREAM_BATCH_RECORDS);
            let bytes = take * RECORD_BYTES as usize;
            self.reader.read_exact(&mut self.buf[..bytes])?;
            self.remaining -= take as u64;
            self.pos = 0;
            self.len = bytes;
        }
        let rec = &self.buf[self.pos..self.pos + RECORD_BYTES as usize];
        self.pos += RECORD_BYTES as usize;
        Ok(Some((
            NodeId(u64::from_le_bytes(rec[..8].try_into().unwrap())),
            u32::from_le_bytes(rec[8..].try_into().unwrap()),
        )))
    }
}

struct BufferedRecordWriter<'a> {
    writer: &'a mut SpillWriter,
    spill: &'a SpillBudgetTracker,
    buf: [u8; STREAM_BATCH_BYTES],
    len: usize,
    flush_threshold: usize,
}

impl<'a> BufferedRecordWriter<'a> {
    fn new(writer: &'a mut SpillWriter, spill: &'a SpillBudgetTracker) -> Self {
        let max_bytes = usize::try_from(spill.max_bytes).unwrap_or(STREAM_BATCH_BYTES);
        let flush_threshold = STREAM_BATCH_BYTES.min(max_bytes).max(RECORD_BYTES as usize);
        Self {
            writer,
            spill,
            buf: [0u8; STREAM_BATCH_BYTES],
            len: 0,
            flush_threshold,
        }
    }

    fn push(
        &mut self,
        node: NodeId,
        value: u32,
        checkpoint: &mut dyn FnMut() -> Result<()>,
    ) -> Result<()> {
        checkpoint()?;
        if self.len + RECORD_BYTES as usize > self.flush_threshold {
            self.flush()?;
        }
        let dst = &mut self.buf[self.len..self.len + RECORD_BYTES as usize];
        dst[..8].copy_from_slice(&node.0.to_le_bytes());
        dst[8..].copy_from_slice(&value.to_le_bytes());
        self.len += RECORD_BYTES as usize;
        Ok(())
    }

    fn flush(&mut self) -> Result<()> {
        if self.len > 0 {
            self.writer.write_fixed(&self.buf[..self.len], self.spill)?;
            self.len = 0;
        }
        Ok(())
    }
}

fn read(reader: &mut dyn SpillRandomRead) -> Result<(NodeId, u32)> {
    let mut bytes = [0u8; RECORD_BYTES as usize];
    reader.read_exact(&mut bytes)?;
    Ok((
        NodeId(u64::from_le_bytes(bytes[..8].try_into().unwrap())),
        u32::from_le_bytes(bytes[8..].try_into().unwrap()),
    ))
}

fn merge_run_and_slice(
    left: &SortedRun,
    right_keys: &[NodeId],
    right_values: &[u32],
    spill: &SpillBudgetTracker,
    checkpoint: &mut dyn FnMut() -> Result<()>,
) -> Result<SortedRun> {
    debug_assert_eq!(right_keys.len(), right_values.len());
    let mut left_raw = left.run.random_reader()?;
    let mut left_reader = BufferedRecordReader::new(&mut *left_raw, left.count);
    let (run, mut writer) = spill.create_run("graph-visited-merge")?;
    let mut out = BufferedRecordWriter::new(&mut writer, spill);
    let mut a = left_reader.next()?;
    let mut right_idx = 0usize;
    while a.is_some() || right_idx < right_keys.len() {
        let b = (right_idx < right_keys.len())
            .then(|| (right_keys[right_idx], right_values[right_idx]));
        match (a, b) {
            (Some(av), Some(bv)) => {
                if av.0 == bv.0 {
                    return Err(HawDBError::Execution(
                        "duplicate external visited key".into(),
                    ));
                }
                if av.0 < bv.0 {
                    out.push(av.0, av.1, checkpoint)?;
                    a = left_reader.next()?;
                } else {
                    out.push(bv.0, bv.1, checkpoint)?;
                    right_idx += 1;
                }
            }
            (Some(av), None) => {
                out.push(av.0, av.1, checkpoint)?;
                a = left_reader.next()?;
            }
            (None, Some(bv)) => {
                out.push(bv.0, bv.1, checkpoint)?;
                right_idx += 1;
            }
            (None, None) => break,
        }
    }
    out.flush()?;
    writer.finish()?;
    checkpoint()?;
    Ok(SortedRun {
        run,
        count: left.count + right_keys.len() as u64,
        first: left.first.min(right_keys[0]),
        last: left.last.max(right_keys[right_keys.len() - 1]),
    })
}

fn merge(
    left: &SortedRun,
    right: &SortedRun,
    spill: &SpillBudgetTracker,
    checkpoint: &mut dyn FnMut() -> Result<()>,
) -> Result<SortedRun> {
    let mut left_raw = left.run.random_reader()?;
    let mut right_raw = right.run.random_reader()?;
    let mut left_reader = BufferedRecordReader::new(&mut *left_raw, left.count);
    let mut right_reader = BufferedRecordReader::new(&mut *right_raw, right.count);
    let (run, mut writer) = spill.create_run("graph-visited-merge")?;
    let mut out = BufferedRecordWriter::new(&mut writer, spill);
    let mut a = left_reader.next()?;
    let mut b = right_reader.next()?;
    while a.is_some() || b.is_some() {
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
        if take_left {
            let (node, value) = a.take().unwrap();
            out.push(node, value, checkpoint)?;
            a = left_reader.next()?;
        } else {
            let (node, value) = b.take().unwrap();
            out.push(node, value, checkpoint)?;
            b = right_reader.next()?;
        }
    }
    out.flush()?;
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
        let mut index =
            Index::with_capacity(fixture.spill.clone(), &mut tracker, MIN_BUFFER_ENTRIES).unwrap();
        let mem = index.memory_bytes();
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
        tracker.release(mem);
        fixture.assert_empty();
    }

    #[test]
    fn budget_scaled_soa_buffer_reduces_flushes_and_degrades_under_tight_budget() {
        let tight_fixture = Fixture::new(1 << 24);
        let mut tight_tracker = OperatorMemoryTracker::new(NonZeroUsize::new(32 * 1024).unwrap());
        let mut tight_index = Index::new(tight_fixture.spill.clone(), &mut tight_tracker).unwrap();
        assert_eq!(tight_index.capacity, MIN_BUFFER_ENTRIES);

        let large_fixture = Fixture::new(1 << 24);
        let mut large_tracker = OperatorMemoryTracker::new(NonZeroUsize::new(128 * 1024).unwrap());
        let mut large_index = Index::new(large_fixture.spill.clone(), &mut large_tracker).unwrap();
        assert_eq!(large_index.capacity, 1024);

        for value in 0..4096u32 {
            let node = NodeId((value as u64 * 2654435761) % 65537);
            tight_index.insert(node, value, &mut || Ok(())).unwrap();
            large_index.insert(node, value, &mut || Ok(())).unwrap();
        }
        for value in 0..4096u32 {
            let node = NodeId((value as u64 * 2654435761) % 65537);
            assert_eq!(tight_index.get(node, &mut || Ok(())).unwrap(), Some(value));
            assert_eq!(large_index.get(node, &mut || Ok(())).unwrap(), Some(value));
        }
        assert!(
            large_fixture.spill.run_count() * 3 < tight_fixture.spill.run_count(),
            "scaled SoA buffer should cut spill runs by >3x: large={} tight={}",
            large_fixture.spill.run_count(),
            tight_fixture.spill.run_count()
        );
        let tight_mem = tight_index.memory_bytes();
        let large_mem = large_index.memory_bytes();
        drop((tight_index, large_index));
        tight_tracker.release(tight_mem);
        large_tracker.release(large_mem);
        assert_eq!(tight_tracker.used_bytes, 0);
        assert_eq!(large_tracker.used_bytes, 0);
        tight_fixture.assert_empty();
        large_fixture.assert_empty();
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
            let mut index =
                Index::with_capacity(spill.clone(), &mut tracker, MIN_BUFFER_ENTRIES).unwrap();
            let mem = index.memory_bytes();
            for value in 0..MIN_BUFFER_ENTRIES {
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
                for value in 0..MIN_BUFFER_ENTRIES {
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
            tracker.release(mem);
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
        let mut index = Index::with_capacity(spill, &mut tracker, MIN_BUFFER_ENTRIES).unwrap();
        let mem = index.memory_bytes();
        for value in 0..=MIN_BUFFER_ENTRIES {
            index
                .insert(NodeId(value as u64), value as u32, &mut || Ok(()))
                .unwrap();
        }
        let before = fixture.memory.spill_pool_snapshot().unwrap();
        assert_eq!(before.active_runs, 1);
        io.arm(Fault::Delete);
        drop(index);
        tracker.release(mem);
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
        let mut index =
            Index::with_capacity(fixture.spill.clone(), &mut tracker, MIN_BUFFER_ENTRIES).unwrap();
        let mem = index.memory_bytes();
        let count = 4 * MIN_BUFFER_ENTRIES;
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
                // The first direct merge (level 0 + buffer) finished and the
                // second merge (level 1 + candidate) has started.
                if fixture.spill.run_count() == runs + 2 {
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
        tracker.release(mem);
        fixture.assert_empty();
    }

    #[test]
    fn merge_cancellation_and_quota_refusal_preserve_inputs_and_release_outputs() {
        for cancel_at in [Some(100), Some(300), None] {
            let fixture = Fixture::new(if cancel_at.is_some() { 1 << 24 } else { 8000 });
            let mut tracker = OperatorMemoryTracker::new(NonZeroUsize::new(1 << 20).unwrap());
            let mut index =
                Index::with_capacity(fixture.spill.clone(), &mut tracker, MIN_BUFFER_ENTRIES)
                    .unwrap();
            let mem = index.memory_bytes();
            for value in 0..2 * MIN_BUFFER_ENTRIES {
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
                fixture.spill.run_count() >= 2,
                "failure must occur inside merge"
            );
            let after = fixture.memory.spill_pool_snapshot().unwrap();
            assert_eq!(after.active_runs, before.active_runs);
            assert_eq!(after.active_bytes, before.active_bytes);
            assert_eq!(after.pending_write_bytes, 0);
            for value in 0..2 * MIN_BUFFER_ENTRIES {
                assert_eq!(
                    index.get(NodeId(value as u64), &mut || Ok(())).unwrap(),
                    Some(value as u32)
                );
            }
            drop(index);
            tracker.release(mem);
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
        let mut index = Index::with_capacity(spill, &mut tracker, MIN_BUFFER_ENTRIES).unwrap();
        let mem = index.memory_bytes();
        for value in 0..MIN_BUFFER_ENTRIES {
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
        for value in 0..MIN_BUFFER_ENTRIES {
            assert_eq!(
                index.get(NodeId(value as u64), &mut || Ok(())).unwrap(),
                Some(value as u32)
            );
        }
        assert_eq!(io.open_count(), 0);
        fixture.assert_empty();
        drop(index);
        tracker.release(mem);
    }

    #[test]
    fn cancellation_and_disk_refusal_return_every_run() {
        for max_bytes in [100, 1 << 24] {
            let fixture = Fixture::new(max_bytes);
            let mut tracker = OperatorMemoryTracker::new(NonZeroUsize::new(1 << 20).unwrap());
            let mut index =
                Index::with_capacity(fixture.spill.clone(), &mut tracker, MIN_BUFFER_ENTRIES)
                    .unwrap();
            let mem = index.memory_bytes();
            for value in 0..MIN_BUFFER_ENTRIES {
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
            tracker.release(mem);
            fixture.assert_empty();
        }
    }
}
