// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

use super::*;
use std::num::NonZeroUsize;

mod incremental;

/// Sampled local radii and the LS exponent affect construction, never queries.
/// Radii are the mean Euclidean distances to the closest sampled neighbors.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct LsgBuildConfig {
    pub sample_size: usize,
    pub neighbors: usize,
    pub exponent: f64,
}

impl Default for LsgBuildConfig {
    fn default() -> Self {
        Self {
            sample_size: 256,
            neighbors: 10,
            exponent: 1.0,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq)]
pub struct DiskAnnBuildConfig {
    pub max_degree: usize,
    pub build_beam: usize,
    /// Vamana's occlusion relaxation, applied to squared construction distances.
    pub alpha: f64,
    pub lsg: Option<LsgBuildConfig>,
    pub max_working_bytes: usize,
    /// Upper bound on construction worker threads. The build uses at most the
    /// CPU parallelism its task was admitted with (one without a task), within
    /// the task's executor-thread limit and `max_working_bytes`. One worker
    /// inserts sequentially; several workers insert in batches and build the
    /// same graph for every worker count.
    pub max_build_threads: NonZeroUsize,
}

impl Default for DiskAnnBuildConfig {
    fn default() -> Self {
        Self {
            max_degree: 32,
            build_beam: 128,
            alpha: 1.2,
            lsg: None,
            max_working_bytes: 64 << 20,
            max_build_threads: NonZeroUsize::MAX,
        }
    }
}

#[derive(Debug)]
struct Node {
    id: u64,
    neighbors: Vec<u32>,
}

/// Raw little-endian `f32` vectors stored contiguously in a read-only mapped
/// file, indexed by ordinal. The graph builder navigates them in place, so a
/// build over a spilled source holds no per-vector heap copy: the kernel pages
/// the file in and out of its page cache, outside the caller's working-memory
/// budget.
#[derive(Debug)]
pub struct MappedVectors {
    map: memmap2::Mmap,
    offset: usize,
    dimension: usize,
    count: usize,
}

impl MappedVectors {
    /// Validates that `map[offset..]` holds exactly `count` vectors of
    /// `dimension` coordinates, 4-byte aligned, on a little-endian target.
    ///
    /// # Safety
    /// The mapped file must stay immutable and unchanged for the lifetime of
    /// this value (the caller owns the spill file exclusively).
    pub unsafe fn new(
        map: memmap2::Mmap,
        offset: usize,
        dimension: usize,
        count: usize,
    ) -> Result<Self> {
        if !cfg!(target_endian = "little") {
            return Err(configuration(
                "mapped DiskANN vectors require a little-endian target",
            ));
        }
        let bytes = count
            .checked_mul(dimension)
            .and_then(|coordinates| coordinates.checked_mul(size_of::<f32>()))
            .ok_or_else(|| configuration("mapped DiskANN vector size overflow"))?;
        let end = offset
            .checked_add(bytes)
            .ok_or_else(|| configuration("mapped DiskANN vector size overflow"))?;
        if dimension == 0
            || end != map.len()
            || !(map.as_ptr() as usize + offset).is_multiple_of(align_of::<f32>())
        {
            return Err(configuration(
                "mapped DiskANN vectors have a wrong length or alignment",
            ));
        }
        Ok(Self {
            map,
            offset,
            dimension,
            count,
        })
    }

    pub fn len(&self) -> usize {
        self.count
    }

    pub fn is_empty(&self) -> bool {
        self.count == 0
    }

    fn get(&self, ordinal: usize) -> Option<&[f32]> {
        if ordinal >= self.count {
            return None;
        }
        let start = self.offset + ordinal * self.dimension * size_of::<f32>();
        // SAFETY: `new` proved the range lies inside the mapping, the base is
        // 4-byte aligned, the target is little-endian, and every bit pattern
        // is a valid `f32`; the mapping is immutable for `self`'s lifetime.
        Some(unsafe {
            std::slice::from_raw_parts(self.map.as_ptr().add(start).cast::<f32>(), self.dimension)
        })
    }
}

#[derive(Debug)]
enum IncrementalInserted {
    Owned(Vec<Vec<f32>>),
    Mapped(MappedVectors),
}

impl IncrementalInserted {
    fn len(&self) -> usize {
        match self {
            Self::Owned(vectors) => vectors.len(),
            Self::Mapped(vectors) => vectors.len(),
        }
    }

    fn get(&self, ordinal: usize) -> Option<&[f32]> {
        match self {
            Self::Owned(vectors) => vectors.get(ordinal).map(Vec::as_slice),
            Self::Mapped(vectors) => vectors.get(ordinal),
        }
    }

    fn heap_bytes(&self) -> usize {
        match self {
            Self::Owned(vectors) => {
                vectors
                    .iter()
                    .map(|vector| vector.capacity() * size_of::<f32>())
                    .sum::<usize>()
                    + vectors.capacity() * size_of::<Vec<f32>>()
            }
            Self::Mapped(_) => 0,
        }
    }
}

#[derive(Debug)]
struct IncrementalVectors {
    base: DiskAnnBaseSource,
    inserted: IncrementalInserted,
    /// Maps each graph slot to its vector source: `< base.len()` reads
    /// zero-copy from `base`, otherwise `inserted[slot - base.len()]`.
    source_ordinals: Vec<u32>,
    /// Monotonic per-instance id keying the thread-local decoded-f16 cache so
    /// unrelated merges never alias after allocator reuse.
    cache_id: u64,
}

const F16_DECODE_CACHE_MAX_BYTES: usize = 4 * 1024 * 1024;
static NEXT_INCREMENTAL_CACHE_ID: std::sync::atomic::AtomicU64 =
    std::sync::atomic::AtomicU64::new(1);

struct F16DecodeCache {
    cache_id: u64,
    dim: usize,
    mask: usize,
    tags: Vec<u32>,
    data: Vec<f32>,
}

impl F16DecodeCache {
    const fn empty() -> Self {
        Self {
            cache_id: 0,
            dim: 0,
            mask: 0,
            tags: Vec::new(),
            data: Vec::new(),
        }
    }

    fn reset(&mut self, cache_id: u64, base_len: usize, dim: usize) {
        let vec_bytes = dim.saturating_mul(std::mem::size_of::<f32>());
        let max_slots = F16_DECODE_CACHE_MAX_BYTES
            .checked_div(vec_bytes)
            .unwrap_or(0);
        let desired = base_len.min(max_slots);
        let slots = if desired == 0 {
            0
        } else {
            let pow = desired.next_power_of_two();
            if pow > max_slots {
                pow / 2
            } else {
                pow
            }
        };
        self.cache_id = cache_id;
        self.dim = dim;
        self.mask = slots.saturating_sub(1);
        self.tags.clear();
        self.tags.resize(slots, u32::MAX);
        self.data.clear();
        self.data.resize(slots.saturating_mul(dim), 0.0);
    }

    fn clear_if_matches(&mut self, cache_id: u64) {
        if self.cache_id == cache_id {
            self.cache_id = 0;
            self.dim = 0;
            self.mask = 0;
            self.tags = Vec::new();
            self.data = Vec::new();
        }
    }

    fn fetch_into(
        &mut self,
        inc: &IncrementalVectors,
        source: u32,
        byte_scratch: &mut Vec<u8>,
        out: &mut Vec<f32>,
        task: Option<&RuntimeTaskContext>,
    ) -> Result<()> {
        let dim = inc.base.metadata().dimension;
        if self.cache_id != inc.cache_id || self.dim != dim {
            self.reset(inc.cache_id, inc.base.len(), dim);
        }
        if self.tags.is_empty() {
            return inc.base.read_embedding_by_ordinal_with_scratch(
                source,
                byte_scratch,
                out,
                task,
            );
        }
        let slot = (source as usize) & self.mask;
        let start = slot * dim;
        if self.tags[slot] == source {
            out.clear();
            out.extend_from_slice(&self.data[start..start + dim]);
            return Ok(());
        }
        inc.base
            .read_embedding_by_ordinal_with_scratch(source, byte_scratch, out, task)?;
        if out.len() == dim {
            self.data[start..start + dim].copy_from_slice(out);
            self.tags[slot] = source;
        }
        Ok(())
    }
}

std::thread_local! {
    static F16_DECODE_CACHE: std::cell::RefCell<F16DecodeCache> =
        const { std::cell::RefCell::new(F16DecodeCache::empty()) };
}

impl Drop for IncrementalVectors {
    fn drop(&mut self) {
        let id = self.cache_id;
        let _ = F16_DECODE_CACHE.try_with(|cell| {
            if let Ok(mut cache) = cell.try_borrow_mut() {
                cache.clear_if_matches(id);
            }
        });
    }
}

#[derive(Debug)]
enum Vectors {
    Owned(Vec<Vec<f32>>),
    Mapped(MappedVectors),
    Incremental(Box<IncrementalVectors>),
}

impl Vectors {
    fn get(&self, ordinal: usize) -> Option<&[f32]> {
        match self {
            Self::Owned(vectors) => vectors.get(ordinal).map(Vec::as_slice),
            Self::Mapped(vectors) => vectors.get(ordinal),
            Self::Incremental(inc) => {
                let &source = inc.source_ordinals.get(ordinal)?;
                let base_len = inc.base.len();
                if (source as usize) < base_len {
                    inc.base.vector_slice(source).ok()
                } else {
                    inc.inserted.get(source as usize - base_len)
                }
            }
        }
    }

    fn heap_bytes(&self) -> usize {
        match self {
            Self::Owned(vectors) => {
                vectors
                    .iter()
                    .map(|vector| vector.capacity() * size_of::<f32>())
                    .sum::<usize>()
                    + vectors.capacity() * size_of::<Vec<f32>>()
            }
            Self::Mapped(_) => 0,
            Self::Incremental(inc) => {
                size_of::<IncrementalVectors>()
                    + inc.source_ordinals.capacity() * size_of::<u32>()
                    + inc.inserted.heap_bytes()
            }
        }
    }
}

/// A private, immutable graph builder result. Database CRUD publishes successor
/// graphs; mutating a graph already visible to an old MVCC pin is forbidden.
/// Reusable per-worker scratch buffers for Vamana robust pruning and
/// reciprocal-link candidate assembly (#2341/#1615/#2163).
struct PruneScratch {
    scored: Vec<Neighbor>,
    candidates: Vec<u32>,
}

impl PruneScratch {
    fn with_capacity(count: usize, config: DiskAnnBuildConfig) -> Self {
        let scored_cap = count.min(
            config
                .build_beam
                .max(config.max_degree)
                .saturating_mul(4)
                .max(64),
        );
        let cand_cap = count.min(config.max_degree.saturating_add(1));
        Self {
            scored: Vec::with_capacity(scored_cap),
            candidates: Vec::with_capacity(cand_cap),
        }
    }
}

/// Bounds parallel reverse-link prune allocations to avoid OOM on oversized
/// configs while staying tight for normal degrees.
fn clamped_degree_capacity(max_degree: usize, upper_bound: usize) -> usize {
    max_degree.min(upper_bound)
}

#[derive(Debug)]
pub struct DiskAnnIndex {
    dimension: usize,
    metric: VectorDistance,
    config: DiskAnnBuildConfig,
    nodes: Vec<Node>,
    vectors: Vectors,
    radii: Vec<f64>,
    /// A deterministic permutation supplies both insertion order and a directed
    /// connectivity backbone. Retaining one backbone edge prevents disconnection
    /// when pruning duplicate vectors or extremely separated clusters.
    order: Vec<u32>,
    successor: Vec<u32>,
}

impl DiskAnnIndex {
    /// Preflight for an exact-capacity owned source, before copying any vectors.
    pub fn build_memory_bound(
        count: usize,
        dimension: usize,
        config: DiskAnnBuildConfig,
    ) -> Result<usize> {
        if count > u32::MAX as usize {
            return Err(configuration("DiskANN source count exceeds ordinal space"));
        }
        validate_config(dimension, config)?;
        let overflow = || configuration("DiskANN build memory bound overflow");
        let per_node = dimension
            .checked_mul(size_of::<f32>())
            .and_then(|bytes| bytes.checked_add(config.max_degree.checked_mul(size_of::<u32>())?))
            .and_then(|bytes| {
                bytes.checked_add(
                    size_of::<(u64, Vec<f32>)>()
                        + size_of::<Node>()
                        + 3 * size_of::<u32>()
                        + size_of::<f64>()
                        + size_of::<Neighbor>(),
                )
            })
            .ok_or_else(overflow)?;
        let required = count
            .checked_mul(per_node)
            .and_then(|bytes| bytes.checked_add(size_of::<Self>()))
            .and_then(|bytes| {
                bytes.checked_add(scratch_bytes(count, config.build_beam.min(count), count).ok()?)
            })
            .and_then(|bytes| {
                bytes.checked_add(
                    config
                        .max_degree
                        .checked_add(1)?
                        .checked_mul(size_of::<u32>() + size_of::<Neighbor>())?,
                )
            })
            .and_then(|bytes| {
                bytes.checked_add(
                    config
                        .lsg
                        .map_or(0, |lsg| lsg.neighbors.min(count))
                        .checked_mul(size_of::<f64>())?,
                )
            })
            .ok_or_else(overflow)?;
        require_memory(required, config.max_working_bytes)?;
        Ok(required)
    }
    /// Consume an admitted private source. IDs are stable within the caller's
    /// source binding; input order cannot affect ties or the resulting graph.
    pub fn build(
        dimension: usize,
        metric: VectorDistance,
        mut entries: Vec<(u64, Vec<f32>)>,
        config: DiskAnnBuildConfig,
        task: Option<&RuntimeTaskContext>,
    ) -> Result<Self> {
        checkpoint(task)?;
        validate_config(dimension, config)?;
        if entries.len() > u32::MAX as usize {
            return Err(configuration("DiskANN node count exceeds u32"));
        }
        let required = build_bytes(&entries, config)?;
        require_memory(required, config.max_working_bytes)?;
        for (_, vector) in &entries {
            validate_query(dimension, metric, vector, task)?;
        }
        // Heapsort is allocation-free; checkpoints also bound comparison work.
        sort_entries(&mut entries, task)?;
        for pair in entries.windows(2) {
            if pair[0].0 == pair[1].0 {
                return Err(ProjectionError::DuplicateId(pair[0].0));
            }
        }
        let count = entries.len();
        let mut index = Self {
            dimension,
            metric,
            config,
            nodes: Vec::with_capacity(count),
            vectors: Vectors::Owned(Vec::with_capacity(count)),
            radii: if config.lsg.is_some() {
                vec![1.0; count]
            } else {
                Vec::new()
            },
            order: (0..count as u32).collect(),
            successor: vec![0; count],
        };
        for (id, vector) in entries {
            yield_checkpoint(task)?;
            index.nodes.push(Node {
                id,
                neighbors: Vec::with_capacity(config.max_degree),
            });
            if let Vectors::Owned(vectors) = &mut index.vectors {
                vectors.push(vector);
            }
        }
        Self::finish_build(index, config, task, required)
    }

    /// Builds over vectors that stay in a read-only mapped spill file. Ordinal
    /// `i` is the vector's graph ID, so the graph is identical to
    /// `build` over `(i, vector_i)` entries. The per-vector copy is not part of
    /// the working-memory bound (see [`Self::build_memory_bound_mapped`]).
    pub fn build_mapped(
        dimension: usize,
        metric: VectorDistance,
        vectors: MappedVectors,
        config: DiskAnnBuildConfig,
        task: Option<&RuntimeTaskContext>,
    ) -> Result<Self> {
        checkpoint(task)?;
        validate_config(dimension, config)?;
        let count = vectors.len();
        if vectors.dimension != dimension {
            return Err(configuration("mapped DiskANN vectors differ in dimension"));
        }
        if count > u32::MAX as usize {
            return Err(configuration("DiskANN node count exceeds u32"));
        }
        let required = Self::build_memory_bound_mapped(count, dimension, config)?;
        for ordinal in 0..count {
            yield_checkpoint(task)?;
            let vector = vectors.get(ordinal).expect("validated mapped vector range");
            validate_query(dimension, metric, vector, task)?;
        }
        let mut index = Self {
            dimension,
            metric,
            config,
            nodes: Vec::with_capacity(count),
            vectors: Vectors::Mapped(vectors),
            radii: if config.lsg.is_some() {
                vec![1.0; count]
            } else {
                Vec::new()
            },
            order: (0..count as u32).collect(),
            successor: vec![0; count],
        };
        for id in 0..count {
            yield_checkpoint(task)?;
            index.nodes.push(Node {
                id: id as u64,
                neighbors: Vec::with_capacity(config.max_degree),
            });
        }
        Self::finish_build(index, config, task, required)
    }

    /// Working-memory bound of [`Self::build_mapped`]: the owned bound minus
    /// the per-vector heap copy.
    pub fn build_memory_bound_mapped(
        count: usize,
        dimension: usize,
        config: DiskAnnBuildConfig,
    ) -> Result<usize> {
        let owned = Self::build_memory_bound(
            count,
            dimension,
            DiskAnnBuildConfig {
                max_working_bytes: usize::MAX,
                ..config
            },
        )?;
        let vector_bytes = count
            .checked_mul(dimension)
            .and_then(|coordinates| coordinates.checked_mul(size_of::<f32>()))
            .ok_or_else(|| configuration("DiskANN build memory bound overflow"))?;
        let required = owned.saturating_sub(vector_bytes);
        require_memory(required, config.max_working_bytes)?;
        Ok(required)
    }

    fn finish_build(
        mut index: Self,
        config: DiskAnnBuildConfig,
        task: Option<&RuntimeTaskContext>,
        required: usize,
    ) -> Result<Self> {
        let count = index.nodes.len();
        // A fixed shuffle avoids a sorted-input graph while remaining replayable.
        let mut random = 0x9e37_79b9_7f4a_7c15u64;
        for position in (1..count).rev() {
            yield_checkpoint(task)?;
            random ^= random << 13;
            random ^= random >> 7;
            random ^= random << 17;
            index
                .order
                .swap(position, (random % (position + 1) as u64) as usize);
        }
        if count < 2 {
            return Ok(index);
        }
        for position in 0..count {
            yield_checkpoint(task)?;
            let ordinal = index.order[position];
            let next = index.order[(position + 1) % count];
            let previous = index.order[(position + count - 1) % count];
            index.successor[ordinal as usize] = next;
            index.nodes[ordinal as usize].neighbors.push(next);
            if next != previous {
                index.nodes[ordinal as usize].neighbors.push(previous);
            }
        }
        if let Some(lsg) = config.lsg {
            index.compute_radii(lsg, task)?;
        }
        let threads = build_threads(count, config, task, required)?;
        if threads == 1 {
            index.insert_sequentially(config, task)?;
            index.enforce_in_degree_floor(config, task)?;
            return Ok(index);
        }
        let mut scratches = (0..threads)
            .map(|_| Scratch::new_for_build(count, config.build_beam.min(count)))
            .collect::<Vec<_>>();
        let mut prune_scratches = (0..threads)
            .map(|_| PruneScratch::with_capacity(count, config))
            .collect::<Vec<_>>();
        let mut reverse = Vec::new();
        let mut target_ranges: Vec<(u32, std::ops::Range<usize>)> = Vec::new();
        // Vamana first removes redundant short edges with alpha=1, then adds
        // longer alternatives using the requested relaxation. With more than one
        // worker, insertions run in batches whose sizes depend only on the node
        // count: each batch searches and prunes against the graph as of the
        // batch start, then applies its forward lists and the pruned reverse
        // links (#1472). The result is the same for every thread count above
        // one; a single worker keeps the sequential insertion order above.
        for alpha in [1.0, config.alpha] {
            let mut start = 0;
            while start < count {
                let end = start + batch_size(start, count);
                let forward = index.map_parallel(
                    &mut scratches,
                    &mut prune_scratches,
                    start..end,
                    task,
                    |index, scratch, prune_scratch, position| {
                        let ordinal = index.order[position];
                        traverse(
                            index,
                            scratch,
                            DiskAnnSearchOptions {
                                beam_width: config.build_beam,
                                max_visited: count,
                                max_working_bytes: config.max_working_bytes,
                                task,
                                result_bound: None,
                            },
                            None,
                            None,
                            |_| Ok(true),
                            |other| index.construction_distance(ordinal, other, task),
                        )?;
                        let mut out = Vec::with_capacity(clamped_degree_capacity(
                            config.max_degree,
                            scratch.visited.len().saturating_add(1),
                        ));
                        index.prune_into(
                            ordinal,
                            &scratch.visited,
                            alpha,
                            task,
                            &mut prune_scratch.scored,
                            &mut out,
                        )?;
                        Ok(out)
                    },
                )?;
                for (position, neighbors) in (start..end).zip(forward) {
                    let ordinal = index.order[position];
                    index.nodes[ordinal as usize].neighbors = neighbors;
                }
                // Reverse links are pruned under the same metric and degree cap,
                // once per target with every new source of this batch.
                reverse.clear();
                for position in start..end {
                    checkpoint(task)?;
                    let ordinal = index.order[position];
                    for &other in &index.nodes[ordinal as usize].neighbors {
                        if !index.nodes[other as usize].neighbors.contains(&ordinal) {
                            reverse.push((other, ordinal));
                        }
                    }
                }
                reverse.sort_unstable();
                target_ranges.clear();
                for (index, &(other, _)) in reverse.iter().enumerate() {
                    match target_ranges.last_mut() {
                        Some((target, range)) if *target == other => range.end = index + 1,
                        _ => target_ranges.push((other, index..index + 1)),
                    }
                }
                let pruned = index.map_parallel(
                    &mut scratches,
                    &mut prune_scratches,
                    0..target_ranges.len(),
                    task,
                    |index, _, prune_scratch, slot| {
                        let (other, range) = &target_ranges[slot];
                        let existing = &index.nodes[*other as usize].neighbors;
                        let source_count = range.end - range.start;
                        prune_scratch.candidates.clear();
                        prune_scratch
                            .candidates
                            .reserve(existing.len().saturating_add(source_count));
                        prune_scratch.candidates.extend_from_slice(existing);
                        prune_scratch
                            .candidates
                            .extend(reverse[range.clone()].iter().map(|&(_, ordinal)| ordinal));
                        if prune_scratch.candidates.len() < config.max_degree {
                            prune_scratch.candidates.sort_unstable();
                            return Ok(prune_scratch.candidates.clone());
                        }
                        let mut out = Vec::with_capacity(clamped_degree_capacity(
                            config.max_degree,
                            prune_scratch.candidates.len().saturating_add(1),
                        ));
                        index.prune_into(
                            *other,
                            &prune_scratch.candidates,
                            alpha,
                            task,
                            &mut prune_scratch.scored,
                            &mut out,
                        )?;
                        Ok(out)
                    },
                )?;
                for ((other, _), neighbors) in target_ranges.drain(..).zip(pruned) {
                    index.nodes[other as usize].neighbors = neighbors;
                }
                start = end;
                // All batch workers have joined here, so cooperative yield is safe.
                yield_checkpoint(task)?;
            }
        }
        drop(prune_scratches);
        drop(scratches);
        index.enforce_in_degree_floor(config, task)?;
        Ok(index)
    }

    pub fn config(&self) -> DiskAnnBuildConfig {
        self.config
    }

    pub(super) fn with_vector<T>(
        &self,
        ordinal: u32,
        task: Option<&RuntimeTaskContext>,
        f: impl FnOnce(&[f32]) -> Result<T>,
    ) -> Result<T> {
        match &self.vectors {
            Vectors::Incremental(inc)
                if inc.base.metadata().scalar_type == DiskAnnScalarType::Float16 =>
            {
                let &source = inc
                    .source_ordinals
                    .get(ordinal as usize)
                    .ok_or_else(|| corrupt("DiskANN ordinal is outside its pinned graph"))?;
                let base_len = inc.base.len();
                if (source as usize) < base_len {
                    std::thread_local! {
                        static F16_SCRATCH_A: std::cell::RefCell<(Vec<u8>, Vec<f32>)> =
                            const { std::cell::RefCell::new((Vec::new(), Vec::new())) };
                        static F16_SCRATCH_B: std::cell::RefCell<(Vec<u8>, Vec<f32>)> =
                            const { std::cell::RefCell::new((Vec::new(), Vec::new())) };
                    }
                    // Allow nested `with_vector` calls (e.g. `construction_distance`
                    // comparing two base f16 ordinals) without RefCell panics.
                    let run = |cell: &std::cell::RefCell<(Vec<u8>, Vec<f32>)>| {
                        let mut scratch = cell.borrow_mut();
                        let (byte_scratch, vec_scratch) = &mut *scratch;
                        F16_DECODE_CACHE.with(|cache_cell| {
                            let mut cache = cache_cell.borrow_mut();
                            cache.fetch_into(inc, source, byte_scratch, vec_scratch, task)
                        })?;
                        f(vec_scratch.as_slice())
                    };
                    F16_SCRATCH_A.with(|a| {
                        if a.try_borrow_mut().is_ok() {
                            run(a)
                        } else {
                            F16_SCRATCH_B.with(run)
                        }
                    })
                } else {
                    let vector = inc
                        .inserted
                        .get(source as usize - base_len)
                        .ok_or_else(|| corrupt("DiskANN ordinal is outside its pinned graph"))?;
                    f(vector)
                }
            }
            _ => f(self.vector(ordinal)?),
        }
    }

    pub(super) fn vector(&self, ordinal: u32) -> Result<&[f32]> {
        self.vectors
            .get(ordinal as usize)
            .ok_or_else(|| corrupt("DiskANN ordinal is outside its pinned graph"))
    }

    pub fn local_radius(&self, ordinal: u32) -> Option<f64> {
        self.radii.get(ordinal as usize).copied()
    }

    pub fn retained_bytes(&self) -> usize {
        size_of::<Self>()
            + self.nodes.capacity() * size_of::<Node>()
            + (self.order.capacity() + self.successor.capacity()) * size_of::<u32>()
            + self.radii.capacity() * size_of::<f64>()
            + self.vectors.heap_bytes()
            + self
                .nodes
                .iter()
                .map(|node| node.neighbors.capacity() * size_of::<u32>())
                .sum::<usize>()
    }

    /// The single-worker construction: each insertion sees every earlier one.
    fn insert_sequentially(
        &mut self,
        config: DiskAnnBuildConfig,
        task: Option<&RuntimeTaskContext>,
    ) -> Result<()> {
        let count = self.nodes.len();
        let mut scratch = Scratch::new_for_build(count, config.build_beam.min(count));
        let mut prune_scratch = PruneScratch::with_capacity(count, config);
        for alpha in [1.0, config.alpha] {
            for position in 0..count {
                yield_checkpoint(task)?;
                let ordinal = self.order[position];
                traverse(
                    &*self,
                    &mut scratch,
                    DiskAnnSearchOptions {
                        beam_width: config.build_beam,
                        max_visited: count,
                        max_working_bytes: config.max_working_bytes,
                        task,
                        result_bound: None,
                    },
                    None,
                    None,
                    |_| Ok(true),
                    |other| self.construction_distance(ordinal, other, task),
                )?;
                let mut neighbors = std::mem::take(&mut self.nodes[ordinal as usize].neighbors);
                self.prune_into(
                    ordinal,
                    &scratch.visited,
                    alpha,
                    task,
                    &mut prune_scratch.scored,
                    &mut neighbors,
                )?;
                self.nodes[ordinal as usize].neighbors = neighbors;
                self.append_reverse_links_with_scratch(
                    ordinal,
                    config.max_degree,
                    alpha,
                    task,
                    &mut prune_scratch,
                )?;
            }
        }
        Ok(())
    }

    pub(super) fn append_reverse_links(
        &mut self,
        ordinal: u32,
        max_degree: usize,
        alpha: f64,
        task: Option<&RuntimeTaskContext>,
    ) -> Result<()> {
        let mut prune_scratch = PruneScratch::with_capacity(self.nodes.len(), self.config);
        self.append_reverse_links_with_scratch(ordinal, max_degree, alpha, task, &mut prune_scratch)
    }

    fn append_reverse_links_with_scratch(
        &mut self,
        ordinal: u32,
        max_degree: usize,
        alpha: f64,
        task: Option<&RuntimeTaskContext>,
        prune_scratch: &mut PruneScratch,
    ) -> Result<()> {
        // Reverse links are pruned under the same metric and degree cap.
        for position in 0..self.nodes[ordinal as usize].neighbors.len() {
            let other = self.nodes[ordinal as usize].neighbors[position];
            let other_neighbors = &mut self.nodes[other as usize].neighbors;
            if other_neighbors.contains(&ordinal) {
                continue;
            }
            if other_neighbors.len() + 1 < max_degree {
                // Room left: a reverse link is just appended (the
                // standard Vamana rule); only a full list is pruned.
                other_neighbors.push(ordinal);
                other_neighbors.sort_unstable();
                continue;
            }
            prune_scratch.candidates.clear();
            prune_scratch
                .candidates
                .reserve(other_neighbors.len().saturating_add(1));
            prune_scratch.candidates.extend_from_slice(other_neighbors);
            prune_scratch.candidates.push(ordinal);
            let mut out = std::mem::take(other_neighbors);
            self.prune_into(
                other,
                &prune_scratch.candidates,
                alpha,
                task,
                &mut prune_scratch.scored,
                &mut out,
            )?;
            self.nodes[other as usize].neighbors = out;
        }
        Ok(())
    }

    /// Runs `work` for every item of `items` against this frozen graph, on up
    /// to `scratches.len()` threads, and returns the results in item order.
    /// Small batches run inline. The first error in item order is returned.
    fn map_parallel<T: Send>(
        &self,
        scratches: &mut [Scratch],
        prune_scratches: &mut [PruneScratch],
        items: std::ops::Range<usize>,
        task: Option<&RuntimeTaskContext>,
        work: impl Fn(&Self, &mut Scratch, &mut PruneScratch, usize) -> Result<T> + Sync,
    ) -> Result<Vec<T>> {
        let threads = scratches
            .len()
            .min(prune_scratches.len())
            .min(items.len().div_ceil(MIN_ITEMS_PER_THREAD))
            .max(1);
        if threads == 1 {
            let scratch = &mut scratches[0];
            let prune_scratch = &mut prune_scratches[0];
            return items
                .map(|item| {
                    checkpoint(task)?;
                    work(self, scratch, prune_scratch, item)
                })
                .collect();
        }
        let chunk = items.len().div_ceil(threads);
        let work = &work;
        let parts = std::thread::scope(|scope| {
            let handles = scratches[..threads]
                .iter_mut()
                .zip(prune_scratches[..threads].iter_mut())
                .enumerate()
                .map(|(thread, (scratch, prune_scratch))| {
                    let first = items.start + thread * chunk;
                    let last = (first + chunk).min(items.end);
                    scope.spawn(move || {
                        (first..last)
                            .map(|item| {
                                checkpoint(task)?;
                                work(self, scratch, prune_scratch, item)
                            })
                            .collect::<Result<Vec<T>>>()
                    })
                })
                .collect::<Vec<_>>();
            handles
                .into_iter()
                .map(|handle| match handle.join() {
                    Ok(result) => result,
                    Err(payload) => std::panic::resume_unwind(payload),
                })
                .collect::<Vec<_>>()
        });
        let mut results = Vec::with_capacity(items.len());
        for part in parts {
            results.extend(part?);
        }
        Ok(results)
    }

    fn construction_distance(
        &self,
        left: u32,
        right: u32,
        task: Option<&RuntimeTaskContext>,
    ) -> Result<f64> {
        let raw = self.with_vector(left, task, |vector| self.distance(vector, right, task))?;
        let squared = match self.metric {
            VectorDistance::Euclidean => raw * raw,
            // Squared Euclidean distance after unit normalization.
            VectorDistance::Cosine => 2.0 * raw,
        };
        Ok(if let Some(lsg) = self.config.lsg {
            squared / (self.radii[left as usize] * self.radii[right as usize]).powf(lsg.exponent)
        } else {
            squared
        })
    }

    pub(super) fn prune(
        &self,
        ordinal: u32,
        candidates: &[u32],
        alpha: f64,
        task: Option<&RuntimeTaskContext>,
    ) -> Result<Vec<u32>> {
        let mut scored = Vec::with_capacity(candidates.len());
        let mut selected = Vec::with_capacity(clamped_degree_capacity(
            self.config.max_degree,
            candidates.len().saturating_add(1),
        ));
        self.prune_into(ordinal, candidates, alpha, task, &mut scored, &mut selected)?;
        Ok(selected)
    }

    fn prune_into(
        &self,
        ordinal: u32,
        candidates: &[u32],
        alpha: f64,
        task: Option<&RuntimeTaskContext>,
        scored: &mut Vec<Neighbor>,
        selected: &mut Vec<u32>,
    ) -> Result<()> {
        scored.clear();
        if scored.capacity() < candidates.len() {
            scored.reserve(candidates.len() - scored.len());
        }
        for &other in candidates {
            checkpoint(task)?;
            if other != ordinal {
                scored.push(Neighbor {
                    ordinal: other,
                    id: self.id(other)?,
                    distance: self.construction_distance(ordinal, other, task)?,
                    expanded: false,
                });
            }
        }
        // Provider ordinals are unique and traversal visits each at most once;
        // reciprocal lists also preserve uniqueness.
        scored.sort_unstable_by(Neighbor::compare);
        // Robust prune scans the candidates nearest-first and each kept one
        // occludes later ones, so the far tail of a large visited set rarely
        // survives; checking it costs one distance per selected neighbour per
        // candidate. Only the nearest `build_beam` candidates (never fewer than
        // `max_degree`) are considered. On 100K real-text 1,024-d vectors this
        // builds 2.7x faster; a pool of `max_degree` is 4.7x faster but loses
        // filtered-search recall (role filter 0.99 -> 0.86), so the pool follows
        // the build beam (see the PR for the sweep).
        scored.truncate(self.config.build_beam.max(self.config.max_degree).max(1));
        selected.clear();
        for candidate in scored.iter() {
            checkpoint(task)?;
            if selected.len() == self.config.max_degree - 1 {
                break;
            }
            let mut occluded = false;
            for &neighbor in selected.iter() {
                if alpha * self.construction_distance(neighbor, candidate.ordinal, task)?
                    <= candidate.distance
                {
                    occluded = true;
                    break;
                }
            }
            if !occluded {
                selected.push(candidate.ordinal);
            }
        }
        let backbone = self.successor[ordinal as usize];
        if !selected.contains(&backbone) {
            selected.push(backbone);
        }
        selected.sort_unstable();
        Ok(())
    }

    /// Ensures low in-degree vertices (occluded out of neighbors' lists during
    /// reverse-edge pruning, #1971) receive reverse links from their nearest
    /// out-neighbors without exceeding `max_degree`, breaking the Hamiltonian
    /// backbone ring, or pushing any donor target below the floor.
    fn enforce_in_degree_floor(
        &mut self,
        config: DiskAnnBuildConfig,
        task: Option<&RuntimeTaskContext>,
    ) -> Result<()> {
        let count = self.nodes.len();
        if count <= 2 || config.max_degree <= 2 {
            return Ok(());
        }
        let target_in_degree = (config.max_degree / 4)
            .clamp(1, 8)
            .min(count - 1)
            .min(config.max_degree - 1);
        if target_in_degree <= 1 {
            // The Hamiltonian backbone ring already guarantees in-degree >= 1.
            return Ok(());
        }
        let mut in_degree = vec![0u32; count];
        for ordinal in 0..count {
            checkpoint(task)?;
            for &neighbor in &self.nodes[ordinal].neighbors {
                in_degree[neighbor as usize] += 1;
            }
        }
        let mut ranked_out: Vec<Neighbor> = Vec::with_capacity(config.max_degree);
        for v in 0..count {
            if (in_degree[v] as usize) >= target_in_degree {
                continue;
            }
            yield_checkpoint(task)?;
            ranked_out.clear();
            for &u in &self.nodes[v].neighbors {
                if u as usize == v {
                    continue;
                }
                ranked_out.push(Neighbor {
                    ordinal: u,
                    id: self.id(u)?,
                    distance: self.construction_distance(v as u32, u, task)?,
                    expanded: false,
                });
            }
            ranked_out.sort_unstable_by(Neighbor::compare);

            let v_u32 = v as u32;
            for candidate in &ranked_out {
                if (in_degree[v] as usize) >= target_in_degree {
                    break;
                }
                let u = candidate.ordinal;
                let u_idx = u as usize;
                if self.nodes[u_idx].neighbors.contains(&v_u32) {
                    continue;
                }
                if self.nodes[u_idx].neighbors.len() < config.max_degree {
                    self.nodes[u_idx].neighbors.push(v_u32);
                    self.nodes[u_idx].neighbors.sort_unstable();
                    in_degree[v] += 1;
                    continue;
                }
                let backbone = self.successor[u_idx];
                let mut best_victim: Option<(usize, u32, f64, u32, u64)> = None;
                for pos in 0..self.nodes[u_idx].neighbors.len() {
                    let w = self.nodes[u_idx].neighbors[pos];
                    let w_deg = in_degree[w as usize];
                    if w == backbone || (w_deg as usize) <= target_in_degree {
                        continue;
                    }
                    let dist = self.construction_distance(u, w, task)?;
                    let wid = self.id(w)?;
                    let replace = match best_victim {
                        None => true,
                        Some((_, _, best_dist, best_deg, best_id)) => dist
                            .total_cmp(&best_dist)
                            .then_with(|| w_deg.cmp(&best_deg))
                            .then_with(|| wid.cmp(&best_id))
                            .is_gt(),
                    };
                    if replace {
                        best_victim = Some((pos, w, dist, w_deg, wid));
                    }
                }
                if let Some((pos, w, _, _, _)) = best_victim {
                    self.nodes[u_idx].neighbors[pos] = v_u32;
                    self.nodes[u_idx].neighbors.sort_unstable();
                    in_degree[w as usize] -= 1;
                    in_degree[v] += 1;
                }
            }
        }
        Ok(())
    }

    #[cfg(test)]
    pub(super) fn successor_for_test(&self, ordinal: u32) -> u32 {
        self.successor[ordinal as usize]
    }

    #[cfg(test)]
    pub(super) fn strip_non_backbone_incoming_for_test(&mut self, target_ordinal: u32) {
        for u in 0..self.nodes.len() {
            if self.successor[u] != target_ordinal {
                self.nodes[u].neighbors.retain(|&n| n != target_ordinal);
            }
        }
    }

    fn compute_radii(
        &mut self,
        lsg: LsgBuildConfig,
        task: Option<&RuntimeTaskContext>,
    ) -> Result<()> {
        let sample_size = lsg.sample_size.min(self.nodes.len());
        let mut closest = Vec::with_capacity(lsg.neighbors.min(sample_size));
        let mut largest = 0.0f64;
        for ordinal in 0..self.nodes.len() {
            closest.clear();
            for &sample in self.order.iter().take(sample_size) {
                checkpoint(task)?;
                if sample as usize == ordinal {
                    continue;
                }
                let raw = self.with_vector(ordinal as u32, task, |vector| {
                    self.distance(vector, sample, task)
                })?;
                let radius = match self.metric {
                    VectorDistance::Euclidean => raw,
                    VectorDistance::Cosine => (2.0 * raw).sqrt(),
                };
                let position = closest.partition_point(|value| *value < radius);
                if position < lsg.neighbors {
                    if closest.len() == lsg.neighbors {
                        closest.pop();
                    }
                    closest.insert(position, radius);
                }
            }
            let radius = closest.iter().sum::<f64>() / closest.len().max(1) as f64;
            self.radii[ordinal] = radius;
            largest = largest.max(radius);
        }
        // Identical points have a zero neighborhood radius. A relative floor
        // avoids NaN/Inf while preserving the scale of nondegenerate datasets.
        let floor = if largest == 0.0 { 1.0 } else { largest * 1e-12 };
        for chunk in self.radii.chunks_mut(4096) {
            checkpoint(task)?;
            for radius in chunk {
                *radius = radius.max(floor);
            }
        }
        Ok(())
    }
}

impl DiskAnnRead for DiskAnnIndex {
    fn len(&self) -> usize {
        self.nodes.len()
    }
    fn dimension(&self) -> usize {
        self.dimension
    }
    fn max_degree(&self) -> usize {
        self.config.max_degree
    }
    fn metric(&self) -> VectorDistance {
        self.metric
    }
    fn entry_point(&self) -> Option<u32> {
        self.order.first().copied()
    }
    fn ids_are_sorted(&self) -> bool {
        true
    }
    fn id(&self, ordinal: u32) -> Result<u64> {
        self.nodes
            .get(ordinal as usize)
            .map(|node| node.id)
            .ok_or_else(|| corrupt("DiskANN ordinal is outside its pinned graph"))
    }
    fn neighbors(&self, ordinal: u32) -> Result<impl Iterator<Item = u32>> {
        Ok(self
            .nodes
            .get(ordinal as usize)
            .ok_or_else(|| corrupt("DiskANN ordinal is outside its pinned graph"))?
            .neighbors
            .iter()
            .copied())
    }
    fn distance(
        &self,
        query: &[f32],
        ordinal: u32,
        task: Option<&RuntimeTaskContext>,
    ) -> Result<f64> {
        self.with_vector(ordinal, task, |vector| {
            distance(self.metric, query, vector, task)
        })
    }
    fn distance_prepared(
        &self,
        query: &hawdb_core::vector::PreparedVectorQuery<'_>,
        ordinal: u32,
        task: Option<&RuntimeTaskContext>,
    ) -> Result<f64> {
        self.with_vector(ordinal, task, |vector| {
            with_distance_work(task, |checkpoint| {
                query.distance_slices_with_work(self.metric, vector, checkpoint)
            })
        })
    }
    fn distances_prepared(
        &self,
        query: &hawdb_core::vector::PreparedVectorQuery<'_>,
        ordinals: [u32; 4],
        task: Option<&RuntimeTaskContext>,
    ) -> Result<[f64; 4]> {
        if matches!(
            &self.vectors,
            Vectors::Incremental(inc)
                if inc.base.metadata().scalar_type == DiskAnnScalarType::Float16
        ) {
            let mut distances = [0.0; 4];
            for (distance, ordinal) in distances.iter_mut().zip(ordinals) {
                checkpoint(task)?;
                *distance = self.distance_prepared(query, ordinal, task)?;
            }
            return Ok(distances);
        }
        checkpoint(task)?;
        let rows = [
            self.vector(ordinals[0])?,
            self.vector(ordinals[1])?,
            self.vector(ordinals[2])?,
            self.vector(ordinals[3])?,
        ];
        with_distance_work(task, |checkpoint| {
            query.distances_slices_with_work(self.metric, rows, checkpoint)
        })
    }
}

pub(super) fn validate_config(dimension: usize, config: DiskAnnBuildConfig) -> Result<()> {
    if dimension == 0 || dimension > u32::MAX as usize {
        return Err(configuration("DiskANN dimension must be a positive u32"));
    }
    if config.max_degree < 2
        || config.max_degree > u32::MAX as usize
        || config.build_beam < config.max_degree
        || config.build_beam > u32::MAX as usize
        || !config.alpha.is_finite()
        || config.alpha < 1.0
    {
        return Err(configuration(
            "DiskANN requires degree >= 2, build beam >= degree and finite alpha >= 1",
        ));
    }
    if let Some(lsg) = config.lsg
        && (lsg.sample_size < 2
            || lsg.sample_size > u32::MAX as usize
            || lsg.neighbors == 0
            || lsg.neighbors > lsg.sample_size
            || !lsg.exponent.is_finite()
            || lsg.exponent <= 0.0
            || lsg.exponent > 2.0)
    {
        return Err(configuration(
            "LSG requires 0 < neighbors <= sample size, sample size >= 2 and exponent in (0, 2]",
        ));
    }
    Ok(())
}

/// Batches start at one insertion and double up to 1% of the nodes (at least
/// one), as in parallel Vamana implementations. The schedule depends only on
/// the node count, so the graph does not depend on the thread count.
const MAX_BATCH_DIVISOR: usize = 100;

fn batch_size(start: usize, count: usize) -> usize {
    let largest = (count / MAX_BATCH_DIVISOR).max(1);
    start.clamp(1, largest).min(count - start)
}

#[cfg(test)]
pub(super) fn batch_size_for_test(start: usize, count: usize) -> usize {
    batch_size(start, count)
}

#[cfg(test)]
pub(super) fn batch_bytes_for_test(count: usize, config: DiskAnnBuildConfig) -> usize {
    batch_bytes(count, config).unwrap()
}

#[cfg(test)]
pub(super) fn build_threads_for_test(
    count: usize,
    config: DiskAnnBuildConfig,
    task: Option<&RuntimeTaskContext>,
    base_bytes: usize,
) -> usize {
    build_threads(count, config, task, base_bytes).unwrap()
}

/// Each thread below this many items costs more to start than it saves.
const MIN_ITEMS_PER_THREAD: usize = 8;

/// Worker threads: the configured cap, the task's admitted CPU parallelism
/// (one without a task) and executor-thread limit, and the threads whose
/// private traversal scratch and the batch buffers still fit in
/// `max_working_bytes` beyond the sequential bound.
fn build_threads(
    count: usize,
    config: DiskAnnBuildConfig,
    task: Option<&RuntimeTaskContext>,
    base_bytes: usize,
) -> Result<usize> {
    let mut threads = config
        .max_build_threads
        .get()
        .min(task.map_or(1, |task| task.admitted_parallelism().get()));
    if let Some(limit) = task.and_then(RuntimeTaskContext::executor_thread_limit) {
        threads = threads.min(limit.get());
    }
    let per_thread = scratch_bytes(count, config.build_beam.min(count), count)?
        .checked_add(
            count
                .checked_mul(size_of::<u32>())
                .ok_or_else(|| configuration("DiskANN build memory bound overflow"))?,
        )
        .ok_or_else(|| configuration("DiskANN build memory bound overflow"))?;
    // Several workers also hold the largest batch's forward lists and
    // reverse-link buffers; one sequential worker needs neither.
    let batch = batch_bytes(count, config)
        .ok_or_else(|| configuration("DiskANN build memory bound overflow"))?;
    let spare = config
        .max_working_bytes
        .saturating_sub(base_bytes)
        .saturating_sub(batch);
    let fitting = 1 + spare / per_thread.max(1);
    Ok(if fitting < 2 {
        1
    } else {
        threads.min(fitting).max(1)
    })
}

/// Forward lists and reverse-link buffers of the largest insertion batch.
fn batch_bytes(count: usize, config: DiskAnnBuildConfig) -> Option<usize> {
    (count / MAX_BATCH_DIVISOR)
        .max(1)
        .checked_mul(config.max_degree)?
        .checked_mul(2 * size_of::<(u32, u32)>() + size_of::<u32>() + size_of::<(u32, Vec<u32>)>())
}

fn build_bytes(entries: &Vec<(u64, Vec<f32>)>, config: DiskAnnBuildConfig) -> Result<usize> {
    let overflow = || configuration("DiskANN build memory bound overflow");
    let count = entries.len();
    let mut bytes = entries
        .capacity()
        .checked_mul(size_of::<(u64, Vec<f32>)>())
        .and_then(|bytes| bytes.checked_add(size_of::<DiskAnnIndex>()))
        .ok_or_else(overflow)?;
    for (_, vector) in entries {
        bytes = bytes
            .checked_add(
                vector
                    .capacity()
                    .checked_mul(size_of::<f32>())
                    .ok_or_else(overflow)?,
            )
            .ok_or_else(overflow)?;
    }
    let per_node = config
        .max_degree
        .checked_mul(size_of::<u32>())
        .and_then(|bytes| {
            bytes.checked_add(
                size_of::<Node>() + 3 * size_of::<u32>() + size_of::<f64>() + size_of::<Neighbor>(),
            )
        })
        .ok_or_else(overflow)?;
    bytes = bytes
        .checked_add(count.checked_mul(per_node).ok_or_else(overflow)?)
        .and_then(|bytes| {
            bytes.checked_add(scratch_bytes(count, config.build_beam.min(count), count).ok()?)
        })
        .and_then(|bytes| {
            bytes.checked_add(
                config
                    .max_degree
                    .checked_add(1)?
                    .checked_mul(size_of::<u32>() + size_of::<Neighbor>())?,
            )
        })
        .ok_or_else(overflow)?;
    if let Some(lsg) = config.lsg {
        bytes = bytes
            .checked_add(
                lsg.neighbors
                    .min(count)
                    .checked_mul(size_of::<f64>())
                    .ok_or_else(overflow)?,
            )
            .ok_or_else(overflow)?;
    }
    Ok(bytes)
}

fn sort_entries(entries: &mut [(u64, Vec<f32>)], task: Option<&RuntimeTaskContext>) -> Result<()> {
    fn sift(
        entries: &mut [(u64, Vec<f32>)],
        mut root: usize,
        task: Option<&RuntimeTaskContext>,
    ) -> Result<()> {
        while root < entries.len() / 2 {
            checkpoint(task)?;
            let left = root * 2 + 1;
            let right = left + 1;
            let child = if right < entries.len() && entries[right].0 > entries[left].0 {
                right
            } else {
                left
            };
            if entries[root].0 >= entries[child].0 {
                break;
            }
            entries.swap(root, child);
            root = child;
        }
        Ok(())
    }
    for root in (0..entries.len() / 2).rev() {
        sift(entries, root, task)?;
    }
    for end in (1..entries.len()).rev() {
        checkpoint(task)?;
        entries.swap(0, end);
        sift(&mut entries[..end], 0, task)?;
    }
    Ok(())
}

#[cfg(test)]
mod prune_scratch_tests {
    use super::*;

    #[test]
    fn prune_scratch_reuses_buffers_and_clamps_oversized_config() {
        let oversized = DiskAnnBuildConfig {
            max_degree: usize::MAX,
            build_beam: usize::MAX,
            ..DiskAnnBuildConfig::default()
        };
        let scratch = PruneScratch::with_capacity(64, oversized);
        assert!(scratch.scored.capacity() <= 64);
        assert!(scratch.candidates.capacity() <= 64);
        assert_eq!(clamped_degree_capacity(usize::MAX, 12), 12);

        let entries: Vec<(u64, Vec<f32>)> = (0..24u64)
            .map(|id| {
                let x = (id as f32 + 1.0).sin();
                let y = (id as f32 + 1.0).cos();
                let z = ((id * 7) as f32).sin();
                (id, vec![x, y, z, 0.5])
            })
            .collect();
        let cfg = DiskAnnBuildConfig {
            max_degree: 6,
            build_beam: 16,
            alpha: 1.2,
            ..DiskAnnBuildConfig::default()
        };
        let index = DiskAnnIndex::build(4, VectorDistance::Cosine, entries, cfg, None)
            .expect("build small index");
        let candidates: Vec<u32> = (0..24u32).collect();
        let mut scratch = PruneScratch::with_capacity(index.len(), cfg);
        let mut out = Vec::with_capacity(cfg.max_degree);
        let first_scored_ptr = scratch.scored.as_ptr();
        let first_out_ptr = out.as_ptr();
        for alpha in [1.0, 1.5] {
            for ordinal in [0u32, 3, 11] {
                let expected = index
                    .prune(ordinal, &candidates, alpha, None)
                    .expect("reference prune");
                index
                    .prune_into(
                        ordinal,
                        &candidates,
                        alpha,
                        None,
                        &mut scratch.scored,
                        &mut out,
                    )
                    .expect("prune_into");
                assert_eq!(out, expected);
                assert_eq!(scratch.scored.as_ptr(), first_scored_ptr);
                assert_eq!(out.as_ptr(), first_out_ptr);
            }
        }
    }
}
