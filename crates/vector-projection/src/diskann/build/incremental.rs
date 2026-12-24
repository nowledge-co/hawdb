// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

//! FreshDiskANN-style incremental merge: lazy delete consolidation (`ConsolidateDeletes`)
//! over an existing verified base graph plus single-threaded insertion of new vectors,
//! followed by slot permutation to match the compacted document-ordinal layout.

use super::*;
use std::collections::VecDeque;

impl DiskAnnIndex {
    /// Working-memory bound for [`Self::merge_incremental`] (owned inserted vectors).
    pub fn build_memory_bound_incremental(
        base_count: usize,
        live_base_count: usize,
        insert_count: usize,
        dimension: usize,
        config: DiskAnnBuildConfig,
    ) -> Result<usize> {
        Self::incremental_memory_bound(
            base_count,
            live_base_count,
            insert_count,
            dimension,
            true,
            config,
        )
    }

    /// Working-memory bound for [`Self::merge_incremental_mapped`] (mapped inserted vectors).
    pub fn build_memory_bound_incremental_mapped(
        base_count: usize,
        live_base_count: usize,
        insert_count: usize,
        dimension: usize,
        config: DiskAnnBuildConfig,
    ) -> Result<usize> {
        Self::incremental_memory_bound(
            base_count,
            live_base_count,
            insert_count,
            dimension,
            false,
            config,
        )
    }

    fn incremental_memory_bound(
        base_count: usize,
        live_base_count: usize,
        insert_count: usize,
        dimension: usize,
        owned_inserted: bool,
        config: DiskAnnBuildConfig,
    ) -> Result<usize> {
        validate_config(dimension, config)?;
        if live_base_count > base_count {
            return Err(configuration(
                "DiskANN live base count exceeds base graph size",
            ));
        }
        let overflow = || configuration("DiskANN incremental build memory bound overflow");
        let total = live_base_count
            .checked_add(insert_count)
            .ok_or_else(overflow)?;
        let source_total = base_count.checked_add(insert_count).ok_or_else(overflow)?;
        if total > u32::MAX as usize || source_total > u32::MAX as usize {
            return Err(configuration("DiskANN incremental count exceeds u32"));
        }
        let peak_nodes = base_count.max(total);
        let mapped_base = if peak_nodes == 0 {
            0
        } else {
            Self::build_memory_bound_mapped(
                peak_nodes,
                dimension,
                DiskAnnBuildConfig {
                    max_working_bytes: usize::MAX,
                    ..config
                },
            )?
        };
        let inserted_bytes = if owned_inserted {
            insert_count
                .checked_mul(
                    dimension
                        .checked_mul(size_of::<f32>())
                        .and_then(|bytes| bytes.checked_add(size_of::<Vec<f32>>()))
                        .ok_or_else(overflow)?,
                )
                .ok_or_else(overflow)?
        } else {
            0
        };
        // Consolidation and final permutation auxiliary arrays: `deleted`, `seen`,
        // slot maps, and `source_ordinals`.
        let aux_per_node = size_of::<bool>() + 4 * size_of::<u32>();
        let aux_bytes = peak_nodes
            .checked_mul(aux_per_node)
            .and_then(|bytes| bytes.checked_add(total.checked_mul(size_of::<bool>())?))
            .ok_or_else(overflow)?;
        let required = mapped_base
            .checked_add(inserted_bytes)
            .and_then(|bytes| bytes.checked_add(aux_bytes))
            .ok_or_else(overflow)?;
        require_memory(required, config.max_working_bytes)?;
        Ok(required)
    }

    /// Incrementally merge `inserted` vectors (owned) into `base`, consolidating
    /// any slots marked `None` in `base_target_ids` via FreshDiskANN `ConsolidateDeletes`.
    pub fn merge_incremental(
        base: DiskAnnBaseSource,
        base_target_ids: &[Option<u64>],
        inserted: Vec<(u64, Vec<f32>)>,
        config: DiskAnnBuildConfig,
        task: Option<&RuntimeTaskContext>,
    ) -> Result<Self> {
        checkpoint(task)?;
        let mut inserted_target_ids = Vec::with_capacity(inserted.len());
        let mut vectors = Vec::with_capacity(inserted.len());
        for (id, vector) in inserted {
            checkpoint(task)?;
            inserted_target_ids.push(id);
            vectors.push(vector);
        }
        Self::merge_incremental_inner(
            base,
            base_target_ids,
            IncrementalInserted::Owned(vectors),
            &inserted_target_ids,
            config,
            task,
        )
    }

    /// Incrementally merge mapped `inserted_vectors` into `base`, consolidating
    /// any slots marked `None` in `base_target_ids` via FreshDiskANN `ConsolidateDeletes`.
    pub fn merge_incremental_mapped(
        base: DiskAnnBaseSource,
        base_target_ids: &[Option<u64>],
        inserted_vectors: MappedVectors,
        inserted_target_ids: &[u64],
        config: DiskAnnBuildConfig,
        task: Option<&RuntimeTaskContext>,
    ) -> Result<Self> {
        checkpoint(task)?;
        if inserted_vectors.dimension != base.metadata().dimension {
            return Err(configuration(
                "mapped DiskANN inserted vectors differ in dimension",
            ));
        }
        Self::merge_incremental_inner(
            base,
            base_target_ids,
            IncrementalInserted::Mapped(inserted_vectors),
            inserted_target_ids,
            config,
            task,
        )
    }

    fn merge_incremental_inner(
        base: DiskAnnBaseSource,
        base_target_ids: &[Option<u64>],
        inserted: IncrementalInserted,
        inserted_target_ids: &[u64],
        config: DiskAnnBuildConfig,
        task: Option<&RuntimeTaskContext>,
    ) -> Result<Self> {
        checkpoint(task)?;
        let base_meta = *base.metadata();
        let dimension = base_meta.dimension;
        let metric = base_meta.metric;
        validate_config(dimension, config)?;
        if base_meta.max_degree != config.max_degree
            || base_meta.build_beam != config.build_beam
            || base_meta.alpha.to_bits() != config.alpha.to_bits()
            || base_meta.lsg != config.lsg
        {
            return Err(configuration(
                "incremental merge config must match base DiskANN graph parameters",
            ));
        }
        let base_count = base.len();
        if base_target_ids.len() != base_count {
            return Err(configuration(
                "incremental merge base target ID count differs from base graph",
            ));
        }
        let insert_count = inserted.len();
        if inserted_target_ids.len() != insert_count {
            return Err(configuration(
                "incremental merge inserted target ID count differs from vectors",
            ));
        }
        if !base.is_empty() {
            match base_meta.scalar_type {
                DiskAnnScalarType::Float32 => {
                    // Verify little-endian + 4-byte alignment once upfront so inner
                    // distance calls can read base vectors zero-copy without repeating checks.
                    base.vector_slice(0)?;
                }
                DiskAnnScalarType::Float16 => {
                    // Verify the unmapped f16 backing file handle once upfront.
                    let mut byte_scratch = Vec::new();
                    let mut out = Vec::new();
                    base.read_embedding_by_ordinal_with_scratch(
                        0,
                        &mut byte_scratch,
                        &mut out,
                        task,
                    )?;
                }
            }
        }
        let mut deleted_count = 0usize;
        for (index, target) in base_target_ids.iter().enumerate() {
            if index.is_multiple_of(1024) {
                checkpoint(task)?;
            }
            if target.is_none() {
                deleted_count += 1;
            }
        }
        let live_base_count = base_count - deleted_count;
        let total = live_base_count
            .checked_add(insert_count)
            .ok_or_else(|| configuration("DiskANN incremental total count overflow"))?;
        let owned_inserted = matches!(inserted, IncrementalInserted::Owned(_));
        Self::incremental_memory_bound(
            base_count,
            live_base_count,
            insert_count,
            dimension,
            owned_inserted,
            config,
        )?;

        // Validate that surviving base targets and inserted targets form an
        // exact permutation of `0..total`.
        let mut seen_target = vec![false; total];
        for (index, target) in base_target_ids.iter().enumerate() {
            if index.is_multiple_of(1024) {
                checkpoint(task)?;
            }
            if let Some(id) = target {
                let slot = usize::try_from(*id)
                    .ok()
                    .filter(|slot| *slot < total)
                    .ok_or_else(|| {
                        configuration("incremental merge target ID is out of output range")
                    })?;
                if seen_target[slot] {
                    return Err(ProjectionError::DuplicateId(*id));
                }
                seen_target[slot] = true;
            }
        }
        for (index, id) in inserted_target_ids.iter().enumerate() {
            if index.is_multiple_of(256) {
                checkpoint(task)?;
            }
            let slot = usize::try_from(*id)
                .ok()
                .filter(|slot| *slot < total)
                .ok_or_else(|| {
                    configuration("incremental merge target ID is out of output range")
                })?;
            if seen_target[slot] {
                return Err(ProjectionError::DuplicateId(*id));
            }
            seen_target[slot] = true;
        }
        drop(seen_target);

        for index in 0..insert_count {
            yield_checkpoint(task)?;
            let vector = inserted.get(index).expect("validated inserted range");
            validate_query(dimension, metric, vector, task)?;
        }

        if total == 0 {
            return Ok(Self {
                dimension,
                metric,
                config,
                nodes: Vec::new(),
                vectors: Vectors::Owned(Vec::new()),
                radii: Vec::new(),
                order: Vec::new(),
                successor: Vec::new(),
            });
        }
        if live_base_count == 0 {
            return Self::build_from_inserted_only(
                dimension,
                metric,
                inserted,
                inserted_target_ids,
                config,
                task,
            );
        }

        let peak_nodes = base_count.max(total);
        let mut nodes = Vec::with_capacity(peak_nodes);
        let mut deleted = Vec::with_capacity(base_count);
        let mut source_ordinals = Vec::with_capacity(peak_nodes);
        let mut radii = if config.lsg.is_some() {
            Vec::with_capacity(peak_nodes)
        } else {
            Vec::new()
        };
        let mut neighbor_buf = Vec::with_capacity(config.max_degree);
        for (slot, target) in base_target_ids.iter().enumerate() {
            if slot.is_multiple_of(256) {
                checkpoint(task)?;
            }
            base.neighbors_into(slot as u32, &mut neighbor_buf)?;
            let mut neighbors = Vec::with_capacity(config.max_degree);
            neighbors.extend_from_slice(&neighbor_buf);
            nodes.push(Node {
                id: target.unwrap_or(u64::MAX),
                neighbors,
            });
            deleted.push(target.is_none());
            source_ordinals.push(slot as u32);
            if config.lsg.is_some() {
                radii.push(base.local_radius(slot as u32)?);
            }
        }
        let mut entry_point = base_meta
            .entry_point
            .ok_or_else(|| corrupt("nonempty DiskANN graph has no entry point"))?;

        let mut index = Self {
            dimension,
            metric,
            config,
            nodes,
            vectors: Vectors::Incremental(Box::new(IncrementalVectors {
                base,
                inserted,
                source_ordinals,
                cache_id: NEXT_INCREMENTAL_CACHE_ID
                    .fetch_add(1, std::sync::atomic::Ordering::Relaxed),
            })),
            radii,
            order: Vec::with_capacity(peak_nodes),
            successor: vec![0; peak_nodes],
        };

        if deleted_count > 0 {
            entry_point =
                index.consolidate_deletes(&deleted, entry_point, live_base_count, task)?;
        }

        // Maintain a live cyclic successor backbone over compacted base slots
        // `0..live_base_count` for `prune()` during reverse-link updates and
        // empty-neighbor fallback (both with and without prior deletions).
        index.successor.resize(total, 0);
        if live_base_count > 1 {
            for (slot, next) in index.successor[..live_base_count].iter_mut().enumerate() {
                if slot.is_multiple_of(1024) {
                    checkpoint(task)?;
                }
                *next = ((slot + 1) % live_base_count) as u32;
            }
        }

        if insert_count > 0 {
            index.insert_incremental_batch(
                live_base_count,
                insert_count,
                inserted_target_ids,
                entry_point,
                task,
            )?;
        }

        index.finalize_incremental_order(entry_point, total, task)?;
        Ok(index)
    }

    fn build_from_inserted_only(
        dimension: usize,
        metric: VectorDistance,
        inserted: IncrementalInserted,
        inserted_target_ids: &[u64],
        config: DiskAnnBuildConfig,
        task: Option<&RuntimeTaskContext>,
    ) -> Result<Self> {
        match inserted {
            IncrementalInserted::Mapped(vectors)
                if inserted_target_ids
                    .iter()
                    .enumerate()
                    .all(|(index, target)| *target == index as u64) =>
            {
                Self::build_mapped(dimension, metric, vectors, config, task)
            }
            IncrementalInserted::Mapped(vectors) => {
                let mut entries = vec![(0u64, Vec::new()); vectors.len()];
                for (index, target) in inserted_target_ids.iter().enumerate() {
                    checkpoint(task)?;
                    let slice = vectors.get(index).expect("validated mapped range");
                    entries[*target as usize] = (*target, slice.to_vec());
                }
                Self::build(dimension, metric, entries, config, task)
            }
            IncrementalInserted::Owned(vectors) => {
                let mut entries = vec![(0u64, Vec::new()); vectors.len()];
                for (target, vector) in inserted_target_ids.iter().zip(vectors) {
                    checkpoint(task)?;
                    entries[*target as usize] = (*target, vector);
                }
                Self::build(dimension, metric, entries, config, task)
            }
        }
    }

    /// FreshDiskANN `ConsolidateDeletes` followed by compacting dead slots out
    /// of `self.nodes`, `self.radii`, and `source_ordinals`.
    fn consolidate_deletes(
        &mut self,
        deleted: &[bool],
        mut entry_point: u32,
        live_base_count: usize,
        task: Option<&RuntimeTaskContext>,
    ) -> Result<u32> {
        let base_count = deleted.len();
        // Set up a cyclic live successor backbone so any live node whose
        // 1-hop and 2-hop neighbors were all deleted keeps degree >= 1.
        let mut first_live = None;
        let mut prev_live = None;
        for (slot, &is_deleted) in deleted.iter().enumerate() {
            if slot.is_multiple_of(1024) {
                checkpoint(task)?;
            }
            if !is_deleted {
                let slot_u32 = slot as u32;
                if first_live.is_none() {
                    first_live = Some(slot_u32);
                }
                if let Some(prev) = prev_live {
                    self.successor[prev as usize] = slot_u32;
                }
                prev_live = Some(slot_u32);
            }
        }
        if let (Some(first), Some(last)) = (first_live, prev_live) {
            self.successor[last as usize] = first;
        }

        if deleted[entry_point as usize] {
            entry_point = self.find_live_entry_point(deleted, entry_point, task)?;
        }

        if live_base_count == 1 {
            let live_slot = first_live.expect("live_base_count == 1 has a live slot");
            self.nodes[live_slot as usize].neighbors.clear();
        } else {
            let mut seen = vec![0u32; base_count];
            let mut stamp = 0u32;
            let mut candidates = Vec::new();
            for u in 0..base_count {
                if deleted[u] {
                    if u.is_multiple_of(1024) {
                        checkpoint(task)?;
                    }
                    continue;
                }
                let has_deleted_neighbor = self.nodes[u]
                    .neighbors
                    .iter()
                    .any(|&neighbor| deleted[neighbor as usize]);
                if !has_deleted_neighbor {
                    if u.is_multiple_of(256) {
                        checkpoint(task)?;
                    }
                    continue;
                }
                checkpoint(task)?;
                stamp = stamp.wrapping_add(1);
                if stamp == 0 {
                    seen.fill(0);
                    stamp = 1;
                }
                seen[u] = stamp;
                candidates.clear();
                for &neighbor in &self.nodes[u].neighbors {
                    if !deleted[neighbor as usize] {
                        if seen[neighbor as usize] != stamp {
                            seen[neighbor as usize] = stamp;
                            candidates.push(neighbor);
                        }
                    } else {
                        for &two_hop in &self.nodes[neighbor as usize].neighbors {
                            if !deleted[two_hop as usize] && seen[two_hop as usize] != stamp {
                                seen[two_hop as usize] = stamp;
                                candidates.push(two_hop);
                            }
                        }
                    }
                }
                let updated = if candidates.is_empty() {
                    vec![self.successor[u]]
                } else if candidates.len() < self.config.max_degree {
                    candidates.sort_unstable();
                    candidates.clone()
                } else {
                    self.prune(u as u32, &candidates, self.config.alpha, task)?
                };
                self.nodes[u].neighbors = updated;
            }
        }

        // Compact live slots into `0..live_base_count` and remap neighbor indices.
        let mut old_to_live = vec![u32::MAX; base_count];
        let mut write = 0usize;
        for old in 0..base_count {
            if old.is_multiple_of(1024) {
                checkpoint(task)?;
            }
            if !deleted[old] {
                old_to_live[old] = write as u32;
                if write != old {
                    self.nodes.swap(write, old);
                    if let Vectors::Incremental(inc) = &mut self.vectors {
                        inc.source_ordinals.swap(write, old);
                    }
                    if !self.radii.is_empty() {
                        self.radii.swap(write, old);
                    }
                }
                write += 1;
            }
        }
        debug_assert_eq!(write, live_base_count);
        self.nodes.truncate(live_base_count);
        if let Vectors::Incremental(inc) = &mut self.vectors {
            inc.source_ordinals.truncate(live_base_count);
        }
        if !self.radii.is_empty() {
            self.radii.truncate(live_base_count);
        }
        for slot in 0..live_base_count {
            if slot.is_multiple_of(256) {
                checkpoint(task)?;
            }
            let neighbors = &mut self.nodes[slot].neighbors;
            for neighbor in neighbors.iter_mut() {
                let mapped = old_to_live[*neighbor as usize];
                debug_assert_ne!(mapped, u32::MAX);
                *neighbor = mapped;
            }
            neighbors.sort_unstable();
        }
        Ok(old_to_live[entry_point as usize])
    }

    fn find_live_entry_point(
        &self,
        deleted: &[bool],
        deleted_ep: u32,
        task: Option<&RuntimeTaskContext>,
    ) -> Result<u32> {
        let base_count = deleted.len();
        let mut visited = vec![false; base_count];
        let mut queue = VecDeque::new();
        visited[deleted_ep as usize] = true;
        queue.push_back(deleted_ep);
        let mut best: Option<(f64, u32)> = None;
        let mut live_found = 0usize;
        let mut steps = 0usize;
        while let Some(current) = queue.pop_front() {
            steps += 1;
            if steps.is_multiple_of(64) {
                checkpoint(task)?;
            }
            for &neighbor in &self.nodes[current as usize].neighbors {
                if visited[neighbor as usize] {
                    continue;
                }
                visited[neighbor as usize] = true;
                if !deleted[neighbor as usize] {
                    let dist = self.construction_distance(deleted_ep, neighbor, task)?;
                    if best.is_none_or(|(best_dist, best_id)| {
                        dist < best_dist || (dist == best_dist && neighbor < best_id)
                    }) {
                        best = Some((dist, neighbor));
                    }
                    live_found += 1;
                    if live_found >= self.config.build_beam {
                        return Ok(best.expect("live_found >= 1").1);
                    }
                }
                queue.push_back(neighbor);
            }
        }
        if let Some((_, best_node)) = best {
            return Ok(best_node);
        }
        for (slot, &is_deleted) in deleted.iter().enumerate() {
            if !is_deleted {
                return Ok(slot as u32);
            }
        }
        Err(corrupt("no live entry point remains after deletions"))
    }

    fn insert_incremental_batch(
        &mut self,
        live_base_count: usize,
        insert_count: usize,
        inserted_target_ids: &[u64],
        entry_point: u32,
        task: Option<&RuntimeTaskContext>,
    ) -> Result<()> {
        let base_len = match &self.vectors {
            Vectors::Incremental(inc) => inc.base.len(),
            _ => unreachable!("incremental batch expects incremental vectors"),
        };
        let total = live_base_count + insert_count;
        for (i, &target_id) in inserted_target_ids.iter().enumerate() {
            if i.is_multiple_of(256) {
                checkpoint(task)?;
            }
            self.nodes.push(Node {
                id: target_id,
                neighbors: Vec::with_capacity(self.config.max_degree),
            });
            if let Vectors::Incremental(inc) = &mut self.vectors {
                inc.source_ordinals.push((base_len + i) as u32);
            }
        }

        // Set `order[0] = entry_point` so `traverse` (`DiskAnnRead::entry_point`)
        // starts at the live base entry point, and deterministically shuffle the
        // inserted range `live_base_count..total`.
        self.order.clear();
        self.order.push(entry_point);
        let mut insert_order: Vec<u32> = (live_base_count as u32..total as u32).collect();
        let mut random = 0x9e37_79b9_7f4a_7c15u64 ^ (total as u64);
        for position in (1..insert_order.len()).rev() {
            if position.is_multiple_of(1024) {
                checkpoint(task)?;
            }
            random ^= random << 13;
            random ^= random >> 7;
            random ^= random << 17;
            insert_order.swap(position, (random % (position + 1) as u64) as usize);
        }

        self.successor.resize(total, 0);
        // Link inserted nodes in a backbone chain into `entry_point` (or slot 0)
        // so every inserted node retains degree >= 1 even on duplicate vectors.
        for (pos, &slot) in insert_order.iter().enumerate() {
            let next = if pos + 1 < insert_order.len() {
                insert_order[pos + 1]
            } else {
                entry_point
            };
            self.successor[slot as usize] = next;
        }
        if live_base_count == 1 && insert_count >= 1 {
            self.successor[0] = insert_order[0];
        }

        if let Some(lsg) = self.config.lsg {
            self.compute_incremental_radii(live_base_count, total, lsg, task)?;
        }

        let mut scratch = Scratch::new_for_build(total, self.config.build_beam.min(total));
        for &ordinal in &insert_order {
            yield_checkpoint(task)?;
            traverse(
                &*self,
                &mut scratch,
                DiskAnnSearchOptions {
                    beam_width: self.config.build_beam,
                    max_visited: total,
                    max_working_bytes: self.config.max_working_bytes,
                    task,
                    result_bound: None,
                },
                None,
                None,
                |_| Ok(true),
                |other| self.construction_distance(ordinal, other, task),
            )?;
            let neighbors = self.prune(ordinal, &scratch.visited, self.config.alpha, task)?;
            self.nodes[ordinal as usize].neighbors = neighbors;
            self.append_reverse_links(ordinal, self.config.max_degree, self.config.alpha, task)?;
        }
        Ok(())
    }

    fn compute_incremental_radii(
        &mut self,
        start: usize,
        total: usize,
        lsg: LsgBuildConfig,
        task: Option<&RuntimeTaskContext>,
    ) -> Result<()> {
        self.radii.resize(total, 1.0);
        let sample_size = lsg.sample_size.min(total);
        // Deterministic stride sample across `0..total` avoids sorting/copying `total`.
        let step = (total / sample_size.max(1)).max(1);
        let mut samples = Vec::with_capacity(sample_size);
        let mut cursor = 0usize;
        while samples.len() < sample_size && cursor < total {
            samples.push(cursor as u32);
            cursor += step;
        }
        let mut largest = self.radii[..start].iter().copied().fold(0.0f64, f64::max);
        let mut closest = Vec::with_capacity(lsg.neighbors.min(samples.len()));
        for ordinal in start..total {
            yield_checkpoint(task)?;
            closest.clear();
            for &sample in &samples {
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
        let floor = if largest == 0.0 { 1.0 } else { largest * 1e-12 };
        for chunk in self.radii[start..total].chunks_mut(4096) {
            yield_checkpoint(task)?;
            for radius in chunk {
                *radius = radius.max(floor);
            }
        }
        Ok(())
    }

    /// Reorders `self.nodes`, `source_ordinals`, `self.radii`, neighbor links,
    /// and `entry_point` so output slot `i` has `id == i` (`0..total`), preserving
    /// sorted-ID `HDANN002` invariants without copying base vectors.
    fn finalize_incremental_order(
        &mut self,
        entry_point: u32,
        total: usize,
        task: Option<&RuntimeTaskContext>,
    ) -> Result<()> {
        if total > 1 {
            for slot in 0..total {
                if slot.is_multiple_of(1024) {
                    yield_checkpoint(task)?;
                }
                if self.nodes[slot].neighbors.is_empty() {
                    let fallback = if self.successor[slot] as usize != slot {
                        self.successor[slot]
                    } else if slot == 0 {
                        1
                    } else {
                        0
                    };
                    self.nodes[slot].neighbors.push(fallback);
                }
            }
        }

        let mut slot_to_out = vec![0u32; total];
        let mut out_to_slot = vec![0u32; total];
        for (slot, node) in self.nodes.iter().enumerate() {
            if slot.is_multiple_of(1024) {
                yield_checkpoint(task)?;
            }
            let out_idx = node.id as usize;
            slot_to_out[slot] = out_idx as u32;
            out_to_slot[out_idx] = slot as u32;
        }

        let mut permuted_nodes = Vec::with_capacity(total);
        let mut permuted_sources = Vec::with_capacity(total);
        let mut permuted_radii = if !self.radii.is_empty() {
            Vec::with_capacity(total)
        } else {
            Vec::new()
        };

        let old_sources = match &self.vectors {
            Vectors::Incremental(inc) => inc.source_ordinals.as_slice(),
            _ => unreachable!("incremental finalization expects incremental vectors"),
        };

        for (out_idx, &slot) in out_to_slot.iter().enumerate() {
            if out_idx.is_multiple_of(256) {
                yield_checkpoint(task)?;
            }
            let mut neighbors = std::mem::take(&mut self.nodes[slot as usize].neighbors);
            for neighbor in neighbors.iter_mut() {
                *neighbor = slot_to_out[*neighbor as usize];
            }
            neighbors.sort_unstable();
            debug_assert!(neighbors.windows(2).all(|pair| pair[0] < pair[1]));
            debug_assert!(neighbors
                .iter()
                .all(|&neighbor| neighbor != out_idx as u32 && (neighbor as usize) < total));
            permuted_nodes.push(Node {
                id: out_idx as u64,
                neighbors,
            });
            permuted_sources.push(old_sources[slot as usize]);
            if !self.radii.is_empty() {
                permuted_radii.push(self.radii[slot as usize]);
            }
        }

        self.nodes = permuted_nodes;
        if let Vectors::Incremental(inc) = &mut self.vectors {
            inc.source_ordinals = permuted_sources;
        }
        self.radii = permuted_radii;
        let final_entry = slot_to_out[entry_point as usize];
        self.order.clear();
        self.order.push(final_entry);
        self.successor.clear();
        Ok(())
    }
}
