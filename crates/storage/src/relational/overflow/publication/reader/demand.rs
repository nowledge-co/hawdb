// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

//! Scratch scoped to one foreground demand operation. No native descriptor
//! or lock is held across user callbacks or acquisition of a different file.

use super::{
    admit_extent_hydration, durability, publication_error, relational_overflow_extent_file, File,
    RelationalHydrationBudget, RelationalOverflowExtentDescriptor as Extent,
    RelationalOverflowPublicationError as Error, RelationalOverflowRef,
    RelationalOverflowRootManifest, RelationalOverflowRootReader, RelationalValue,
};
use crate::relational::overflow::{
    envelope::{admitted_hydration_budget, decode_for_read},
    runtime_checkpoint,
};
use hawdb_core::RuntimeTaskContext;
use std::{collections::VecDeque, sync::Arc};

const MAX_VALUES: usize = 16;
const MAX_BYTES: usize = 64 * 1024;

#[derive(Default)]
pub(in crate::relational) struct OverflowReadScratch {
    root: Option<Arc<RelationalOverflowRootManifest>>,
    verified: VecDeque<(Extent, RelationalValue)>,
    retained: usize,
    window: Window,
    decoder: Option<crate::compression::DecompressionContext>,
}

impl OverflowReadScratch {
    fn trim(&mut self, limit: usize) {
        while self.retained > limit {
            let (old, _) = self.verified.pop_front().expect("nonempty value cache");
            self.retained -= old.reference.uncompressed_bytes as usize;
        }
    }
}

impl RelationalOverflowRootReader {
    pub(in crate::relational) fn hydrate_for_read(
        &self,
        reference: &RelationalOverflowRef,
        budget: &mut RelationalHydrationBudget,
        task: &RuntimeTaskContext,
        scratch: &mut OverflowReadScratch,
    ) -> Result<RelationalValue, Error> {
        runtime_checkpoint(Some(task)).map_err(publication_error)?;
        if !scratch
            .root
            .as_ref()
            .is_some_and(|root| Arc::ptr_eq(root, &self.manifest))
        {
            scratch.root = Some(Arc::clone(&self.manifest));
            scratch.verified.clear();
            scratch.retained = 0;
            scratch.window = Window::default();
        }
        // A complete reference under this pinned manifest resolves to exactly
        // one descriptor. Reuse that verified mapping without taking the shared
        // descriptor cache lock. FIFO trimming preserves indices from the back.
        let cached = scratch
            .verified
            .iter()
            .rev()
            .enumerate()
            .find(|(_, (extent, _))| extent.reference == *reference)
            .map(|(index, (extent, _))| (index, *extent));
        let descriptor = match cached {
            Some((_, extent)) => extent,
            None => self
                .find_descriptor(reference)?
                .ok_or(Error::MissingExtent(reference.digest))?,
        };
        admit_extent_hydration(reference, descriptor.envelope_bytes, budget)?;
        // The logical counters advance even on hits. Trim optional data
        // first when the caller has less room left for this operation.
        let size = reference.uncompressed_bytes as usize;
        let available = budget.max_memory_bytes - budget.memory_bytes - size;
        let len = descriptor.envelope_bytes as usize;
        scratch.trim(available - len);
        if len > MAX_BYTES || scratch.window.bytes.capacity() > available - scratch.retained {
            scratch.window = Window::default();
        }
        if let Some((index, _)) = cached
            && let Some((_, value)) = scratch.verified.iter().rev().nth(index)
        {
            *budget = admitted_hydration_budget(reference, budget).map_err(publication_error)?;
            return Ok(value.clone());
        }

        // Large values never become persistent scratch, even after failure.
        let mut temporary = Window::default();
        let window = if len > MAX_BYTES {
            &mut temporary
        } else {
            &mut scratch.window
        };
        let remaining = budget.max_compressed_bytes - budget.compressed_bytes;
        let window_limit = (available - scratch.retained).min(remaining).max(len);
        let bytes = window.read(self, &descriptor, window_limit)?;
        let value = decode_for_read(
            reference,
            bytes,
            budget,
            Some(task),
            None,
            Some(descriptor.envelope_crc32c),
            &mut scratch.decoder,
        )
        .map_err(publication_error)?;
        drop(temporary);
        let limit = MAX_BYTES.min(available.saturating_sub(scratch.window.bytes.capacity()));
        if size <= limit {
            scratch.trim(limit - size);
            if scratch.verified.len() == MAX_VALUES {
                let (old, _) = scratch.verified.pop_front().expect("full value cache");
                scratch.retained -= old.reference.uncompressed_bytes as usize;
            }
            scratch.verified.push_back((descriptor, value.clone()));
            scratch.retained += size;
        }
        Ok(value)
    }
}

#[derive(Default)]
struct Window {
    // The logical handle is already owned by the immutable root's cache.
    artifact: Option<(u64, Arc<File>, u64)>,
    start: u64,
    bytes: Vec<u8>,
}

impl Window {
    fn read(
        &mut self,
        root: &RelationalOverflowRootReader,
        extent: &Extent,
        available: usize,
    ) -> Result<&[u8], Error> {
        self.read_with(
            root,
            extent,
            available,
            crate::io::read_native_at_once,
            crate::io::read_exact_at,
        )
    }

    fn read_with(
        &mut self,
        root: &RelationalOverflowRootReader,
        extent: &Extent,
        available: usize,
        once: impl FnOnce(&std::fs::File, &mut [u8], u64) -> std::io::Result<usize>,
        exact: impl FnOnce(&std::fs::File, &mut [u8], u64) -> std::io::Result<()>,
    ) -> Result<&[u8], Error> {
        let offset = extent.physical_offset;
        let generation = extent.physical_generation;
        let len = extent.envelope_bytes as usize;
        let end = offset
            .checked_add(extent.envelope_bytes)
            .ok_or_else(|| Error::Corrupt("overflow extent range overflow".into()))?;
        let mut overlap = None;
        let (file, known_length) = match &self.artifact {
            Some((id, file, length)) if *id == generation => {
                if let Some(pos) = offset
                    .checked_sub(self.start)
                    .and_then(|n| usize::try_from(n).ok())
                {
                    if pos <= self.bytes.len() && len <= self.bytes.len() - pos {
                        return Ok(&self.bytes[pos..pos + len]);
                    }
                    overlap = self.bytes.len().checked_sub(pos);
                }
                (Arc::clone(file), Some(*length))
            }
            _ => {
                let path = root
                    .directory
                    .join(relational_overflow_extent_file(generation));
                (root.cache.open_extent(generation, &path)?, None)
            }
        };
        // Invalidate before a refill so a failed or short read can never
        // expose a mix of the old bytes and the new generation.
        self.artifact = None;
        // Some(0) means exact adjacency. A partial hit already holds the
        // first bytes of this extent, so issue I/O only beyond the old end.
        let prefix = overlap.unwrap_or(0);
        let suffix_offset = offset + prefix as u64;
        let old_len = self.bytes.len();
        self.bytes.copy_within(old_len - prefix.., 0);
        self.bytes.truncate(prefix);
        let length = file
            .with_native(|native| {
                let length = match known_length {
                    Some(length) => length,
                    None => native.metadata()?.len(),
                };
                if end > length {
                    return Ok(length);
                }
                let target = if overlap.is_some() {
                    let remaining = usize::try_from(length - offset).unwrap_or(usize::MAX);
                    available.min(MAX_BYTES).min(remaining).max(len)
                } else {
                    len
                };

                // Speculative capacity is optional even if the logical budget
                // allows it. Fall back to the requested size on allocation refusal.
                let target =
                    if target > len && self.bytes.try_reserve_exact(target - prefix).is_err() {
                        len
                    } else {
                        target
                    };
                self.bytes.reserve_exact(target - prefix);
                self.bytes.resize(target, 0);
                if target > len {
                    // A speculative tail must never make an otherwise readable
                    // requested extent fail. Retry only the required range.
                    if let Ok(count) = once(native, &mut self.bytes[prefix..], suffix_offset)
                        && count >= len - prefix
                    {
                        self.bytes.truncate(prefix + count);
                        return Ok(length);
                    }
                    self.bytes.truncate(len);
                }
                exact(native, &mut self.bytes[prefix..], suffix_offset)?;
                Ok(length)
            })
            .map_err(durability("read overflow extent"))?;
        if end > length {
            return Err(Error::Corrupt(format!(
                "overflow extent {} range ends at {end}, beyond artifact length {length}",
                extent.reference.digest
            )));
        }
        if file.is_immutable() {
            self.artifact = Some((generation, file, length));
        }
        self.start = offset;
        Ok(&self.bytes[..len])
    }
}

#[cfg(test)]
mod tests;
