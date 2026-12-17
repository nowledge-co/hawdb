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

//! Complete manifest validation under the writer's existing operation budget.

use super::io::GenerationIo;
use crate::build_control::checkpoint;
use crate::build_memory::{checked_mul as mul, directory, BuildMemory};
use crate::lexical_projection::admitted_manifest_generation;
use crate::out_of_core::{
    artifact_key::ArtifactKey, SearchOutOfCoreManifestBody, MAX_OUT_OF_CORE_MANIFEST_BYTES,
    OUT_OF_CORE_MANIFEST_FILE, PREVIOUS_MANIFEST_FILE, SYNCED_MANIFEST_FILE,
};
use crate::{HawDBError, Result};
use hawdb_core::RuntimeTaskContext;
use hawdb_storage::file_io::{self as fs, SourceDirectoryIdentity};
use std::collections::BTreeMap;
use std::path::Path;
use std::sync::{LazyLock, Mutex};

static IN_FLIGHT_GENERATIONS: LazyLock<
    Mutex<BTreeMap<SourceDirectoryIdentity, BTreeMap<u64, usize>>>,
> = LazyLock::new(|| Mutex::new(BTreeMap::new()));

#[derive(Debug)]
pub(in crate::out_of_core) struct ReservedGeneration {
    identity: SourceDirectoryIdentity,
    generation: u64,
}

impl Drop for ReservedGeneration {
    fn drop(&mut self) {
        let mut table = IN_FLIGHT_GENERATIONS
            .lock()
            .unwrap_or_else(|error| error.into_inner());
        let Some(entries) = table.get_mut(&self.identity) else {
            return;
        };
        if let Some(count) = entries.get_mut(&self.generation) {
            if *count <= 1 {
                entries.remove(&self.generation);
            } else {
                *count -= 1;
            }
        }
        if entries.is_empty() {
            table.remove(&self.identity);
        }
    }
}

pub(in crate::out_of_core) fn max_manifest_generation(body: &SearchOutOfCoreManifestBody) -> u64 {
    body.segments
        .iter()
        .flat_map(|segment| [segment.generation, segment.objects.lexical_generation])
        .chain(body.mutation_runs.iter().map(|run| run.generation))
        .chain(std::iter::once(body.generation))
        .max()
        .unwrap_or(body.generation)
}

pub(super) struct ActiveIdentity {
    pub(super) generation: u64,
    pub(super) source_graph_commit_epoch: Option<u64>,
    pub(super) resident_snapshot: Option<super::super::ResidentSnapshot>,
    pub(super) resident_snapshot_absent: bool,
    pub(super) storage_format: super::super::SearchOutOfCoreStorageFormat,
}

pub(super) struct ActiveManifest {
    pub(super) identity: ActiveIdentity,
    pub(super) body: SearchOutOfCoreManifestBody,
    pub(super) _decode_memory: hawdb_executor::QueryMemoryLease,
}

pub(super) fn active(
    root: &Path,
    memory: &BuildMemory,
    task: &RuntimeTaskContext,
) -> Result<Option<u64>> {
    Ok(active_identity(root, memory, task)?.map(|identity| identity.generation))
}

pub(super) fn active_identity(
    root: &Path,
    memory: &BuildMemory,
    task: &RuntimeTaskContext,
) -> Result<Option<ActiveIdentity>> {
    Ok(active_manifest(root, memory, task)?.map(|manifest| manifest.identity))
}

pub(super) fn active_manifest(
    root: &Path,
    memory: &BuildMemory,
    task: &RuntimeTaskContext,
) -> Result<Option<ActiveManifest>> {
    let io = GenerationIo::new(memory, task);
    let manifest = io.path(root, Path::new(OUT_OF_CORE_MANIFEST_FILE))?;
    // Preserve the existing absent-path behavior; every materialized file is
    // still read through the same opened handle that supplied its length.
    if !io.native(&[&manifest], || manifest.exists())? {
        return Ok(None);
    }
    let bytes = io.read(&manifest, MAX_OUT_OF_CORE_MANIFEST_BYTES)?;
    let capacity = SearchOutOfCoreManifestBody::decode_capacity(&bytes.bytes, task)?;
    let decode_memory = memory.spool.reserve(capacity)?;
    let body = SearchOutOfCoreManifestBody::decode_with_context(&bytes.bytes, Some(task))?;
    checkpoint(task)?;
    let identity = ActiveIdentity {
        generation: body.generation,
        source_graph_commit_epoch: body.source_graph_commit_epoch,
        resident_snapshot: body.resident_snapshot,
        resident_snapshot_absent: body.resident_snapshot_absent,
        storage_format: crate::out_of_core::migration::source_storage_format(&body),
    };
    Ok(Some(ActiveManifest {
        identity,
        body,
        _decode_memory: decode_memory,
    }))
}

pub(super) fn next(
    root: &Path,
    max_lexical_manifest_bytes: u64,
    memory: &BuildMemory,
    task: &RuntimeTaskContext,
) -> Result<u64> {
    let active = match active(root, memory, task) {
        Ok(None) => return Ok(1),
        Ok(Some(generation)) => generation,
        // A selector this reader cannot read because it is too new is
        // intact: never derive the next generation around it, which would
        // publish over it (#1763).
        Err(
            error @ (HawDBError::Execution(_)
            | HawDBError::ResourceBudgetExceeded(_)
            | HawDBError::FileDescriptors(_)
            | HawDBError::UnsupportedStorageFormat(_)),
        ) => return Err(error),
        Err(_) => {
            checkpoint(task)?;
            latest_lexical(root, max_lexical_manifest_bytes, memory, task)?
        }
    };
    active
        .checked_add(1)
        .ok_or_else(|| HawDBError::Storage("search out-of-core generation overflow".into()))
}

/// Allocates the next monotonic artifact generation under the root's publication
/// lease (#2379). Initializes above `max(active/previous/synced manifest
/// generations, residual stage/ generations, in-flight reservations)`. When
/// `reserve_in_flight` is true, pins the allocated generation in memory until
/// published or dropped so concurrent delta/compaction builders cannot reuse
/// its stage/artifact generation.
pub(in crate::out_of_core) fn allocate_generation(
    root: &Path,
    identity: SourceDirectoryIdentity,
    base_active: Option<u64>,
    max_lexical_manifest_bytes: u64,
    reserve_in_flight: bool,
    memory: &BuildMemory,
    task: &RuntimeTaskContext,
) -> Result<(u64, Option<ReservedGeneration>)> {
    let mut highest = match base_active {
        Some(active) => active,
        None => next(root, max_lexical_manifest_bytes, memory, task)?.saturating_sub(1),
    };
    highest = highest.max(max_disk_generation(root, memory, task)?);
    let mut table = IN_FLIGHT_GENERATIONS
        .lock()
        .unwrap_or_else(|error| error.into_inner());
    let entries = table.entry(identity).or_default();
    if let Some(&in_flight_max) = entries.keys().next_back() {
        highest = highest.max(in_flight_max);
    }
    let allocated = highest
        .checked_add(1)
        .ok_or_else(|| HawDBError::Storage("search out-of-core generation overflow".into()))?;
    let reserved = if reserve_in_flight {
        *entries.entry(allocated).or_insert(0) += 1;
        Some(ReservedGeneration {
            identity,
            generation: allocated,
        })
    } else {
        None
    };
    Ok((allocated, reserved))
}

fn max_disk_generation(
    root: &Path,
    memory: &BuildMemory,
    task: &RuntimeTaskContext,
) -> Result<u64> {
    let io = GenerationIo::new(memory, task);
    let mut max_gen = 0u64;
    for selector_name in [
        OUT_OF_CORE_MANIFEST_FILE,
        PREVIOUS_MANIFEST_FILE,
        SYNCED_MANIFEST_FILE,
    ] {
        checkpoint(task)?;
        let path = io.path(root, Path::new(selector_name))?;
        if !io.native(&[&path], || path.exists())? {
            continue;
        }
        if let Ok(bytes) = io.read(&path, MAX_OUT_OF_CORE_MANIFEST_BYTES)
            && let Ok(body) =
                SearchOutOfCoreManifestBody::decode_with_context(&bytes.bytes, Some(task))
        {
            max_gen = max_gen.max(max_manifest_generation(&body));
        }
    }
    let _directory = memory
        .spool
        .reserve(directory::retained_scan_bytes(root)?)?;
    let startup = memory.spool.reserve(directory::scan_startup_bytes(root)?)?;
    let mut entries = io.native(&[root], || fs::read_dir(root))??;
    drop(startup);
    let mut stage_dirs = Vec::new();
    loop {
        checkpoint(task)?;
        let _entry = memory.spool.reserve(mul(2, directory::ENTRY_NAME_BYTES)?)?;
        let Some(entry) = entries.next() else {
            break;
        };
        let entry = entry?;
        let name = entry.file_name();
        let Some(name_str) = name.to_str() else {
            continue;
        };
        if let Some(stage_gen) = name_str
            .strip_prefix(".search-generation.")
            .and_then(|rest| rest.strip_suffix(".stage"))
            && entry.file_type().is_ok_and(|ft| ft.is_dir())
        {
            if let Ok(parsed) = stage_gen.parse::<u64>() {
                max_gen = max_gen.max(parsed);
            }
            stage_dirs.push(entry.path());
        }
    }
    drop(entries);
    for stage_dir in stage_dirs {
        checkpoint(task)?;
        if let Ok(stage_entries) = io.native(&[&stage_dir], || fs::read_dir(&stage_dir))? {
            for entry in stage_entries.flatten() {
                checkpoint(task)?;
                let name = entry.file_name();
                if let Some(name_str) = name.to_str()
                    && let Some(key) = ArtifactKey::from_file_name(name_str)
                {
                    max_gen = max_gen.max(key.generation());
                }
            }
        }
    }
    Ok(max_gen)
}

fn latest_lexical(
    root: &Path,
    max_bytes: u64,
    memory: &BuildMemory,
    task: &RuntimeTaskContext,
) -> Result<u64> {
    let io = GenerationIo::new(memory, task);
    let _directory = memory
        .spool
        .reserve(directory::retained_scan_bytes(root)?)?;
    let startup = memory.spool.reserve(directory::scan_startup_bytes(root)?)?;
    let mut entries = io.native(&[root], || fs::read_dir(root))??;
    drop(startup);
    let mut latest = 0;
    loop {
        checkpoint(task)?;
        // Native directory records have a u16 byte extent on the supported Unix
        // targets; Windows' fixed WCHAR name is smaller. Keep both the entry's
        // owned name and file_name()'s copy admitted until the iteration ends.
        let _entry = memory.spool.reserve(mul(2, directory::ENTRY_NAME_BYTES)?)?;
        let Some(entry) = entries.next() else {
            break;
        };
        let entry = entry?;
        let name = entry.file_name();
        if name.as_encoded_bytes().len() >= directory::ENTRY_NAME_BYTES {
            return Err(HawDBError::Execution(
                "directory entry exceeds native admission".into(),
            ));
        }
        let Some(name) = name.to_str() else {
            continue;
        };
        let Some(generation) = name
            .strip_prefix("search_lexical.manifest.")
            .and_then(|value| value.strip_suffix(".hawdb"))
            .and_then(|value| value.parse::<u64>().ok())
        else {
            continue;
        };
        let path = io.path(root, Path::new(name))?;
        let bytes = io.read(&path, max_bytes)?;
        if admitted_manifest_generation(&bytes.bytes, memory, task)? == Some(generation) {
            latest = latest.max(generation);
        }
    }
    Ok(latest)
}

#[cfg(test)]
mod tests;
