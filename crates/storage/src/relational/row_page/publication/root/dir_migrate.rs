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

//! Incremental, bounded, crash-resumable background migration from legacy flat
//! row-page manifests (`SKRPGM02..=05`) to chunked COW directories (`SKRPGM06` +
//! `SKRPDB01`).
//!
//! All staging state lives under `<data_dir>/.row-dir-migrate/`. Existing
//! committed manifests, flat descriptor/key files, and physical page artifacts
//! are never mutated during staging. When staging catches up to the current
//! published generation, the next checkpoint atomically installs
//! `relational-row-dir-{dir_generation}.blocks.hawdb` and publishes `SKRPGM06`.

use super::super::{
    durability, relational_row_page_dir_blocks_file, RelationalRowPagePublicationError,
    RelationalRowPageRootManifest, RelationalRowPageRootReader, RelationalRowPageTableRoot,
    RowPageDirBlockRef, RowPageDirTableRoot, DEFAULT_ROW_PAGE_DIR_INTERIOR_FANOUT,
    DEFAULT_ROW_PAGE_DIR_LEAF_FANOUT,
};
use super::dir_tree::{
    descriptor_to_leaf, interior_bounds, leaf_bounds, read_block_from_file, PrebuiltChunkedBase,
    CHUNKED_DIR_FORMAT_VERSION,
};
use crate::background::CheckpointWorkContext;
use crate::durability::{durable_replace_file, sync_directory, sync_directory_now};
use crate::file_io::{self as fs, File, OpenOptions};
use crate::native_file_identity::{self, NativeIdentity};
use hawdb_integrity::{integrity_digest, Sha256Digest, SHA256_BYTES};
use hawdb_storage_codec::row_page_dir::{
    encode_block, RowPageDirBlock, RowPageDirInteriorEntry, RowPageDirLeafEntry,
    MAX_ROW_PAGE_DIR_TREE_HEIGHT,
};
use std::collections::{BTreeMap, VecDeque};
use std::io::{Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};

/// Private scratch directory inside a branch data directory holding resumable
/// background directory migration state.
pub const ROW_DIR_MIGRATE_DIR: &str = ".row-dir-migrate";
/// Default number of leaf blocks (16 descriptors each) built per cooperative step.
pub const DEFAULT_MIGRATE_LEAVES_PER_STEP: usize = 4;

const STATE_FILE_NAME: &str = "state.bin";
const BLOCKS_FILE_NAME: &str = "blocks.dir";
const STATE_HEADER_PREFIX: &[u8; 8] = b"SKRPDMG1";
const STATE_SCHEMA_REV: u16 = 2;
const STATE_TRAILER_BYTES: usize = 4 + SHA256_BYTES;
const BLOCK_REF_BYTES: usize = 8 + 8 + 4 + 4 + SHA256_BYTES;
const MAX_STATE_BYTES: u64 = 16 * 1024 * 1024;
const COPY_BUF_BYTES: usize = 64 * 1024;
/// A compacted blocks file that `state.bin` may already name.
const NEXT_BLOCKS_FILE_NAME: &str = "blocks.next";
const OWNED_STAGING_NAMES: [&str; 3] = [STATE_FILE_NAME, BLOCKS_FILE_NAME, NEXT_BLOCKS_FILE_NAME];
/// Unreachable staged bytes tolerated beyond the reachable ones before the
/// staging area is rewritten.
const DEAD_BLOCK_SLACK_BYTES: u64 = 64 * 1024;
/// Bounds the search for an unused scratch name past crash leftovers.
const MAX_SCRATCH_NAME_ATTEMPTS: u32 = 1024;
static SCRATCH_SEQUENCE: AtomicU64 = AtomicU64::new(0);

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RowPageDirMigrateStep {
    /// Completed a bounded batch; more work remains.
    Progress,
    /// Caller asked to yield mid-batch; progress was synced and saved.
    Yield,
    /// All tables in `base_generation` are staged and ready for atomic cutover.
    Ready,
    /// The manifest is already `SKRPGM06` (or has no generation to migrate).
    NotNeeded,
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct MigrateState {
    base_generation: u64,
    base_root_set_digest: Sha256Digest,
    dir_generation: u64,
    dir_valid_bytes: u64,
    blocks_identity: [u8; NativeIdentity::BYTE_LEN],
    leaf_fanout: u16,
    interior_fanout: u16,
    completed_tables: BTreeMap<String, Option<RowPageDirTableRoot>>,
    pending_tables: VecDeque<String>,
    next_descriptor_ordinal: u64,
    in_progress_levels: Vec<Vec<RowPageDirInteriorEntry>>,
}

impl MigrateState {
    fn new(
        base: &RelationalRowPageRootManifest,
        leaf_fanout: usize,
        interior_fanout: usize,
        blocks_identity: [u8; NativeIdentity::BYTE_LEN],
    ) -> Self {
        let leaf_fanout = leaf_fanout.clamp(2, u16::MAX as usize) as u16;
        let interior_fanout = interior_fanout.clamp(2, u16::MAX as usize) as u16;
        let pending_tables = base.tables.iter().map(|t| t.table.clone()).collect();
        Self {
            base_generation: base.generation,
            base_root_set_digest: base.root_set_digest,
            dir_generation: base.generation,
            dir_valid_bytes: 0,
            blocks_identity,
            leaf_fanout,
            interior_fanout,
            completed_tables: BTreeMap::new(),
            pending_tables,
            next_descriptor_ordinal: 0,
            in_progress_levels: Vec::new(),
        }
    }

    fn is_ready(&self) -> bool {
        self.pending_tables.is_empty() && self.in_progress_levels.is_empty()
    }

    fn to_prebuilt(&self) -> PrebuiltChunkedBase {
        PrebuiltChunkedBase {
            dir_generation: self.dir_generation,
            dir_bytes: self.dir_valid_bytes,
            table_roots: self.completed_tables.clone(),
        }
    }
}

/// Resumable incremental builder that converts a flat `SKRPGM02..=05` row-page
/// root into staged `SKRPDB01` directory blocks without mutating live files.
pub struct RowPageDirMigrator {
    migrate_dir: PathBuf,
    state: MigrateState,
    blocks_file: File,
}

impl RowPageDirMigrator {
    /// Returns `true` when `manifest` is a legacy flat row-page root that
    /// should be migrated to `SKRPGM06`.
    pub fn needs_migration(manifest: &RelationalRowPageRootManifest) -> bool {
        manifest.format_version < CHUNKED_DIR_FORMAT_VERSION && manifest.generation > 0
    }

    /// Removes the `.row-dir-migrate/` staging directory only after verifying
    /// it is a real non-symlink directory containing exclusively owned staging
    /// files with matching identity. Preserves unknown, symlinked, or replaced
    /// entries untouched.
    pub fn discard(data_dir: &Path) -> Result<(), RelationalRowPagePublicationError> {
        let dir = data_dir.join(ROW_DIR_MIGRATE_DIR);
        if !ensure_real_directory(&dir)? {
            return Ok(());
        }
        // A committed compaction is still under its temporary name: removing
        // the state first would leave a file nothing can account for.
        recover_compaction(data_dir, &dir)?;
        if remove_if_empty(data_dir, &dir)? {
            return Ok(());
        }
        if !dir_has_only_owned_names(&dir)? {
            return Err(RelationalRowPagePublicationError::Admission(
                "row-dir migration directory contains unexpected entries; preserving".to_string(),
            ));
        }
        let Some(state) = load_state(&dir) else {
            return Err(RelationalRowPagePublicationError::Admission(
                "row-dir migration state missing or invalid; preserving directory".to_string(),
            ));
        };
        let blocks_path = dir.join(BLOCKS_FILE_NAME);
        let has_blocks = verify_blocks_path_identity(&blocks_path, &state)?;
        let state_path = dir.join(STATE_FILE_NAME);
        if has_blocks {
            fs::remove_file(&blocks_path)
                .map_err(durability("remove row-dir migration blocks file"))?;
            // Persist this before the ownership record goes: blocks without
            // state cannot be verified, so they would have to be preserved.
            sync_directory_now(&dir).map_err(durability("sync row-dir migration directory"))?;
        }
        fs::remove_file(&state_path).map_err(durability("remove row-dir migration state"))?;
        fs::remove_dir(&dir).map_err(durability("remove row-dir migration directory"))?;
        sync_directory(data_dir).map_err(durability("sync data dir after migrate cleanup"))
    }

    /// Opens an existing verified resumable migrator or exclusively creates a
    /// fresh staging directory against `base`. If an existing `.row-dir-migrate/`
    /// lacks valid owned state, contains unknown entries, or has replaced or
    /// symlinked staging files, this method refuses without modifying or
    /// discarding any file.
    ///
    /// Must only be called on writable opens while `base` is pinned so its
    /// descriptor/key files cannot be reclaimed mid-migration.
    pub fn open_or_create(
        data_dir: &Path,
        base: &RelationalRowPageRootReader,
        work: Option<&CheckpointWorkContext>,
        leaf_fanout: usize,
        interior_fanout: usize,
    ) -> Result<Option<Self>, RelationalRowPagePublicationError> {
        if !Self::needs_migration(base.manifest()) {
            return Ok(None);
        }
        let leaf_fanout = if leaf_fanout == 0 {
            DEFAULT_ROW_PAGE_DIR_LEAF_FANOUT
        } else {
            leaf_fanout.max(2)
        };
        let interior_fanout = if interior_fanout == 0 {
            DEFAULT_ROW_PAGE_DIR_INTERIOR_FANOUT
        } else {
            interior_fanout.max(2)
        };
        let migrate_dir = data_dir.join(ROW_DIR_MIGRATE_DIR);
        let blocks_path = migrate_dir.join(BLOCKS_FILE_NAME);
        reclaim_interrupted_discard(data_dir, &migrate_dir)?;
        if !ensure_real_directory(&migrate_dir)? {
            let (state, blocks_file) = create_staging(
                data_dir,
                &migrate_dir,
                base.manifest(),
                leaf_fanout,
                interior_fanout,
            )?;
            return Ok(Some(Self {
                migrate_dir,
                state,
                blocks_file,
            }));
        }

        if !dir_has_only_owned_names(&migrate_dir)? {
            return Err(RelationalRowPagePublicationError::Admission(
                "row-dir migration directory contains unexpected entries; refusing to modify"
                    .to_string(),
            ));
        }
        let existing = load_state(&migrate_dir).ok_or_else(|| {
            RelationalRowPagePublicationError::Admission(
                "row-dir migration state missing or invalid; refusing to modify existing directory"
                    .to_string(),
            )
        })?;
        if existing.dir_generation == 0 || existing.dir_generation > base.manifest().generation {
            return Err(RelationalRowPagePublicationError::Admission(
                "row-dir migration state generation is out of range; refusing to modify"
                    .to_string(),
            ));
        }
        // Rebasing leaves unreachable blocks behind; bound them before the
        // next rebase adds more. No handle into the staging area is open yet.
        let existing = if existing.base_generation < base.manifest().generation {
            compact_if_wasteful(&migrate_dir, existing, work)?
        } else {
            existing
        };
        let mut blocks_file = open_and_verify_blocks_file(&blocks_path, &existing, true)?;
        let blocks_identity = existing.blocks_identity;
        let fanout_matches = existing.leaf_fanout as usize == leaf_fanout
            && existing.interior_fanout as usize == interior_fanout;
        let state = if fanout_matches
            && existing.base_generation == base.manifest().generation
            && existing.base_root_set_digest == base.manifest().root_set_digest
        {
            let mut resumed = existing;
            resumed.completed_tables.retain(|name, _| {
                base.manifest()
                    .tables
                    .binary_search_by(|t| t.table.as_str().cmp(name.as_str()))
                    .is_ok()
            });
            resumed
        } else if fanout_matches && existing.base_generation < base.manifest().generation {
            // `step` rebases it, where the work can be cancelled.
            existing
        } else {
            MigrateState::new(
                base.manifest(),
                leaf_fanout,
                interior_fanout,
                blocks_identity,
            )
        };

        blocks_file
            .set_len(state.dir_valid_bytes)
            .map_err(durability("truncate row-dir migration blocks tail"))?;
        blocks_file
            .seek(SeekFrom::Start(state.dir_valid_bytes))
            .map_err(durability("seek row-dir migration blocks file"))?;
        blocks_file
            .sync_all()
            .map_err(durability("sync row-dir migration blocks file"))?;
        save_state(&migrate_dir, &state)?;
        Ok(Some(Self {
            migrate_dir,
            state,
            blocks_file,
        }))
    }

    pub fn base_generation(&self) -> u64 {
        self.state.base_generation
    }

    pub fn dir_generation(&self) -> u64 {
        self.state.dir_generation
    }

    pub fn dir_valid_bytes(&self) -> u64 {
        self.state.dir_valid_bytes
    }

    pub fn is_ready(&self) -> bool {
        self.state.is_ready()
    }

    /// Moves this migrator to a newer legacy snapshot `new_base`, keeping
    /// every staged leaf whose pages did not change. Nothing changes on
    /// error, including cancellation.
    pub fn retarget(
        &mut self,
        new_base: &RelationalRowPageRootReader,
        work: Option<&CheckpointWorkContext>,
    ) -> Result<(), RelationalRowPagePublicationError> {
        if new_base.manifest().generation == self.state.base_generation
            && new_base.manifest().root_set_digest == self.state.base_root_set_digest
        {
            return Ok(());
        }
        let next = rebase_state(self.state.clone(), &mut self.blocks_file, new_base, work)?;
        self.blocks_file
            .sync_all()
            .map_err(durability("sync row-dir migration blocks file"))?;
        save_state(&self.migrate_dir, &next)?;
        self.state = next;
        Ok(())
    }

    /// Builds up to `max_leaves` leaf blocks (16 descriptors each by default),
    /// yielding early when `should_yield()` returns `true` after at least one
    /// unit of progress. Syncs `blocks.dir`
    /// and atomically updates `state.bin` once per step before returning.
    pub fn step(
        &mut self,
        base: &RelationalRowPageRootReader,
        max_leaves: usize,
        work: Option<&CheckpointWorkContext>,
        should_yield: &dyn Fn() -> bool,
    ) -> Result<RowPageDirMigrateStep, RelationalRowPagePublicationError> {
        if !Self::needs_migration(base.manifest()) {
            return Ok(RowPageDirMigrateStep::NotNeeded);
        }
        if base.manifest().generation < self.state.base_generation {
            return Err(RelationalRowPagePublicationError::Admission(format!(
                "row-dir migrator base generation {} is newer than reader generation {}",
                self.state.base_generation,
                base.manifest().generation
            )));
        }
        self.retarget(base, work)?;
        if self.state.is_ready() {
            return Ok(RowPageDirMigrateStep::Ready);
        }
        let max_leaves = max_leaves.max(1);
        let leaf_fanout = self.state.leaf_fanout as usize;
        let interior_fanout = self.state.interior_fanout as usize;
        let mut leaves_built = 0usize;
        let mut dirty = false;
        let mut yielded = false;

        while leaves_built < max_leaves {
            if let Some(work) = work {
                work.checkpoint().map_err(super::checkpoint::work_error)?;
            }
            // Yield only after some progress: the quantum can already be spent
            // on entry, and every later dispatch would then repeat that.
            if dirty && should_yield() {
                yielded = true;
                break;
            }
            let Some(table_name) = self.state.pending_tables.front().cloned() else {
                break;
            };
            let table_root = match base.table_root(&table_name) {
                Ok(root) => root,
                Err(RelationalRowPagePublicationError::MissingTable(_)) => {
                    self.state.pending_tables.pop_front();
                    self.state.next_descriptor_ordinal = 0;
                    self.state.in_progress_levels.clear();
                    dirty = true;
                    continue;
                }
                Err(error) => return Err(error),
            };
            if table_root.page_count == 0 {
                self.state.completed_tables.insert(table_name, None);
                self.state.pending_tables.pop_front();
                self.state.next_descriptor_ordinal = 0;
                self.state.in_progress_levels.clear();
                dirty = true;
                continue;
            }
            if self.state.next_descriptor_ordinal < table_root.page_count {
                let start = self.state.next_descriptor_ordinal;
                let end = start
                    .saturating_add(leaf_fanout as u64)
                    .min(table_root.page_count);
                let descriptors = base.read_descriptor_range(&table_name, start, end)?;
                let leaf_entries: Vec<_> = descriptors.iter().map(descriptor_to_leaf).collect();
                let (lo, hi, pages, rows) = leaf_bounds(&leaf_entries);
                let child = append_block(
                    &mut self.blocks_file,
                    self.state.dir_generation,
                    &mut self.state.dir_valid_bytes,
                    &RowPageDirBlock::Leaf(leaf_entries),
                )?;
                push_entry_to_levels(
                    &mut self.blocks_file,
                    self.state.dir_generation,
                    &mut self.state.dir_valid_bytes,
                    &mut self.state.in_progress_levels,
                    0,
                    RowPageDirInteriorEntry {
                        child,
                        subtree_page_count: pages,
                        subtree_row_count: rows,
                        first_lower_bound: lo,
                        last_upper_bound: hi,
                    },
                    interior_fanout,
                )?;
                self.state.next_descriptor_ordinal = end;
                leaves_built += 1;
                dirty = true;
            }
            if self.state.next_descriptor_ordinal >= table_root.page_count {
                let root = finalize_levels(
                    &mut self.blocks_file,
                    self.state.dir_generation,
                    &mut self.state.dir_valid_bytes,
                    &mut self.state.in_progress_levels,
                    self.state.interior_fanout,
                )?;
                self.state.completed_tables.insert(table_name, Some(root));
                self.state.pending_tables.pop_front();
                self.state.next_descriptor_ordinal = 0;
                dirty = true;
            }
        }

        if dirty {
            self.blocks_file
                .sync_all()
                .map_err(durability("sync row-dir migration blocks file"))?;
            save_state(&self.migrate_dir, &self.state)?;
        }
        if self.state.is_ready() {
            Ok(RowPageDirMigrateStep::Ready)
        } else if yielded {
            Ok(RowPageDirMigrateStep::Yield)
        } else {
            Ok(RowPageDirMigrateStep::Progress)
        }
    }

    /// Returns `true` without mutating disk when a completed staged migration
    /// matches `base` and is ready for atomic publication on the next checkpoint.
    pub fn is_ready_for_base(data_dir: &Path, base: &RelationalRowPageRootManifest) -> bool {
        if !Self::needs_migration(base) {
            return false;
        }
        let migrate_dir = data_dir.join(ROW_DIR_MIGRATE_DIR);
        if !matches!(ensure_real_directory(&migrate_dir), Ok(true)) {
            return false;
        }
        if !matches!(dir_has_only_owned_names(&migrate_dir), Ok(true)) {
            return false;
        }
        let Some(state) = load_state(&migrate_dir) else {
            return false;
        };
        if !state.is_ready()
            || state.base_generation != base.generation
            || state.base_root_set_digest != base.root_set_digest
        {
            return false;
        }
        if open_and_verify_blocks_file(&migrate_dir.join(BLOCKS_FILE_NAME), &state, false).is_err()
        {
            return false;
        }
        base.tables
            .iter()
            .all(|table| state.completed_tables.contains_key(&table.table))
    }

    /// Loads a completed staged migration matching `base` and atomically
    /// installs `relational-row-dir-{dir_generation}.blocks.hawdb` so the
    /// caller can publish `SKRPGM06` without rebuilding any directory block.
    /// Leaves `.row-dir-migrate/` intact until the manifest commit succeeds.
    pub fn stage_ready_for_publish(
        data_dir: &Path,
        base: &RelationalRowPageRootManifest,
    ) -> Result<Option<PrebuiltChunkedBase>, RelationalRowPagePublicationError> {
        if !Self::needs_migration(base) {
            return Ok(None);
        }
        let migrate_dir = data_dir.join(ROW_DIR_MIGRATE_DIR);
        if !ensure_real_directory(&migrate_dir)? {
            return Ok(None);
        }
        if !dir_has_only_owned_names(&migrate_dir)? {
            return Ok(None);
        }
        let Some(state) = load_state(&migrate_dir) else {
            return Ok(None);
        };
        if !state.is_ready()
            || state.base_generation != base.generation
            || state.base_root_set_digest != base.root_set_digest
        {
            return Ok(None);
        }
        let blocks_path = migrate_dir.join(BLOCKS_FILE_NAME);
        let mut blocks_file = match open_and_verify_blocks_file(&blocks_path, &state, false) {
            Ok(file) => file,
            Err(_) => return Ok(None),
        };
        // Verify every table in `base` has a staged entry.
        for table in &base.tables {
            if !state.completed_tables.contains_key(&table.table) {
                return Ok(None);
            }
        }
        if state.dir_valid_bytes > 0 {
            let dest_name = relational_row_page_dir_blocks_file(state.dir_generation);
            let destination = data_dir.join(&dest_name);
            let tmp_path = data_dir.join(format!("{dest_name}.tmp"));
            copy_exact_durably(
                &mut blocks_file,
                state.dir_valid_bytes,
                &tmp_path,
                &destination,
            )?;
        }
        Ok(Some(state.to_prebuilt()))
    }
}

/// Creates a new scratch entry directly under `data_dir`. Leftovers from an
/// interrupted process are never adopted, truncated, or removed; the next
/// unused name is taken instead.
fn create_scratch<T>(
    data_dir: &Path,
    kind: &str,
    create: impl Fn(&Path) -> std::io::Result<T>,
) -> std::io::Result<(PathBuf, T)> {
    let mut attempts = 0;
    loop {
        let sequence = SCRATCH_SEQUENCE.fetch_add(1, Ordering::Relaxed);
        let path = data_dir.join(format!(
            "{ROW_DIR_MIGRATE_DIR}-{kind}-{}-{sequence}.tmp",
            std::process::id()
        ));
        attempts += 1;
        match create(&path) {
            Ok(value) => return Ok((path, value)),
            Err(error)
                if error.kind() == std::io::ErrorKind::AlreadyExists
                    && attempts < MAX_SCRATCH_NAME_ATTEMPTS => {}
            Err(error) => return Err(error),
        }
    }
}

/// Builds the staging directory under a scratch name and renames it into place,
/// so an interrupted creation never leaves a partial `.row-dir-migrate/`.
fn create_staging(
    data_dir: &Path,
    migrate_dir: &Path,
    base: &RelationalRowPageRootManifest,
    leaf_fanout: usize,
    interior_fanout: usize,
) -> Result<(MigrateState, File), RelationalRowPagePublicationError> {
    let (init_dir, ()) = create_scratch(data_dir, "init", |path| fs::create_dir(path))
        .map_err(durability("create row-dir migration directory"))?;
    let blocks_file = create_new_regular_nofollow(&init_dir.join(BLOCKS_FILE_NAME))
        .map_err(durability("create row-dir migration blocks file"))?;
    let blocks_meta = blocks_file
        .metadata()
        .map_err(durability("inspect row-dir migration blocks file"))?;
    if !is_unaliased_regular_file(&blocks_meta) {
        return Err(RelationalRowPagePublicationError::Admission(
            "newly created row-dir migration blocks file is invalid".to_string(),
        ));
    }
    let blocks_identity = blocks_file
        .with_native(native_file_identity::of_file)
        .map_err(durability("read row-dir migration blocks identity"))?
        .to_bytes();
    let state = MigrateState::new(base, leaf_fanout, interior_fanout, blocks_identity);
    blocks_file
        .sync_all()
        .map_err(durability("sync row-dir migration blocks file"))?;
    // Windows cannot rename a directory while a file inside it is open.
    drop(blocks_file);
    save_state(&init_dir, &state)?;
    sync_directory(&init_dir).map_err(durability("sync row-dir migration directory"))?;
    fs::rename(&init_dir, migrate_dir)
        .map_err(durability("install row-dir migration directory"))?;
    sync_directory(data_dir).map_err(durability("sync data dir after migrate create"))?;
    let blocks_file =
        open_and_verify_blocks_file(&migrate_dir.join(BLOCKS_FILE_NAME), &state, true)?;
    Ok((state, blocks_file))
}

/// Removes an empty staging directory. Nothing can be lost by doing so.
fn remove_if_empty(data_dir: &Path, dir: &Path) -> Result<bool, RelationalRowPagePublicationError> {
    let mut entries = fs::read_dir(dir).map_err(durability("read row-dir migration directory"))?;
    if entries.next().is_some() {
        return Ok(false);
    }
    fs::remove_dir(dir).map_err(durability("remove row-dir migration directory"))?;
    sync_directory(data_dir).map_err(durability("sync data dir after migrate cleanup"))?;
    Ok(true)
}

/// Finishes a discard that stopped part-way, leaving either an empty directory
/// or a valid owned state with its blocks file already removed.
fn reclaim_interrupted_discard(
    data_dir: &Path,
    dir: &Path,
) -> Result<(), RelationalRowPagePublicationError> {
    if !ensure_real_directory(dir)? || remove_if_empty(data_dir, dir)? {
        return Ok(());
    }
    // First, or a compaction stopped before its rename reads as a discard.
    recover_compaction(data_dir, dir)?;
    let blocks_missing = matches!(
        fs::symlink_metadata(dir.join(BLOCKS_FILE_NAME)),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound
    );
    if blocks_missing && dir_has_only_owned_names(dir)? && load_state(dir).is_some() {
        RowPageDirMigrator::discard(data_dir)?;
    }
    Ok(())
}

struct MigrateTempFile(Option<PathBuf>);

impl Drop for MigrateTempFile {
    fn drop(&mut self) {
        if let Some(path) = self.0.take() {
            let _ = fs::remove_file(path);
        }
    }
}

fn copy_exact_durably(
    source: &mut File,
    expected_len: u64,
    tmp_path: &Path,
    destination: &Path,
) -> Result<(), RelationalRowPagePublicationError> {
    source
        .seek(SeekFrom::Start(0))
        .map_err(durability("seek staged row-dir blocks file"))?;
    let mut cleanup = MigrateTempFile(None);
    let mut dest = create_new_regular_nofollow(tmp_path)
        .map_err(durability("create row-dir blocks publish temporary"))?;
    cleanup.0 = Some(tmp_path.to_path_buf());
    let mut remaining = expected_len;
    let mut buf = vec![0_u8; COPY_BUF_BYTES];
    while remaining > 0 {
        let to_read = remaining.min(buf.len() as u64) as usize;
        let read = source
            .read(&mut buf[..to_read])
            .map_err(durability("read staged row-dir blocks file"))?;
        if read == 0 {
            return Err(RelationalRowPagePublicationError::Corrupt(
                "staged row-dir blocks file truncated unexpectedly".to_string(),
            ));
        }
        dest.write_all(&buf[..read])
            .map_err(durability("write row-dir blocks publish temporary"))?;
        remaining -= read as u64;
    }
    dest.sync_all()
        .map_err(durability("sync row-dir blocks publish temporary"))?;
    drop(dest);
    durable_replace_file(tmp_path, destination)
        .map_err(durability("publish migrated row-dir blocks file"))?;
    cleanup.0 = None;
    Ok(())
}

/// Moves staged work onto `new_base`, a newer published generation, without
/// reading the old one: every staged leaf block carries its full descriptors,
/// so it is reused when `new_base` still holds exactly that run of pages and
/// rewritten otherwise. The table in progress keeps its place by key, so
/// checkpoints cannot send it back to the start. A table whose staged blocks
/// fail verification is staged again; the others are unaffected.
///
/// Reuse is decided on every descriptor field, including the page's SHA-256
/// and its physical generation and offset. A page encodes its schema digest, so
/// a table dropped and created again cannot match, while a schema change that
/// leaves pages alone leaves the directory, which holds no schema, correct.
///
/// Memory is bounded by the tree height and fanouts, and cancellation is
/// observed at every block. The caller adopts the result only on success.
fn rebase_state(
    mut state: MigrateState,
    blocks_file: &mut File,
    new_base: &RelationalRowPageRootReader,
    work: Option<&CheckpointWorkContext>,
) -> Result<MigrateState, RelationalRowPagePublicationError> {
    let in_progress = (!state.in_progress_levels.is_empty())
        .then(|| state.pending_tables.front().cloned())
        .flatten();
    let mut levels = std::mem::take(&mut state.in_progress_levels);
    let mut ordinal = 0;
    let mut completed = BTreeMap::new();
    let mut pending = VecDeque::new();
    for table in &new_base.manifest().tables {
        let name = table.table.clone();
        let resume = in_progress.as_deref() == Some(name.as_str());
        let mut unchanged_root = None;
        let (staged, end) = if resume {
            // Higher levels cover earlier keys than lower ones.
            let staged: Vec<_> = levels.iter().rev().flatten().cloned().collect();
            let end = staged.last().map(|entry| entry.last_upper_bound.clone());
            (Ok(staged), end)
        } else {
            match state.completed_tables.remove(&name) {
                Some(Some(root)) if table.page_count > 0 => {
                    unchanged_root = Some(root);
                    (root_entry(blocks_file, root).map(|entry| vec![entry]), None)
                }
                Some(None) if table.page_count == 0 => {
                    completed.insert(name, None);
                    continue;
                }
                _ => {
                    pending.push_back(name);
                    continue;
                }
            }
        };
        let start_bytes = state.dir_valid_bytes;
        let aligned = staged.and_then(|staged| {
            align_leaves(&mut state, blocks_file, new_base, table, staged, end, work)
        });
        let mut aligned = match aligned {
            Ok(aligned) => aligned,
            Err(RelationalRowPagePublicationError::Corrupt(_)) => {
                state.dir_valid_bytes = start_bytes;
                if resume {
                    levels.clear();
                    pending.push_front(name);
                } else {
                    pending.push_back(name);
                }
                continue;
            }
            Err(error) => return Err(error),
        };
        if !aligned.changed {
            // Nothing refers to the interiors rebuilt while comparing.
            state.dir_valid_bytes = start_bytes;
        }
        if resume {
            if aligned.changed {
                levels = std::mem::take(&mut aligned.levels);
            }
            ordinal = aligned.next_ordinal;
            pending.push_front(name);
        } else if aligned.changed {
            let root = finalize_levels(
                blocks_file,
                state.dir_generation,
                &mut state.dir_valid_bytes,
                &mut aligned.levels,
                state.interior_fanout,
            )?;
            completed.insert(name, Some(root));
        } else {
            completed.insert(name, unchanged_root);
        }
    }
    // The table in progress may have been dropped.
    let keeps_place = in_progress.is_some() && pending.front() == in_progress.as_ref();
    state.in_progress_levels = if keeps_place { levels } else { Vec::new() };
    state.next_descriptor_ordinal = if keeps_place { ordinal } else { 0 };
    state.base_generation = new_base.manifest().generation;
    state.base_root_set_digest = new_base.manifest().root_set_digest;
    state.completed_tables = completed;
    state.pending_tables = pending;
    Ok(state)
}

fn root_entry(
    blocks_file: &File,
    root: RowPageDirTableRoot,
) -> Result<RowPageDirInteriorEntry, RelationalRowPagePublicationError> {
    let (lower, upper, pages, rows) = match read_block_from_file(blocks_file, root.root)? {
        RowPageDirBlock::Leaf(entries) => leaf_bounds(&entries),
        RowPageDirBlock::Interior(entries) => interior_bounds(&entries),
    };
    Ok(RowPageDirInteriorEntry {
        child: root.root,
        subtree_page_count: pages,
        subtree_row_count: rows,
        first_lower_bound: lower,
        last_upper_bound: upper,
    })
}

struct AlignedLeaves {
    /// Interior levels over the leaves covering the first `next_ordinal`
    /// descriptors of the new base.
    levels: Vec<Vec<RowPageDirInteriorEntry>>,
    next_ordinal: u64,
    changed: bool,
}

impl AlignedLeaves {
    fn push(
        &mut self,
        state: &mut MigrateState,
        blocks_file: &mut File,
        leaf: RowPageDirInteriorEntry,
    ) -> Result<(), RelationalRowPagePublicationError> {
        self.next_ordinal += leaf.subtree_page_count;
        push_entry_to_levels(
            blocks_file,
            state.dir_generation,
            &mut state.dir_valid_bytes,
            &mut self.levels,
            0,
            leaf,
            state.interior_fanout as usize,
        )
    }

    fn write_gap(
        &mut self,
        state: &mut MigrateState,
        blocks_file: &mut File,
        gap: &mut Vec<RowPageDirLeafEntry>,
    ) -> Result<(), RelationalRowPagePublicationError> {
        if gap.is_empty() {
            return Ok(());
        }
        let entries = std::mem::take(gap);
        let (lower, upper, pages, rows) = leaf_bounds(&entries);
        let child = append_block(
            blocks_file,
            state.dir_generation,
            &mut state.dir_valid_bytes,
            &RowPageDirBlock::Leaf(entries),
        )?;
        self.changed = true;
        self.push(
            state,
            blocks_file,
            RowPageDirInteriorEntry {
                child,
                subtree_page_count: pages,
                subtree_row_count: rows,
                first_lower_bound: lower,
                last_upper_bound: upper,
            },
        )
    }
}

fn check_cancelled(
    work: Option<&CheckpointWorkContext>,
) -> Result<(), RelationalRowPagePublicationError> {
    if let Some(work) = work {
        work.checkpoint().map_err(super::checkpoint::work_error)?;
    }
    Ok(())
}

/// Streaming merge of the staged subtrees `staged`, in key order, against
/// the descriptors of `table` in `new_base` up to the key `end` (all of them
/// when `None`). Every such descriptor ends up under the returned levels.
fn align_leaves(
    state: &mut MigrateState,
    blocks_file: &mut File,
    new_base: &RelationalRowPageRootReader,
    table: &RelationalRowPageTableRoot,
    staged: Vec<RowPageDirInteriorEntry>,
    end: Option<Vec<u8>>,
    work: Option<&CheckpointWorkContext>,
) -> Result<AlignedLeaves, RelationalRowPagePublicationError> {
    let fanout = state.leaf_fanout as usize;
    let mut descriptors = DescriptorCursor {
        base: new_base,
        table,
        next: 0,
        buffered: VecDeque::new(),
        end,
    };
    let mut aligned = AlignedLeaves {
        levels: Vec::new(),
        next_ordinal: 0,
        changed: false,
    };
    let mut gap = Vec::new();
    // Depth-first over the staged tree, earliest keys on top.
    let mut stack: Vec<_> = staged.into_iter().rev().collect();
    while let Some(node) = stack.pop() {
        check_cancelled(work)?;
        let entries = match read_block_from_file(blocks_file, node.child)? {
            RowPageDirBlock::Interior(children) => {
                stack.extend(children.into_iter().rev());
                continue;
            }
            RowPageDirBlock::Leaf(entries) => entries,
        };
        while descriptors
            .peek(fanout)?
            .is_some_and(|new| new.lower_bound < node.first_lower_bound)
        {
            gap.extend(descriptors.buffered.pop_front());
            if gap.len() == fanout {
                check_cancelled(work)?;
                aligned.write_gap(state, blocks_file, &mut gap)?;
            }
        }
        if descriptors.starts_with(&entries)? {
            aligned.write_gap(state, blocks_file, &mut gap)?;
            descriptors.buffered.drain(..entries.len());
            aligned.push(state, blocks_file, node)?;
        } else {
            aligned.changed = true;
        }
    }
    while descriptors.peek(fanout)?.is_some() {
        gap.extend(descriptors.buffered.pop_front());
        if gap.len() == fanout {
            check_cancelled(work)?;
            aligned.write_gap(state, blocks_file, &mut gap)?;
        }
    }
    aligned.write_gap(state, blocks_file, &mut gap)?;
    Ok(aligned)
}

/// Rewrites a blocks file that is mostly unreachable blocks. The new file is
/// built beside the old one and `state.bin` is the only commit point: before it
/// names the new file the old area is intact, and afterwards `recover_compaction`
/// finishes the rename. A block that fails verification leaves the area as it
/// is; rebasing stages that table again.
fn compact_if_wasteful(
    migrate_dir: &Path,
    state: MigrateState,
    work: Option<&CheckpointWorkContext>,
) -> Result<MigrateState, RelationalRowPagePublicationError> {
    let blocks_path = migrate_dir.join(BLOCKS_FILE_NAME);
    let source = open_and_verify_blocks_file(&blocks_path, &state, false)?;
    let live = match live_bytes(&source, &state, work) {
        Ok(live) => live,
        Err(RelationalRowPagePublicationError::Corrupt(_)) => return Ok(state),
        Err(error) => return Err(error),
    };
    if state.dir_valid_bytes <= live.saturating_mul(2) + DEAD_BLOCK_SLACK_BYTES {
        return Ok(state);
    }
    let next_path = migrate_dir.join(NEXT_BLOCKS_FILE_NAME);
    let mut target = create_new_regular_nofollow(&next_path)
        .map_err(durability("create compacted row-dir migration blocks file"))?;
    // Removes the file on every early return: only this call has written it.
    let mut cleanup = MigrateTempFile(Some(next_path.clone()));
    let mut next = state.clone();
    next.blocks_identity = target
        .with_native(native_file_identity::of_file)
        .map_err(durability("read row-dir migration blocks identity"))?
        .to_bytes();
    next.dir_valid_bytes = 0;
    let generation = next.dir_generation;
    let roots = next.completed_tables.values_mut().flatten();
    let frontier = next.in_progress_levels.iter_mut().flatten();
    for block in roots
        .map(|root| &mut root.root)
        .chain(frontier.map(|entry| &mut entry.child))
    {
        *block = match copy_subtree(
            &source,
            &mut target,
            generation,
            &mut next.dir_valid_bytes,
            *block,
            work,
        ) {
            Ok(copied) => copied,
            Err(RelationalRowPagePublicationError::Corrupt(_)) => return Ok(state),
            Err(error) => return Err(error),
        };
    }
    target
        .sync_all()
        .map_err(durability("sync compacted row-dir migration blocks file"))?;
    drop(source);
    drop(target);
    sync_directory_now(migrate_dir).map_err(durability("sync row-dir migration directory"))?;
    // From here the file belongs to the state, even if saving it fails midway.
    cleanup.0 = None;
    save_state(migrate_dir, &next)?;
    durable_replace_file(&next_path, &blocks_path).map_err(durability(
        "install compacted row-dir migration blocks file",
    ))?;
    Ok(next)
}

/// Settles a compaction that stopped before its rename. If `state.bin` already
/// names the new file it takes the old name, and whatever holds that name is
/// first moved beside the staging area: the state no longer says whether it is
/// ours. Otherwise the new file was never committed and is the one moved.
fn recover_compaction(
    data_dir: &Path,
    migrate_dir: &Path,
) -> Result<(), RelationalRowPagePublicationError> {
    let next_path = migrate_dir.join(NEXT_BLOCKS_FILE_NAME);
    if !path_exists(&next_path)? || !dir_has_only_owned_names(migrate_dir)? {
        return Ok(());
    }
    let Some(state) = load_state(migrate_dir) else {
        return Ok(());
    };
    match open_and_verify_blocks_file(&next_path, &state, false) {
        Ok(file) => drop(file),
        Err(RelationalRowPagePublicationError::Admission(_)) => {
            return set_aside(data_dir, &next_path);
        }
        // Not knowing whether it is committed, leave it for the next open.
        Err(error) => return Err(error),
    }
    let blocks_path = migrate_dir.join(BLOCKS_FILE_NAME);
    if path_exists(&blocks_path)? {
        set_aside(data_dir, &blocks_path)?;
    }
    durable_replace_file(&next_path, &blocks_path).map_err(durability(
        "install compacted row-dir migration blocks file",
    ))
}

fn path_exists(path: &Path) -> Result<bool, RelationalRowPagePublicationError> {
    match fs::symlink_metadata(path) {
        Ok(_) => Ok(true),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(false),
        Err(error) => Err(durability("inspect row-dir migration file")(error)),
    }
}

/// Moves `path`, unread and unchanged, to a new name beside the staging area.
fn set_aside(data_dir: &Path, path: &Path) -> Result<(), RelationalRowPagePublicationError> {
    let (aside, placeholder) = create_scratch(data_dir, "orphan", create_new_regular_nofollow)
        .map_err(durability("reserve row-dir migration orphan name"))?;
    drop(placeholder);
    durable_replace_file(path, &aside).map_err(durability("set aside row-dir migration file"))
}

/// Bytes of the blocks reachable from the staged roots and levels. Only
/// interior blocks are read: a reference records its child's length.
fn live_bytes(
    blocks_file: &File,
    state: &MigrateState,
    work: Option<&CheckpointWorkContext>,
) -> Result<u64, RelationalRowPagePublicationError> {
    let roots = state
        .completed_tables
        .values()
        .flatten()
        .map(|root| (root.root, root.height as usize));
    let frontier = state
        .in_progress_levels
        .iter()
        .enumerate()
        .flat_map(|(level, entries)| entries.iter().map(move |entry| (entry.child, level + 1)));
    let mut stack: Vec<_> = roots.chain(frontier).collect();
    let mut total = 0_u64;
    while let Some((block, height)) = stack.pop() {
        check_cancelled(work)?;
        total += u64::from(block.len);
        if height > 1
            && let RowPageDirBlock::Interior(children) = read_block_from_file(blocks_file, block)?
        {
            stack.extend(children.iter().map(|entry| (entry.child, height - 1)));
        }
    }
    Ok(total)
}

/// Copies the subtree under `block` to the end of `target`, children first.
fn copy_subtree(
    source: &File,
    target: &mut File,
    generation: u64,
    cursor: &mut u64,
    block: RowPageDirBlockRef,
    work: Option<&CheckpointWorkContext>,
) -> Result<RowPageDirBlockRef, RelationalRowPagePublicationError> {
    check_cancelled(work)?;
    let mut content = read_block_from_file(source, block)?;
    if let RowPageDirBlock::Interior(children) = &mut content {
        for entry in children {
            entry.child = copy_subtree(source, target, generation, cursor, entry.child, work)?;
        }
    }
    append_block(target, generation, cursor, &content)
}

/// Reads a table's descriptors once, in key order, a few leaves ahead.
struct DescriptorCursor<'a> {
    base: &'a RelationalRowPageRootReader,
    table: &'a RelationalRowPageTableRoot,
    next: u64,
    buffered: VecDeque<RowPageDirLeafEntry>,
    end: Option<Vec<u8>>,
}

impl DescriptorCursor<'_> {
    fn fill(&mut self, wanted: usize) -> Result<(), RelationalRowPagePublicationError> {
        while self.buffered.len() < wanted && self.next < self.table.page_count {
            let stop = self
                .next
                .saturating_add(wanted as u64)
                .min(self.table.page_count);
            let read = self
                .base
                .read_descriptor_range(&self.table.table, self.next, stop)?;
            self.next = stop;
            for entry in read.iter().map(descriptor_to_leaf) {
                if self
                    .end
                    .as_ref()
                    .is_some_and(|end| entry.lower_bound > *end)
                {
                    self.next = self.table.page_count;
                    break;
                }
                self.buffered.push_back(entry);
            }
        }
        Ok(())
    }

    fn peek(
        &mut self,
        read_ahead: usize,
    ) -> Result<Option<&RowPageDirLeafEntry>, RelationalRowPagePublicationError> {
        self.fill(read_ahead)?;
        Ok(self.buffered.front())
    }

    fn starts_with(
        &mut self,
        entries: &[RowPageDirLeafEntry],
    ) -> Result<bool, RelationalRowPagePublicationError> {
        self.fill(entries.len())?;
        Ok(self.buffered.len() >= entries.len()
            && self
                .buffered
                .iter()
                .zip(entries)
                .all(|(new, old)| new == old))
    }
}

fn append_block(
    file: &mut File,
    generation: u64,
    offset_cursor: &mut u64,
    block: &RowPageDirBlock,
) -> Result<RowPageDirBlockRef, RelationalRowPagePublicationError> {
    let (encoded, crc32c, sha256) = encode_block(block)
        .map_err(|error| RelationalRowPagePublicationError::Admission(error.to_string()))?;
    let offset = *offset_cursor;
    // Positional reads move the cursor on Windows.
    file.seek(SeekFrom::Start(offset))
        .map_err(durability("seek row-dir migration blocks file"))?;
    let len = u32::try_from(encoded.len()).map_err(|_| {
        RelationalRowPagePublicationError::Admission(
            "row-page directory block exceeds u32".to_string(),
        )
    })?;
    file.write_all(&encoded)
        .map_err(durability("append row-dir migration block"))?;
    *offset_cursor = offset_cursor
        .checked_add(encoded.len() as u64)
        .ok_or_else(|| {
            RelationalRowPagePublicationError::Admission(
                "row-dir migration file length overflow".to_string(),
            )
        })?;
    Ok(RowPageDirBlockRef {
        generation,
        offset,
        len,
        crc32c,
        sha256,
    })
}

fn push_entry_to_levels(
    file: &mut File,
    generation: u64,
    offset_cursor: &mut u64,
    levels: &mut Vec<Vec<RowPageDirInteriorEntry>>,
    level_idx: usize,
    entry: RowPageDirInteriorEntry,
    interior_fanout: usize,
) -> Result<(), RelationalRowPagePublicationError> {
    if level_idx >= MAX_ROW_PAGE_DIR_TREE_HEIGHT as usize {
        return Err(RelationalRowPagePublicationError::Admission(
            "row-page directory tree exceeds maximum height".to_string(),
        ));
    }
    while levels.len() <= level_idx {
        levels.push(Vec::new());
    }
    levels[level_idx].push(entry);
    if levels[level_idx].len() >= interior_fanout {
        let children = std::mem::take(&mut levels[level_idx]);
        let (lo, hi, pages, rows) = interior_bounds(&children);
        let child = append_block(
            file,
            generation,
            offset_cursor,
            &RowPageDirBlock::Interior(children),
        )?;
        push_entry_to_levels(
            file,
            generation,
            offset_cursor,
            levels,
            level_idx + 1,
            RowPageDirInteriorEntry {
                child,
                subtree_page_count: pages,
                subtree_row_count: rows,
                first_lower_bound: lo,
                last_upper_bound: hi,
            },
            interior_fanout,
        )?;
    }
    Ok(())
}

fn finalize_levels(
    file: &mut File,
    generation: u64,
    offset_cursor: &mut u64,
    levels: &mut Vec<Vec<RowPageDirInteriorEntry>>,
    interior_fanout: u16,
) -> Result<RowPageDirTableRoot, RelationalRowPagePublicationError> {
    let mut level_idx = 0usize;
    loop {
        if level_idx >= MAX_ROW_PAGE_DIR_TREE_HEIGHT as usize {
            return Err(RelationalRowPagePublicationError::Admission(
                "row-page directory tree exceeds maximum height".to_string(),
            ));
        }
        let is_top = level_idx + 1 >= levels.len();
        if is_top && levels[level_idx].len() == 1 {
            let root = levels[level_idx].pop().expect("single root entry");
            levels.clear();
            return Ok(RowPageDirTableRoot {
                root: root.child,
                height: (level_idx + 1) as u8,
            });
        }
        let children = std::mem::take(&mut levels[level_idx]);
        if children.is_empty() {
            level_idx += 1;
            continue;
        }
        let (lo, hi, pages, rows) = interior_bounds(&children);
        let child = append_block(
            file,
            generation,
            offset_cursor,
            &RowPageDirBlock::Interior(children),
        )?;
        if is_top {
            levels.clear();
            return Ok(RowPageDirTableRoot {
                root: child,
                height: (level_idx + 2) as u8,
            });
        }
        let next = level_idx + 1;
        levels[next].push(RowPageDirInteriorEntry {
            child,
            subtree_page_count: pages,
            subtree_row_count: rows,
            first_lower_bound: lo,
            last_upper_bound: hi,
        });
        if levels[next].len() >= interior_fanout as usize {
            let next_children = std::mem::take(&mut levels[next]);
            let (nlo, nhi, npages, nrows) = interior_bounds(&next_children);
            let nchild = append_block(
                file,
                generation,
                offset_cursor,
                &RowPageDirBlock::Interior(next_children),
            )?;
            push_entry_to_levels(
                file,
                generation,
                offset_cursor,
                levels,
                next + 1,
                RowPageDirInteriorEntry {
                    child: nchild,
                    subtree_page_count: npages,
                    subtree_row_count: nrows,
                    first_lower_bound: nlo,
                    last_upper_bound: nhi,
                },
                interior_fanout as usize,
            )?;
        }
        level_idx = next;
    }
}

fn apply_nofollow(options: &mut OpenOptions) {
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.custom_flags(libc::O_NOFOLLOW);
    }
    #[cfg(windows)]
    {
        use std::os::windows::fs::OpenOptionsExt;
        const FILE_FLAG_OPEN_REPARSE_POINT: u32 = 0x0020_0000;
        options.custom_flags(FILE_FLAG_OPEN_REPARSE_POINT);
    }
    #[cfg(not(any(unix, windows)))]
    let _ = options;
}

fn is_unaliased_regular_file(meta: &std::fs::Metadata) -> bool {
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        meta.file_type().is_file() && meta.nlink() == 1
    }
    #[cfg(not(unix))]
    {
        meta.file_type().is_file()
    }
}

fn create_new_regular_nofollow(path: &Path) -> std::io::Result<File> {
    let mut options = OpenOptions::new();
    options.read(true).write(true).create_new(true);
    apply_nofollow(&mut options);
    options.open(path)
}

fn open_regular_nofollow(path: &Path, writable: bool) -> std::io::Result<File> {
    let mut options = OpenOptions::new();
    options.read(true).write(writable);
    apply_nofollow(&mut options);
    options.open(path)
}

fn ensure_real_directory(dir: &Path) -> Result<bool, RelationalRowPagePublicationError> {
    match fs::symlink_metadata(dir) {
        Ok(meta) => {
            if !meta.file_type().is_dir() {
                return Err(RelationalRowPagePublicationError::Admission(
                    "row-dir migration path is not a regular directory; refusing".to_string(),
                ));
            }
            Ok(true)
        }
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(false),
        Err(error) => Err(durability("inspect row-dir migration directory")(error)),
    }
}

fn dir_has_only_owned_names(dir: &Path) -> Result<bool, RelationalRowPagePublicationError> {
    let entries = fs::read_dir(dir).map_err(durability("read row-dir migration directory"))?;
    for entry in entries {
        let entry = entry.map_err(durability("read row-dir migration directory entry"))?;
        let name = entry.file_name();
        let owned = name
            .to_str()
            .is_some_and(|s| OWNED_STAGING_NAMES.contains(&s));
        if !owned {
            return Ok(false);
        }
    }
    Ok(true)
}

fn verify_blocks_path_identity(
    path: &Path,
    state: &MigrateState,
) -> Result<bool, RelationalRowPagePublicationError> {
    let file = match open_regular_nofollow(path, false) {
        Ok(file) => file,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(false),
        Err(error) => return Err(durability("open row-dir migration blocks file")(error)),
    };
    let meta = file
        .metadata()
        .map_err(durability("inspect row-dir migration blocks file"))?;
    if !is_unaliased_regular_file(&meta) {
        return Err(RelationalRowPagePublicationError::Admission(
            "row-dir migration blocks file is not an owned regular file; preserving".to_string(),
        ));
    }
    let observed = file
        .with_native(native_file_identity::of_file)
        .map_err(durability("read row-dir migration blocks identity"))?;
    if observed != NativeIdentity::from_bytes(state.blocks_identity) {
        return Err(RelationalRowPagePublicationError::Admission(
            "row-dir migration blocks file identity mismatch; preserving".to_string(),
        ));
    }
    drop(file);
    Ok(true)
}

fn open_and_verify_blocks_file(
    path: &Path,
    state: &MigrateState,
    writable: bool,
) -> Result<File, RelationalRowPagePublicationError> {
    let file = open_regular_nofollow(path, writable)
        .map_err(durability("open row-dir migration blocks file"))?;
    let meta = file
        .metadata()
        .map_err(durability("inspect row-dir migration blocks file"))?;
    if !is_unaliased_regular_file(&meta) {
        return Err(RelationalRowPagePublicationError::Admission(
            "row-dir migration blocks file is not an owned regular file; refusing".to_string(),
        ));
    }
    let observed = file
        .with_native(native_file_identity::of_file)
        .map_err(durability("read row-dir migration blocks identity"))?;
    if observed != NativeIdentity::from_bytes(state.blocks_identity) {
        return Err(RelationalRowPagePublicationError::Admission(
            "row-dir migration blocks file identity mismatch; refusing".to_string(),
        ));
    }
    if meta.len() < state.dir_valid_bytes {
        return Err(RelationalRowPagePublicationError::Admission(
            "row-dir migration blocks file is shorter than valid state; refusing".to_string(),
        ));
    }
    Ok(file)
}

fn save_state(
    migrate_dir: &Path,
    state: &MigrateState,
) -> Result<(), RelationalRowPagePublicationError> {
    let encoded = encode_state(state)?;
    let final_path = migrate_dir.join(STATE_FILE_NAME);
    // The temporary lives beside the staging directory, on the same filesystem,
    // so a crash before the rename cannot add an unowned entry to it.
    let data_dir = migrate_dir.parent().ok_or_else(|| {
        RelationalRowPagePublicationError::Admission(
            "row-dir migration directory has no parent".to_string(),
        )
    })?;
    let (tmp_path, mut file) = create_scratch(data_dir, "state", create_new_regular_nofollow)
        .map_err(durability("create row-dir migration state temp"))?;
    let mut cleanup = MigrateTempFile(Some(tmp_path.clone()));
    file.write_all(&encoded)
        .map_err(durability("write row-dir migration state temp"))?;
    file.sync_all()
        .map_err(durability("sync row-dir migration state temp"))?;
    drop(file);
    match fs::symlink_metadata(&final_path) {
        Ok(meta) if !is_unaliased_regular_file(&meta) => {
            return Err(RelationalRowPagePublicationError::Admission(
                "row-dir migration state target is not an owned regular file; refusing".to_string(),
            ));
        }
        Ok(_) => {}
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
        Err(error) => return Err(durability("inspect row-dir migration state target")(error)),
    }
    durable_replace_file(&tmp_path, &final_path)
        .map_err(durability("replace row-dir migration state"))?;
    cleanup.0 = None;
    // The replace only syncs the destination directory; also persist the
    // removal from the source directory.
    sync_directory(data_dir).map_err(durability("sync data dir after migrate state"))
}

fn load_state(migrate_dir: &Path) -> Option<MigrateState> {
    let path = migrate_dir.join(STATE_FILE_NAME);
    let mut file = open_regular_nofollow(&path, false).ok()?;
    let meta = file.metadata().ok()?;
    if !is_unaliased_regular_file(&meta) || meta.len() > MAX_STATE_BYTES {
        return None;
    }
    let mut bytes = Vec::with_capacity(meta.len() as usize);
    file.read_to_end(&mut bytes).ok()?;
    decode_state(&bytes)
}

fn push_u32_bytes(
    out: &mut Vec<u8>,
    bytes: &[u8],
) -> Result<(), RelationalRowPagePublicationError> {
    let len = u32::try_from(bytes.len()).map_err(|_| {
        RelationalRowPagePublicationError::Admission("migration state field exceeds u32".into())
    })?;
    out.extend_from_slice(&len.to_le_bytes());
    out.extend_from_slice(bytes);
    Ok(())
}

fn push_block_ref(out: &mut Vec<u8>, r: RowPageDirBlockRef) {
    out.extend_from_slice(&r.generation.to_le_bytes());
    out.extend_from_slice(&r.offset.to_le_bytes());
    out.extend_from_slice(&r.len.to_le_bytes());
    out.extend_from_slice(&r.crc32c.to_le_bytes());
    out.extend_from_slice(r.sha256.as_bytes());
}

fn encode_state(state: &MigrateState) -> Result<Vec<u8>, RelationalRowPagePublicationError> {
    let mut out = Vec::with_capacity(256);
    out.extend_from_slice(STATE_HEADER_PREFIX);
    out.extend_from_slice(&STATE_SCHEMA_REV.to_le_bytes());
    out.extend_from_slice(&state.base_generation.to_le_bytes());
    out.extend_from_slice(state.base_root_set_digest.as_bytes());
    out.extend_from_slice(&state.dir_generation.to_le_bytes());
    out.extend_from_slice(&state.dir_valid_bytes.to_le_bytes());
    out.extend_from_slice(&state.blocks_identity);
    out.extend_from_slice(&state.leaf_fanout.to_le_bytes());
    out.extend_from_slice(&state.interior_fanout.to_le_bytes());
    out.extend_from_slice(&state.next_descriptor_ordinal.to_le_bytes());

    let completed_len = u32::try_from(state.completed_tables.len()).map_err(|_| {
        RelationalRowPagePublicationError::Admission("too many completed migration tables".into())
    })?;
    out.extend_from_slice(&completed_len.to_le_bytes());
    for (name, root) in &state.completed_tables {
        push_u32_bytes(&mut out, name.as_bytes())?;
        match root {
            Some(r) => {
                out.push(1);
                push_block_ref(&mut out, r.root);
                out.push(r.height);
            }
            None => out.push(0),
        }
    }

    let pending_len = u32::try_from(state.pending_tables.len()).map_err(|_| {
        RelationalRowPagePublicationError::Admission("too many pending migration tables".into())
    })?;
    out.extend_from_slice(&pending_len.to_le_bytes());
    for name in &state.pending_tables {
        push_u32_bytes(&mut out, name.as_bytes())?;
    }

    let levels_len = u32::try_from(state.in_progress_levels.len()).map_err(|_| {
        RelationalRowPagePublicationError::Admission("too many migration tree levels".into())
    })?;
    out.extend_from_slice(&levels_len.to_le_bytes());
    for level in &state.in_progress_levels {
        let entry_len = u32::try_from(level.len()).map_err(|_| {
            RelationalRowPagePublicationError::Admission("too many migration level entries".into())
        })?;
        out.extend_from_slice(&entry_len.to_le_bytes());
        for entry in level {
            push_block_ref(&mut out, entry.child);
            out.extend_from_slice(&entry.subtree_page_count.to_le_bytes());
            out.extend_from_slice(&entry.subtree_row_count.to_le_bytes());
            push_u32_bytes(&mut out, &entry.first_lower_bound)?;
            push_u32_bytes(&mut out, &entry.last_upper_bound)?;
        }
    }

    let digest = integrity_digest(&out);
    out.extend_from_slice(&digest.crc32c.get().to_le_bytes());
    out.extend_from_slice(digest.sha256.as_bytes());
    Ok(out)
}

struct Cursor<'a> {
    bytes: &'a [u8],
    pos: usize,
}

impl<'a> Cursor<'a> {
    fn take(&mut self, len: usize) -> Option<&'a [u8]> {
        let end = self.pos.checked_add(len)?;
        let slice = self.bytes.get(self.pos..end)?;
        self.pos = end;
        Some(slice)
    }

    fn u8(&mut self) -> Option<u8> {
        Some(self.take(1)?[0])
    }

    fn u16(&mut self) -> Option<u16> {
        Some(u16::from_le_bytes(self.take(2)?.try_into().ok()?))
    }

    fn u32(&mut self) -> Option<u32> {
        Some(u32::from_le_bytes(self.take(4)?.try_into().ok()?))
    }

    fn u64(&mut self) -> Option<u64> {
        Some(u64::from_le_bytes(self.take(8)?.try_into().ok()?))
    }

    fn sha256(&mut self) -> Option<Sha256Digest> {
        let bytes: [u8; SHA256_BYTES] = self.take(SHA256_BYTES)?.try_into().ok()?;
        Some(Sha256Digest::from_bytes(bytes))
    }

    fn len_prefixed_bytes(&mut self) -> Option<Vec<u8>> {
        let len = self.u32()? as usize;
        Some(self.take(len)?.to_vec())
    }

    fn string(&mut self) -> Option<String> {
        String::from_utf8(self.len_prefixed_bytes()?).ok()
    }

    fn block_ref(&mut self) -> Option<RowPageDirBlockRef> {
        let generation = self.u64()?;
        let offset = self.u64()?;
        let len = self.u32()?;
        let crc32c = self.u32()?;
        let sha256 = self.sha256()?;
        let _ = BLOCK_REF_BYTES;
        Some(RowPageDirBlockRef {
            generation,
            offset,
            len,
            crc32c,
            sha256,
        })
    }
}

fn decode_state(bytes: &[u8]) -> Option<MigrateState> {
    if bytes.len() < STATE_HEADER_PREFIX.len() + 2 + STATE_TRAILER_BYTES {
        return None;
    }
    let body_len = bytes.len() - STATE_TRAILER_BYTES;
    let (body, trailer) = bytes.split_at(body_len);
    let expected_crc = u32::from_le_bytes(trailer[..4].try_into().ok()?);
    let expected_sha = Sha256Digest::from_bytes(trailer[4..].try_into().ok()?);
    let actual = integrity_digest(body);
    if actual.crc32c.get() != expected_crc || actual.sha256 != expected_sha {
        return None;
    }
    let mut c = Cursor {
        bytes: body,
        pos: 0,
    };
    if c.take(STATE_HEADER_PREFIX.len())? != STATE_HEADER_PREFIX {
        return None;
    }
    if c.u16()? != STATE_SCHEMA_REV {
        return None;
    }
    let base_generation = c.u64()?;
    let base_root_set_digest = c.sha256()?;
    let dir_generation = c.u64()?;
    let dir_valid_bytes = c.u64()?;
    let blocks_identity: [u8; NativeIdentity::BYTE_LEN] =
        c.take(NativeIdentity::BYTE_LEN)?.try_into().ok()?;
    let leaf_fanout = c.u16()?;
    let interior_fanout = c.u16()?;
    if leaf_fanout < 2 || interior_fanout < 2 {
        return None;
    }
    let next_descriptor_ordinal = c.u64()?;

    let completed_len = c.u32()? as usize;
    let mut completed_tables = BTreeMap::new();
    for _ in 0..completed_len {
        let name = c.string()?;
        let tag = c.u8()?;
        let root = match tag {
            0 => None,
            1 => {
                let block_ref = c.block_ref()?;
                let height = c.u8()?;
                if height == 0 || height > MAX_ROW_PAGE_DIR_TREE_HEIGHT {
                    return None;
                }
                Some(RowPageDirTableRoot {
                    root: block_ref,
                    height,
                })
            }
            _ => return None,
        };
        completed_tables.insert(name, root);
    }

    let pending_len = c.u32()? as usize;
    let mut pending_tables = VecDeque::with_capacity(pending_len.min(4096));
    for _ in 0..pending_len {
        pending_tables.push_back(c.string()?);
    }

    let levels_len = c.u32()? as usize;
    if levels_len > MAX_ROW_PAGE_DIR_TREE_HEIGHT as usize {
        return None;
    }
    let mut in_progress_levels = Vec::with_capacity(levels_len);
    for _ in 0..levels_len {
        let entry_len = c.u32()? as usize;
        if entry_len > interior_fanout as usize {
            return None;
        }
        let mut level = Vec::with_capacity(entry_len);
        for _ in 0..entry_len {
            let child = c.block_ref()?;
            let subtree_page_count = c.u64()?;
            let subtree_row_count = c.u64()?;
            let first_lower_bound = c.len_prefixed_bytes()?;
            let last_upper_bound = c.len_prefixed_bytes()?;
            level.push(RowPageDirInteriorEntry {
                child,
                subtree_page_count,
                subtree_row_count,
                first_lower_bound,
                last_upper_bound,
            });
        }
        in_progress_levels.push(level);
    }

    if c.pos != body.len() {
        return None;
    }
    Some(MigrateState {
        base_generation,
        base_root_set_digest,
        dir_generation,
        dir_valid_bytes,
        blocks_identity,
        leaf_fanout,
        interior_fanout,
        completed_tables,
        pending_tables,
        next_descriptor_ordinal,
        in_progress_levels,
    })
}
