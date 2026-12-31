// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

//! Private-generation retention and removal, one descriptor/directory entry
//! per unit. No removal precedes complete retained physical-root discovery.
use super::*;
use crate::append_table::{AppendRetentionCursor, AppendRetentionStep};
use crate::background::CheckpointWorkContext;
use crate::branch_reclamation::ReclamationStep;
use crate::file_io::SourceDirectory;
use crate::read_view::PhysicalGenerationPins;
use std::path::PathBuf;

type References = Box<dyn Iterator<Item = Result<u64>> + Send>;

#[derive(Debug, Clone, Copy)]
enum Family {
    Overflow,
    Rows,
    Append,
}

#[derive(Debug, Clone, Copy)]
enum Phase {
    Discover,
    DataDirectory,
    DataSync,
    WalStart,
    WalDirectory,
    WalBarrier,
    WalRemove,
    WalPending,
    WalSync,
    Done,
}

pub(in crate::store) struct GenerationReclamationCursor {
    namespace: SourceDirectory,
    pins: PhysicalGenerationPins,
    current: u64,
    previous: u64,
    retain_unknown_previous_graph: bool,
    retain_unknown_previous_adjacency: bool,
    retain_unknown_previous_property_projection: bool,
    retained: BTreeSet<u64>,
    graphs: BTreeSet<u64>,
    adjacencies: BTreeSet<u64>,
    property_projections: BTreeSet<u64>,
    row_pages: BTreeSet<u64>,
    dir_blocks: BTreeSet<u64>,
    overflows: BTreeSet<u64>,
    append_segments: BTreeSet<u64>,
    generations: std::collections::VecDeque<u64>,
    family: Family,
    references: Option<References>,
    // Closed readers retain only metadata here; their large manifests die
    // with this cursor on the owner, outside scheduler workers.
    _retired_readers: Vec<References>,
    append: Option<AppendRetentionCursor>,
    _retired_appends: Vec<AppendRetentionCursor>,
    phase: Phase,
    entries: Option<fs::ReadDir>,
    wal_directory: Option<PathBuf>,
    wal_namespace: Option<SourceDirectory>,
    superseded: Vec<(PathBuf, u64)>,
    next_wal: usize,
    debt: GenerationReclamationDebt,
}

impl std::fmt::Debug for GenerationReclamationCursor {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("GenerationReclamationCursor")
            .field("phase", &self.phase)
            .field("current", &self.current)
            .field("pending_wals", &self.superseded.len())
            .finish_non_exhaustive()
    }
}

impl GenerationReclamationCursor {
    pub(in crate::store) fn new(
        store: &DurableStore,
        current: u64,
        previous: u64,
        pins: &PhysicalGenerationPins,
    ) -> Result<Self> {
        let _operation = store
            .file_descriptor_context()
            .internal_operation()
            .map_err(HawDBError::from_storage_error)?;
        let mut retained = pins.checkpoint_generations().clone();
        let mut graphs = pins.graph_generations().clone();
        let mut adjacencies = pins.adjacency_generations().clone();
        let mut property_projections = pins.property_projection_generations().clone();
        retained.insert(current);
        graphs.insert(store.graph_generation());
        adjacencies.insert(store.adjacency_generation());
        property_projections.insert(store.property_projection_generation());
        let retain_previous =
            store.checkpoint_generation_retention.retains_previous() && previous > 0;
        let retain_unknown_previous_graph =
            retain_previous && store.previous_graph_generation.is_none();
        let retain_unknown_previous_adjacency =
            retain_previous && store.previous_adjacency_generation.is_none();
        let retain_unknown_previous_property_projection =
            retain_previous && store.previous_property_projection_generation.is_none();
        if store.checkpoint_generation_retention.retains_previous() {
            graphs.extend(store.previous_graph_generation);
            adjacencies.extend(store.previous_adjacency_generation);
            property_projections.extend(store.previous_property_projection_generation);
            if previous > 0 {
                retained.insert(previous);
            }
        }
        let namespace = SourceDirectory::capture_for_path(&store.root_path)
            .map_err(HawDBError::from_storage_error)?;
        Ok(Self {
            namespace,
            pins: pins.clone(),
            current,
            previous,
            retain_unknown_previous_graph,
            retain_unknown_previous_adjacency,
            retain_unknown_previous_property_projection,
            generations: retained.iter().copied().collect(),
            retained,
            graphs,
            adjacencies,
            property_projections,
            row_pages: BTreeSet::new(),
            dir_blocks: BTreeSet::new(),
            overflows: BTreeSet::new(),
            append_segments: BTreeSet::new(),
            family: Family::Overflow,
            references: None,
            _retired_readers: Vec::new(),
            append: None,
            _retired_appends: Vec::new(),
            phase: if store.read_only {
                Phase::Done
            } else {
                Phase::Discover
            },
            entries: None,
            wal_directory: None,
            wal_namespace: None,
            superseded: Vec::new(),
            next_wal: 0,
            debt: GenerationReclamationDebt::default(),
        })
    }

    pub(in crate::store) fn matches_pins(&self, pins: &PhysicalGenerationPins) -> bool {
        self.pins == *pins
    }

    pub(in crate::store) fn advance(
        &mut self,
        store: &DurableStore,
        work: &CheckpointWorkContext,
    ) -> Result<ReclamationStep<GenerationReclamationDebt>> {
        work.checkpoint().map_err(HawDBError::from_storage_error)?;
        let _operation = store
            .file_descriptor_context()
            .internal_operation()
            .map_err(HawDBError::from_storage_error)?;
        if !self
            .namespace
            .matches_namespace(&store.root_path)
            .map_err(HawDBError::from_storage_error)?
        {
            return Err(HawDBError::StorageIntegrity(
                "generation reclamation namespace changed".into(),
            ));
        }
        if let (Some(namespace), Some(directory)) = (&self.wal_namespace, &self.wal_directory)
            && !namespace
                .matches_namespace(directory)
                .map_err(HawDBError::from_storage_error)?
        {
            return Err(HawDBError::StorageIntegrity(
                "branch WAL reclamation namespace changed".into(),
            ));
        }
        match self.phase {
            Phase::Discover => self.discover_one(store, work)?,
            Phase::DataDirectory => self.data_entry()?,
            Phase::DataSync => {
                if sync_parent_dir(&store.manifest_path).is_err() {
                    self.debt.retry_required = true;
                }
                self.phase = Phase::WalStart;
            }
            Phase::WalStart => {
                if let Some(branch) = &store.branch_runtime {
                    let directory = branch.head_path().parent().ok_or_else(|| {
                        HawDBError::StorageIntegrity("branch head has no WAL directory".into())
                    })?;
                    self.wal_namespace = Some(
                        SourceDirectory::capture_for_path(directory)
                            .map_err(HawDBError::from_storage_error)?,
                    );
                    self.entries =
                        Some(fs::read_dir(directory).map_err(HawDBError::from_storage_error)?);
                    self.wal_directory = Some(directory.to_path_buf());
                    self.phase = Phase::WalDirectory;
                } else {
                    self.phase = Phase::Done;
                }
            }
            Phase::WalDirectory => self.wal_entry(store)?,
            Phase::WalBarrier => {
                if self.superseded.is_empty() {
                    self.phase = Phase::Done;
                } else {
                    let branch = store.branch_runtime.as_ref().expect("WAL branch");
                    let directory = self.wal_directory.as_ref().expect("WAL directory");
                    self.phase = if read_branch_head_for_wal_sweep(branch.head_path())
                        .is_ok_and(|head| head == branch.head)
                        && sync_branch_directory_for_wal_sweep(directory).is_ok()
                    {
                        Phase::WalRemove
                    } else {
                        Phase::WalPending
                    };
                }
            }
            Phase::WalRemove => {
                if let Some((path, bytes)) = self.superseded.get(self.next_wal) {
                    // Publication cannot silently invalidate the barrier over
                    // a scheduler yield. Keep the remaining evidence on change.
                    let branch = store.branch_runtime.as_ref().expect("WAL branch");
                    if !read_branch_head_for_wal_sweep(branch.head_path())
                        .is_ok_and(|head| head == branch.head)
                    {
                        self.phase = Phase::WalPending;
                    } else {
                        if remove_generation_reclamation_candidate(path).is_err() {
                            record_pending(&mut self.debt, *bytes);
                        }
                        self.next_wal += 1;
                    }
                } else {
                    self.phase = Phase::WalSync;
                }
            }
            Phase::WalPending => {
                if let Some((_, bytes)) = self.superseded.get(self.next_wal) {
                    record_pending(&mut self.debt, *bytes);
                    self.next_wal += 1;
                } else {
                    self.phase = Phase::WalSync;
                }
            }
            Phase::WalSync => {
                if crate::durability::sync_directory(
                    self.wal_directory.as_ref().expect("WAL directory"),
                )
                .is_err()
                {
                    self.debt.retry_required = true;
                }
                self.phase = Phase::Done;
            }
            Phase::Done => return Ok(ReclamationStep::Complete(self.debt)),
        }
        work.checkpoint().map_err(HawDBError::from_storage_error)?;
        Ok(ReclamationStep::Yield)
    }

    fn discover_one(&mut self, store: &DurableStore, work: &CheckpointWorkContext) -> Result<()> {
        if let Some(references) = &mut self.references {
            if let Some(generation) = references.next() {
                let generation = generation?;
                match self.family {
                    Family::Overflow => {
                        self.overflows.insert(generation);
                    }
                    Family::Rows => {
                        self.row_pages.insert(generation);
                    }
                    Family::Append => unreachable!("append has its own manifest cursor"),
                }
            } else {
                self._retired_readers
                    .push(self.references.take().expect("exhausted reader"));
                self.next_family();
            }
            return Ok(());
        }
        if let Some(append) = &mut self.append {
            match append
                .advance(work)
                .map_err(HawDBError::from_storage_error)?
            {
                AppendRetentionStep::Pending => {}
                AppendRetentionStep::Generation(generation) => {
                    self.append_segments.insert(generation);
                }
                AppendRetentionStep::Complete => {
                    self._retired_appends
                        .push(self.append.take().expect("finished append cursor"));
                    self.next_family();
                }
            }
            return Ok(());
        }
        let Some(&generation) = self.generations.front() else {
            self.entries =
                Some(fs::read_dir(&store.root_path).map_err(HawDBError::from_storage_error)?);
            self.phase = Phase::DataDirectory;
            return Ok(());
        };
        match self.family {
            Family::Overflow => {
                let path = store.root_path.join(
                    crate::relational::relational_overflow_manifest_generation_file(generation),
                );
                if path.exists() {
                    let reader = crate::relational::RelationalOverflowRootReader::open_generation(
                        &store.root_path,
                        generation,
                        Default::default(),
                    )
                    .map_err(HawDBError::from_storage_error)?;
                    self.references = Some(Box::new(
                        reader
                            .retention_generations()
                            .map_err(HawDBError::from_storage_error)?
                            .map(|r| r.map_err(HawDBError::from_storage_error)),
                    ));
                } else {
                    self.next_family();
                }
            }
            Family::Rows => {
                let path = store.root_path.join(
                    crate::relational::relational_row_page_manifest_generation_file(generation),
                );
                if path.exists() {
                    let reader = crate::relational::RelationalRowPageRootReader::open_generation(
                        &store.root_path,
                        generation,
                        Default::default(),
                    )
                    .map_err(HawDBError::from_storage_error)?;
                    self.dir_blocks.extend(reader.dir_block_generations());
                    self.references = Some(Box::new(
                        reader
                            .retention_generations()
                            .map_err(HawDBError::from_storage_error)?
                            .map(|r| r.map_err(HawDBError::from_storage_error)),
                    ));
                } else {
                    self.next_family();
                }
            }
            Family::Append => {
                let path = store
                    .root_path
                    .join(append_generation_manifest_file(generation));
                if path.exists() {
                    let cursor = AppendRetentionCursor::open(
                        &store.root_path,
                        generation,
                        AppendPublicationConfig::default(),
                    )
                    .map_err(HawDBError::from_storage_error)?;
                    self.append = Some(cursor);
                } else {
                    self.next_family();
                }
            }
        }
        Ok(())
    }

    fn next_family(&mut self) {
        self.family = match self.family {
            Family::Overflow => Family::Rows,
            Family::Rows => Family::Append,
            Family::Append => {
                self.generations.pop_front();
                Family::Overflow
            }
        };
    }

    fn data_entry(&mut self) -> Result<()> {
        let Some(entry) = self.entries.as_mut().expect("data directory").next() else {
            self.entries = None;
            self.phase = Phase::DataSync;
            return Ok(());
        };
        let entry = match entry {
            Ok(entry) => entry,
            Err(_) => {
                self.debt.retry_required = true;
                return Ok(());
            }
        };
        let name = entry.file_name();
        let Some(name) = name.to_str() else {
            return Ok(());
        };
        if let Some(origin) = crate::artifact_files::parse_adjacency_generation_file(name) {
            if self.adjacencies.contains(&origin)
                || (self.retain_unknown_previous_adjacency && origin <= self.previous)
            {
                return Ok(());
            }
        } else if let Some(origin) =
            crate::artifact_files::parse_property_projection_generation_file(name)
        {
            if self.property_projections.contains(&origin)
                || (self.retain_unknown_previous_property_projection && origin <= self.previous)
            {
                return Ok(());
            }
        } else if let Some(origin) = crate::artifact_files::parse_graph_generation_file(name)
            && (self.graphs.contains(&origin)
                || (self.retain_unknown_previous_graph && origin <= self.previous))
        {
            return Ok(());
        }
        if storage_generation_for_file(name).is_some_and(|generation| {
            generation < self.current && !self.retained.contains(&generation)
        }) {
            if parse_relational_row_page_artifact_generation_file(name)
                .is_some_and(|generation| self.row_pages.contains(&generation))
                || parse_relational_row_page_dir_blocks_generation_file(name)
                    .is_some_and(|generation| self.dir_blocks.contains(&generation))
                || parse_relational_overflow_extent_generation_file(name)
                    .is_some_and(|generation| self.overflows.contains(&generation))
                || parse_append_segment_generation_file(name)
                    .is_some_and(|generation| self.append_segments.contains(&generation))
            {
                return Ok(());
            }
            let bytes = entry.metadata().map_or(0, |metadata| metadata.len());
            if remove_generation_reclamation_candidate(&entry.path()).is_err() {
                record_pending(&mut self.debt, bytes);
            }
        }
        Ok(())
    }

    fn wal_entry(&mut self, store: &DurableStore) -> Result<()> {
        let Some(entry) = self.entries.as_mut().expect("WAL directory").next() else {
            self.entries = None;
            self.phase = Phase::WalBarrier;
            return Ok(());
        };
        let entry = match entry {
            Ok(entry) => entry,
            Err(_) => {
                self.debt.retry_required = true;
                return Ok(());
            }
        };
        let name = entry.file_name();
        let Some(generation) = name
            .to_str()
            .and_then(|name| parse_generation_file(name, "wal."))
        else {
            return Ok(());
        };
        let branch = store.branch_runtime.as_ref().expect("WAL branch");
        if generation >= branch.head.active_wal.generation
            || self.pins.retains_branch_wal(generation)
        {
            return Ok(());
        }
        match entry.metadata() {
            Ok(metadata) if metadata.is_file() => {
                self.superseded.push((entry.path(), metadata.len()))
            }
            Err(_) => self.debt.retry_required = true,
            _ => {}
        }
        Ok(())
    }
}

fn record_pending(debt: &mut GenerationReclamationDebt, bytes: u64) {
    debt.retry_required = true;
    debt.pending_file_count = debt.pending_file_count.saturating_add(1);
    debt.pending_bytes = debt.pending_bytes.saturating_add(bytes);
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::cache::ManifestGeneration;
    use crate::config::DurabilityPolicy;
    use crate::read_view::PublishedReadView;
    use crate::store::immutable_root::tests::BranchFixture;
    use crate::store::{set_branch_wal_sweep_failpoint, BranchWalSweepFailpoint};

    fn finish(
        cursor: &mut GenerationReclamationCursor,
        store: &DurableStore,
    ) -> GenerationReclamationDebt {
        for _ in 0..100_000 {
            if let ReclamationStep::Complete(debt) = cursor
                .advance(store, &CheckpointWorkContext::default())
                .unwrap()
            {
                return debt;
            }
        }
        panic!("generation cursor did not finish");
    }

    #[test]
    fn cooperative_generation_retention_preserves_pins_and_rejects_corrupt_discovery_before_unlink()
    {
        let fixture = BranchFixture::new();
        let main = fixture.admit(fixture.main, DurabilityPolicy::SyncOnEveryWrite);
        let store = main.store().durable.as_ref().unwrap();
        let current = store.checkpoint_epoch;
        let obsolete = store
            .root_path
            .join(crate::append_table::append_segment_file(0));
        assert!(!obsolete.exists());
        fs::write(&obsolete, b"unselected segment").unwrap();
        let pins = PhysicalGenerationPins::from_views([PublishedReadView::new(
            0,
            Some(0),
            Some(ManifestGeneration(0)),
        )]);
        let mut cursor = GenerationReclamationCursor::new(store, current, 0, &pins).unwrap();
        assert!(!finish(&mut cursor, store).retry_required);
        assert!(obsolete.exists());
        drop(cursor);

        // A retained malformed manifest prevents entry into the deleting phase.
        let damaged = store.root_path.join(append_generation_manifest_file(0));
        fs::write(&damaged, b"torn append manifest").unwrap();
        let mut cursor = GenerationReclamationCursor::new(store, current, 0, &pins).unwrap();
        loop {
            if cursor
                .advance(store, &CheckpointWorkContext::default())
                .is_err()
            {
                break;
            }
        }
        assert!(obsolete.exists());
        drop(cursor);
        fs::remove_file(damaged).unwrap();
        let mut cursor =
            GenerationReclamationCursor::new(store, current, 0, &Default::default()).unwrap();
        assert!(!finish(&mut cursor, store).retry_required);
        assert!(!obsolete.exists());
        assert_eq!(main.store().node_count_for_label(None), 2);
        drop(cursor);
        drop(main);
        assert_eq!(
            fixture
                .admit(fixture.main, DurabilityPolicy::SyncOnEveryWrite)
                .store()
                .node_count_for_label(None),
            2
        );
    }

    #[test]
    fn cooperative_wal_cleanup_rechecks_the_head_after_yield_before_unlink() {
        let fixture = BranchFixture::new();
        let mut main = fixture.admit(fixture.main, DurabilityPolicy::SyncOnEveryWrite);
        let (graph, catalog) = main.store_and_catalog_mut();
        graph
            .create_node(catalog, "Seed", Default::default())
            .unwrap();
        graph.checkpoint(catalog).unwrap();
        let store = main.store().durable.as_ref().unwrap().clone();
        let branch = store.branch_runtime.as_ref().unwrap();
        let old =
            branch
                .head_path()
                .parent()
                .unwrap()
                .join(crate::artifact_files::wal_generation_file(
                    branch.head.active_wal.generation - 1,
                ));
        assert!(!old.exists());
        fs::write(&old, b"unselected WAL").unwrap();
        let mut cursor = GenerationReclamationCursor::new(
            &store,
            store.checkpoint_epoch,
            0,
            &Default::default(),
        )
        .unwrap();
        while !matches!(cursor.phase, Phase::WalRemove) {
            assert!(matches!(
                cursor
                    .advance(&store, &CheckpointWorkContext::default())
                    .unwrap(),
                ReclamationStep::Yield
            ));
        }
        assert!(old.exists());
        // Model a different valid persisted head between dispatches, without
        // letting another collector remove the fixture first.
        let bytes = fs::read(branch.head_path()).unwrap();
        let mut changed = branch.head;
        changed.logical_commit_epoch += 1;
        fs::write(branch.head_path(), changed.encode().unwrap()).unwrap();
        let debt = finish(&mut cursor, &store);
        assert!(old.exists());
        assert!(debt.retry_required);
        assert_eq!(debt.pending_file_count, 1);
        fs::write(branch.head_path(), bytes).unwrap();
        let mut retry = GenerationReclamationCursor::new(
            &store,
            store.checkpoint_epoch,
            0,
            &Default::default(),
        )
        .unwrap();
        assert!(!finish(&mut retry, &store).retry_required);
        assert!(!old.exists());
    }

    #[test]
    fn cooperative_wal_cleanup_keeps_pinned_and_future_files_and_retries_failed_barriers() {
        for durability in [
            DurabilityPolicy::SyncOnEveryWrite,
            DurabilityPolicy::SyncOnCheckpoint,
        ] {
            for failpoint in [
                BranchWalSweepFailpoint::HeadRead,
                BranchWalSweepFailpoint::DirectorySync,
            ] {
                let fixture = BranchFixture::new();
                let mut main = fixture.admit(fixture.main, durability);
                // Advance the real selected head so several private generations
                // can be inventoried; only synthetic unreachable WALs are added.
                for _ in 0..4 {
                    let (store, catalog) = main.store_and_catalog_mut();
                    store
                        .create_node(catalog, "Seed", Default::default())
                        .unwrap();
                    store.checkpoint(catalog).unwrap();
                }
                let store = main.store().durable.as_ref().unwrap();
                let branch = store.branch_runtime.as_ref().unwrap();
                let directory = branch.head_path().parent().unwrap();
                let selected = branch.head.active_wal.generation;
                assert!(selected > 2);
                let old = directory.join(crate::artifact_files::wal_generation_file(selected - 1));
                let pinned =
                    directory.join(crate::artifact_files::wal_generation_file(selected - 2));
                let future =
                    directory.join(crate::artifact_files::wal_generation_file(selected + 1));
                for path in [&old, &pinned, &future] {
                    assert!(!path.exists());
                    fs::write(path, b"retention fixture").unwrap();
                }
                let pins =
                    PhysicalGenerationPins::default().with_branch_wal_generation(selected - 2);
                let mut cursor =
                    GenerationReclamationCursor::new(store, store.checkpoint_epoch, 0, &pins)
                        .unwrap();
                set_branch_wal_sweep_failpoint(Some(failpoint));
                let debt = finish(&mut cursor, store);
                set_branch_wal_sweep_failpoint(None);
                assert!(debt.retry_required);
                assert_eq!(debt.pending_file_count, 1);
                assert_eq!(debt.pending_bytes, b"retention fixture".len() as u64);
                assert!(old.exists() && pinned.exists() && future.exists());
                drop(cursor);
                let mut retry =
                    GenerationReclamationCursor::new(store, store.checkpoint_epoch, 0, &pins)
                        .unwrap();
                assert!(!finish(&mut retry, store).retry_required);
                assert!(!old.exists());
                assert!(pinned.exists() && future.exists());
                assert!(directory
                    .join(crate::artifact_files::wal_generation_file(selected))
                    .exists());
                drop(retry);
                fs::remove_file(pinned).unwrap();
                fs::remove_file(future).unwrap();
                assert_eq!(main.store().node_count_for_label(None), 6);
                drop(main);
                assert_eq!(
                    fixture
                        .admit(fixture.main, durability)
                        .store()
                        .node_count_for_label(None),
                    6
                );
            }
        }
    }
}
