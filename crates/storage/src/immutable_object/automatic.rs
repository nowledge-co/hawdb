// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

//! One uncapped automatic sweep, advanced at cooperative scheduling boundaries.
//! The owner serializes each step with root publication and supplies the same
//! root snapshot until completion. A changed snapshot starts a fresh mark.

use super::*;
use crate::background::CheckpointWorkContext;
use crate::file_io::SourceDirectory;

const KINDS: [ObjectKind; 9] = [
    ObjectKind::Checkpoint,
    ObjectKind::SealedWal,
    ObjectKind::SealedRoot,
    ObjectKind::CheckpointArtifact,
    ObjectKind::DurableManifest,
    ObjectKind::CheckpointBlock,
    ObjectKind::CheckpointBlockTable,
    ObjectKind::CheckpointBlockManifest,
    ObjectKind::CheckpointBlockDescriptor,
];

#[derive(Debug, Clone, Copy)]
enum Phase {
    Traverse,
    Mark {
        index: usize,
        root: ObjectReference,
    },
    CopyMark {
        index: usize,
        root: ObjectReference,
        after: Option<ObjectReference>,
    },
    List,
    Verify,
    CheckMetadata,
    Barrier,
    Remove,
    Staging,
    Synchronize,
    Done,
}

pub(crate) enum AutomaticSweepStep {
    Pending,
    Complete(ObjectSweepReport),
}

pub(super) struct AutomaticSweep {
    roots: Vec<ObjectReference>,
    namespace: SourceDirectory,
    phase: Phase,
    pending: Vec<(usize, ObjectReference)>,
    visited: BTreeSet<ObjectReference>,
    reachable: BTreeSet<(ObjectKind, Sha256Digest)>,
    marked: Vec<(usize, ObjectReference)>,
    directory: usize,
    listing: Option<fs::ReadDir>,
    selected: Vec<ObjectReference>,
    staging: Vec<(PathBuf, u64)>,
    verified: Vec<(ObjectReference, VerifiedFileStamp, bool)>,
    candidate: usize,
    candidate_stamp: Option<VerifiedFileStamp>,
    authentication: Option<ObjectAuthentication>,
    check_root: usize,
    check_metadata: usize,
    touched: BTreeSet<ObjectKind>,
    sync_directories: Vec<PathBuf>,
    report: ObjectSweepReport,
}

impl std::fmt::Debug for AutomaticSweep {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("AutomaticSweep")
            .field("phase", &self.phase)
            .field("roots", &self.roots.len())
            .field("selected", &self.selected.len())
            .finish_non_exhaustive()
    }
}

impl AutomaticSweep {
    pub(super) fn new(
        store: &ImmutableObjectStore,
        roots: Vec<ObjectReference>,
    ) -> Result<Self, ImmutableObjectError> {
        let namespace = map_io(
            "capture automatic reclamation namespace",
            SourceDirectory::capture_for_path(&store.root.join(OBJECTS_DIRECTORY)),
        )?;
        Ok(Self {
            pending: roots.iter().copied().enumerate().collect(),
            roots,
            namespace,
            phase: Phase::Traverse,
            visited: BTreeSet::new(),
            reachable: BTreeSet::new(),
            marked: Vec::new(),
            directory: 0,
            listing: None,
            selected: Vec::new(),
            staging: Vec::new(),
            verified: Vec::new(),
            candidate: 0,
            candidate_stamp: None,
            authentication: None,
            check_root: 0,
            check_metadata: 0,
            touched: BTreeSet::new(),
            sync_directories: Vec::new(),
            report: ObjectSweepReport::default(),
        })
    }

    pub(super) fn matches_roots(&self, roots: &[ObjectReference]) -> bool {
        self.roots == roots
    }

    /// One bounded native operation, one wire chunk, or one metadata object.
    /// There is no limit on how many such units a logical job may complete.
    pub(super) fn advance(
        &mut self,
        store: &mut ImmutableObjectStore,
        marks: &mut BlockMarkProgress,
        evidence: &crate::branch_abandonment::QuarantinedObjects,
        work: &CheckpointWorkContext,
        before_first_unlink: &mut dyn FnMut() -> io::Result<()>,
    ) -> Result<AutomaticSweepStep, ImmutableObjectError> {
        work.checkpoint().map_err(block_work_error)?;
        if !map_io(
            "revalidate automatic reclamation namespace",
            self.namespace
                .matches_namespace(&store.root.join(OBJECTS_DIRECTORY)),
        )? {
            return Err(ImmutableObjectError::BranchMetadataIncomplete(
                "automatic reclamation object namespace changed",
            ));
        }
        match self.phase {
            Phase::Traverse => {
                if let Some((index, reference)) = self.pending.pop() {
                    if !self.visited.insert(reference) {
                        return Ok(AutomaticSweepStep::Pending);
                    }
                    self.reachable.insert((reference.kind, reference.sha256));
                    if reference.kind == ObjectKind::CheckpointBlockManifest {
                        self.phase = Phase::Mark {
                            index,
                            root: reference,
                        };
                        self.marked.push((index, reference));
                    } else {
                        let result = (|| {
                            let mut closure = ReclamationClosureBudget::new(u64::MAX);
                            if !store.expand_reclamation_closure(
                                index,
                                reference,
                                &mut self.pending,
                                &mut closure,
                            )? {
                                store.check_present(reference)?;
                            }
                            Ok(())
                        })();
                        result.map_err(|source| ImmutableObjectError::ReclamationRoot {
                            root: self.roots[index],
                            source: Box::new(source),
                        })?;
                    }
                } else {
                    crate::branch_reclamation::object_reclamation_failpoint(
                        crate::branch_reclamation::ObjectReclamationFailpoint::Listing,
                    )
                    .map_err(|source| ImmutableObjectError::Io {
                        operation: "inventory automatic reclamation objects",
                        source,
                    })?;
                    self.phase = Phase::List;
                }
            }
            Phase::Mark { index, root } => {
                if marks.advance_unit(store, root).map_err(|source| {
                    ImmutableObjectError::ReclamationRoot {
                        root: self.roots[index],
                        source: Box::new(source),
                    }
                })? {
                    self.phase = Phase::CopyMark {
                        index,
                        root,
                        after: None,
                    };
                }
            }
            Phase::CopyMark { index, root, after } => {
                if let Some(reference) = marks.reference_after(root, after) {
                    if self.visited.insert(reference) {
                        store.check_present(reference).map_err(|source| {
                            ImmutableObjectError::ReclamationRoot {
                                root: self.roots[index],
                                source: Box::new(source),
                            }
                        })?;
                        self.reachable.insert((reference.kind, reference.sha256));
                    }
                    self.phase = Phase::CopyMark {
                        index,
                        root,
                        after: Some(reference),
                    };
                } else {
                    self.phase = Phase::Traverse;
                }
            }
            Phase::List => self.list_one(store, evidence)?,
            Phase::Verify => self.verify_one(store, evidence)?,
            Phase::CheckMetadata => {
                if let Some((index, root)) = self.marked.get(self.check_root).copied() {
                    if let Some((reference, stamp)) = marks.metadata_at(root, self.check_metadata) {
                        let validation = (|| {
                            store.check_present(reference)?;
                            let file = map_io(
                                "recheck automatic mark metadata",
                                File::open(store.object_path(reference)),
                            )?;
                            if VerifiedFileStamp::capture(&file) != stamp {
                                return Err(ImmutableObjectError::ReferenceMismatch);
                            }
                            Ok(())
                        })();
                        validation.map_err(|source| ImmutableObjectError::ReclamationRoot {
                            root: self.roots[index],
                            source: Box::new(source),
                        })?;
                        self.check_metadata += 1;
                    } else {
                        self.check_root += 1;
                        self.check_metadata = 0;
                    }
                } else {
                    self.phase = Phase::Barrier;
                }
            }
            Phase::Barrier => {
                if self.verified.is_empty() && self.staging.is_empty() {
                    self.phase = Phase::Done;
                } else if before_first_unlink().is_err() {
                    self.report.retry_required = true;
                    self.report.pending_objects = self.verified.len() as u64;
                    self.report.pending_bytes =
                        self.verified.iter().map(|(r, _, _)| r.byte_length).sum();
                    self.phase = Phase::Done;
                } else {
                    self.candidate = 0;
                    self.phase = Phase::Remove;
                }
            }
            Phase::Remove => {
                if let Some((reference, stamp, archived)) =
                    self.verified.get(self.candidate).copied()
                {
                    let path = store.object_path(reference);
                    let archive_retained = !archived
                        || evidence.preserves(&path).map_err(|source| {
                            ImmutableObjectError::Io {
                                operation: "recheck quarantined source before removal",
                                source: io::Error::other(source),
                            }
                        })?;
                    if evidence.protects(&path) || !archive_retained {
                        self.report.skipped_quarantine_objects += 1;
                        self.report.skipped_bytes = self
                            .report
                            .skipped_bytes
                            .saturating_add(reference.byte_length);
                    } else {
                        match self.named_stamp(store, reference) {
                            Ok(current) if current != stamp => {
                                return Err(ImmutableObjectError::ReferenceMismatch)
                            }
                            Err(ImmutableObjectError::Io { source, .. })
                                if source.kind() == io::ErrorKind::NotFound => {}
                            Err(error) => return Err(error),
                            Ok(_) => {}
                        }
                        store.remove_sweep_object(reference, &mut self.report, &mut self.touched);
                    }
                    self.candidate += 1;
                } else {
                    self.candidate = 0;
                    self.phase = Phase::Staging;
                }
            }
            Phase::Staging => {
                if let Some((path, bytes)) = self.staging.get(self.candidate) {
                    if preparation::staging_is_live(path)? {
                        self.report.retry_required = true;
                    } else {
                        match fs::remove_file(path) {
                            Ok(()) => {
                                self.report.reclaimed_staging_files += 1;
                                self.report.reclaimed_staging_bytes =
                                    self.report.reclaimed_staging_bytes.saturating_add(*bytes);
                            }
                            Err(error) if error.kind() == io::ErrorKind::NotFound => {}
                            Err(_) => self.report.retry_required = true,
                        }
                    }
                    self.candidate += 1;
                } else {
                    self.sync_directories = self
                        .touched
                        .iter()
                        .map(|kind| store.root.join(OBJECTS_DIRECTORY).join(kind.directory()))
                        .collect();
                    if self.report.reclaimed_staging_files > 0 {
                        self.sync_directories
                            .push(store.root.join(OBJECTS_DIRECTORY).join(STAGING_DIRECTORY));
                    }
                    self.phase = Phase::Synchronize;
                }
            }
            Phase::Synchronize => {
                if let Some(directory) = self.sync_directories.pop() {
                    let result = crate::branch_reclamation::object_reclamation_failpoint(
                        crate::branch_reclamation::ObjectReclamationFailpoint::DirectorySyncAfterRemoval,
                    ).and_then(|()| crate::durability::sync_directory(&directory));
                    if result.is_err() {
                        self.report.retry_required = true;
                    }
                } else {
                    self.phase = Phase::Done;
                }
            }
            Phase::Done => {
                return Ok(AutomaticSweepStep::Complete(std::mem::take(
                    &mut self.report,
                )))
            }
        }
        work.checkpoint().map_err(block_work_error)?;
        Ok(AutomaticSweepStep::Pending)
    }

    fn list_one(
        &mut self,
        store: &ImmutableObjectStore,
        evidence: &crate::branch_abandonment::QuarantinedObjects,
    ) -> Result<(), ImmutableObjectError> {
        if self.directory > KINDS.len() {
            self.phase = Phase::Verify;
            return Ok(());
        }
        let kind = KINDS.get(self.directory).copied();
        let name = kind.map_or(STAGING_DIRECTORY, ObjectKind::directory);
        if self.listing.is_none() {
            let path = store.root.join(OBJECTS_DIRECTORY).join(name);
            match fs::symlink_metadata(&path) {
                Ok(metadata) if metadata.is_dir() => {}
                Err(error) if error.kind() == io::ErrorKind::NotFound => {
                    self.directory += 1;
                    return Ok(());
                }
                Err(source) => {
                    return Err(ImmutableObjectError::Io {
                        operation: "inspect automatic sweep directory",
                        source,
                    })
                }
                Ok(_) => {
                    return Err(ImmutableObjectError::BranchMetadataIncomplete(
                        "invalid automatic sweep directory",
                    ))
                }
            }
            self.listing = Some(map_io(
                "open automatic sweep directory",
                fs::read_dir(path),
            )?);
            return Ok(());
        }
        let Some(entry) = self.listing.as_mut().expect("open sweep directory").next() else {
            self.listing = None;
            self.directory += 1;
            return Ok(());
        };
        let entry = map_io("read automatic sweep directory", entry)?;
        let metadata = map_io(
            "inspect automatic sweep entry",
            fs::symlink_metadata(entry.path()),
        )?;
        if !metadata.is_file() {
            return Err(ImmutableObjectError::BranchMetadataIncomplete(
                "invalid automatic sweep entry",
            ));
        }
        let name = entry.file_name();
        let name = name
            .to_str()
            .ok_or(ImmutableObjectError::BranchMetadataIncomplete(
                "noncanonical automatic sweep name",
            ))?;
        let Some(kind) = kind else {
            if !valid_staging_name(name) {
                return Err(ImmutableObjectError::BranchMetadataIncomplete(
                    "unrecognized automatic staging name",
                ));
            }
            self.staging.push((entry.path(), metadata.len()));
            return Ok(());
        };
        let digest: Sha256Digest = name.parse().map_err(|source| ImmutableObjectError::Io {
            operation: "parse automatic sweep object digest",
            source: io::Error::other(source),
        })?;
        if digest.to_string() != name {
            return Err(ImmutableObjectError::BranchMetadataIncomplete(
                "noncanonical automatic object digest",
            ));
        }
        self.report.store_objects += 1;
        self.report.store_bytes = self.report.store_bytes.saturating_add(metadata.len());
        if self.reachable.contains(&(kind, digest)) {
            self.report.retained_objects += 1;
        } else if evidence.protects(&entry.path()) {
            self.report.skipped_quarantine_objects += 1;
            self.report.skipped_bytes = self.report.skipped_bytes.saturating_add(metadata.len());
        } else {
            let reference = ObjectReference {
                kind,
                format_version: kind.current_format_version(),
                byte_length: metadata.len(),
                sha256: digest,
            };
            if KNOWN_CORRUPT
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .contains(&corrupt_object_key(entry.path()))
            {
                self.report.skipped_corrupt_objects += 1;
                self.report.skipped_bytes = self
                    .report
                    .skipped_bytes
                    .saturating_add(reference.byte_length);
                self.report.corrupt_object.get_or_insert(reference);
            } else {
                self.selected.push(reference);
            }
        }
        Ok(())
    }

    fn named_stamp(
        &self,
        store: &ImmutableObjectStore,
        reference: ObjectReference,
    ) -> Result<VerifiedFileStamp, ImmutableObjectError> {
        let file = map_io(
            "inspect automatic sweep candidate",
            File::open(store.object_path(reference)),
        )?;
        VerifiedFileStamp::capture(&file).ok_or(ImmutableObjectError::ReferenceMismatch)
    }

    fn verify_one(
        &mut self,
        store: &ImmutableObjectStore,
        evidence: &crate::branch_abandonment::QuarantinedObjects,
    ) -> Result<(), ImmutableObjectError> {
        let Some(reference) = self.selected.get(self.candidate).copied() else {
            self.phase = Phase::CheckMetadata;
            return Ok(());
        };
        // The job is deliberately unmetered for memory/bytes. The caller's
        // cancellation is checked around every bounded authentication unit.
        let work = CheckpointWorkContext::default();
        if self.authentication.is_none() {
            match self.named_stamp(store, reference) {
                Ok(stamp) => self.candidate_stamp = Some(stamp),
                Err(error) => {
                    self.accept_verification(store, evidence, reference, Err(error))?;
                    return Ok(());
                }
            }
            if store.published_and_unchanged(reference)
                && self.named_stamp(store, reference)?
                    == self.candidate_stamp.expect("candidate stamp")
            {
                self.accept_verification(store, evidence, reference, Ok(()))?;
            } else {
                match ObjectAuthentication::open(store, reference, &work) {
                    Ok(authentication) => self.authentication = Some(authentication),
                    Err(error) => {
                        self.accept_verification(store, evidence, reference, Err(error))?
                    }
                }
            }
            return Ok(());
        }
        match self
            .authentication
            .as_mut()
            .expect("candidate authentication")
            .advance(store, &work, |_| Ok(()))
        {
            Ok(false) => {}
            Ok(true) => {
                self.candidate_stamp = self
                    .authentication
                    .as_ref()
                    .and_then(ObjectAuthentication::verified_stamp);
                self.accept_verification(store, evidence, reference, Ok(()))?;
            }
            Err(error) => self.accept_verification(store, evidence, reference, Err(error))?,
        }
        Ok(())
    }

    fn accept_verification(
        &mut self,
        store: &ImmutableObjectStore,
        evidence: &crate::branch_abandonment::QuarantinedObjects,
        reference: ObjectReference,
        result: Result<(), ImmutableObjectError>,
    ) -> Result<(), ImmutableObjectError> {
        let archived = result.is_err();
        if store.classify_sweep_verification(reference, result, evidence, true, &mut self.report)? {
            self.verified.push((
                reference,
                self.candidate_stamp
                    .ok_or(ImmutableObjectError::ReferenceMismatch)?,
                archived,
            ));
        }
        self.authentication = None;
        self.candidate_stamp = None;
        self.candidate += 1;
        Ok(())
    }
}
