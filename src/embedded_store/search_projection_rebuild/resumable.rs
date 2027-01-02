// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

//! Resumable staged rebuild of an incremental out-of-core search projection (#1747).

use super::*;
use hawdb_integrity::IntegrityHasher;
use serde::{Deserialize, Serialize};
use std::io::{BufRead, BufReader, BufWriter, Write};
use std::time::{SystemTime, UNIX_EPOCH};

const RESUMABLE_STAGE_SUFFIX: &str = ".hawdb-search-rebuild-resumable";
const CHECKPOINT_FILE: &str = "rebuild-checkpoint.json";
const CHECKPOINT_SHA_FILE: &str = "rebuild-checkpoint.sha256";
const SCAN_SPOOL_FILE: &str = "scan-documents.jsonl";
const STAGE_LOCK_FILE: &str = "rebuild.lock";
const OUT_OF_CORE_MANIFEST_FILE: &str = "search_projection.out_of_core.manifest.hawdb";
const CHECKPOINT_VERSION: u32 = 1;

/// Public read-only summary of a resumable or abandoned rebuild stage.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SearchProjectionRebuildCheckpointInfo {
    pub stage_path: PathBuf,
    pub target_path: PathBuf,
    pub phase: SearchProjectionRebuildPhase,
    pub source_graph_commit_epoch: u64,
    pub scanned_nodes: u64,
    pub graph_documents: u64,
    pub host_documents: u64,
    pub scan_complete: bool,
    pub generation_built: bool,
    pub verified: bool,
    pub updated_unix_secs: u64,
}

/// Output of [`EmbeddedStoreHandle::rebuild_out_of_core_search_projection_resumable`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ResumableSearchProjectionRebuildReport {
    pub report: SearchProjectionRebuildReport,
    /// `Some(phase)` when this call resumed from a validated checkpoint left by
    /// an earlier interrupted attempt; `None` when it started fresh.
    pub resumed_from_phase: Option<SearchProjectionRebuildPhase>,
    /// `true` when an existing staging directory failed strict validation (or
    /// was corrupt / stale) and was safely discarded before rebuilding cleanly.
    pub discarded_stale_stage: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct StoredCheckpoint {
    version: u32,
    target_path: String,
    source_graph_commit_epoch: u64,
    options_fingerprint: String,
    source_identity: String,
    phase: SearchProjectionRebuildPhase,
    scanned_nodes: u64,
    graph_documents: u64,
    host_documents: u64,
    scan_complete: bool,
    scan_spool_bytes: u64,
    scan_spool_sha256: Option<String>,
    generation_built: bool,
    build_report: Option<SearchOutOfCoreGenerationBuildReport>,
    build_manifest_sha256: Option<String>,
    sorting: SearchUnorderedMutationReport,
    verified: bool,
    verification_graph_count: usize,
    verification_graph_digest_hex: Option<String>,
    verification_generation_count: usize,
    verification_generation_digest_hex: Option<String>,
    updated_unix_secs: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct SpoolDocument {
    id: String,
    title: String,
    content: String,
    embedding: Option<Vec<f32>>,
    metadata: BTreeMap<String, String>,
}

impl SpoolDocument {
    fn from_doc(doc: &SearchDocument) -> Self {
        Self {
            id: doc.id.clone(),
            title: doc.title.clone(),
            content: doc.content.clone(),
            embedding: doc.embedding.clone(),
            metadata: doc.metadata.clone(),
        }
    }

    fn into_doc(self) -> SearchDocument {
        SearchDocument {
            id: self.id,
            title: self.title,
            content: self.content,
            embedding: self.embedding,
            metadata: self.metadata,
        }
    }
}

#[derive(Debug)]
struct PersistedStage {
    path: PathBuf,
    target: PathBuf,
}

impl PersistedStage {
    fn for_target(target: &Path) -> Result<Self> {
        if std::fs::symlink_metadata(target).is_ok() {
            return Err(refused(
                SearchProjectionRebuildRefusal::TargetExists,
                target,
                format!(
                    "search projection rebuild target {} already exists; the rebuild writes only to a new directory",
                    target.display()
                ),
            ));
        }
        let name = target.file_name().ok_or_else(|| {
            refused(
                SearchProjectionRebuildRefusal::TargetInvalid,
                target,
                format!(
                    "search projection rebuild target {} has no final path component",
                    target.display()
                ),
            )
        })?;
        let parent = match target.parent() {
            Some(parent) if !parent.as_os_str().is_empty() => parent.to_path_buf(),
            _ => PathBuf::from("."),
        };
        if !parent.is_dir() {
            return Err(refused(
                SearchProjectionRebuildRefusal::TargetParentMissing,
                target,
                format!(
                    "search projection rebuild parent directory {} does not exist",
                    parent.display()
                ),
            ));
        }
        let path = parent.join(format!(
            ".{}{}",
            name.to_string_lossy(),
            RESUMABLE_STAGE_SUFFIX
        ));
        Ok(Self {
            path,
            target: target.to_path_buf(),
        })
    }

    fn ensure_created(&self) -> Result<()> {
        if !self.path.exists() {
            hawdb_storage::file_io::create_dir(&self.path).map_err(|error| {
                HawDBError::or_stop(&error, || {
                    HawDBError::Storage(format!(
                        "create resumable search projection rebuild stage {}: {error}",
                        self.path.display()
                    ))
                })
            })?;
        }
        Ok(())
    }

    fn clear_contents_except_lock(&self) -> Result<()> {
        clear_stage_entries_except(&self.path, &[STAGE_LOCK_FILE])
    }

    fn lock_path(&self) -> PathBuf {
        self.path.join(STAGE_LOCK_FILE)
    }

    fn checkpoint_path(&self) -> PathBuf {
        self.path.join(CHECKPOINT_FILE)
    }

    fn checkpoint_sha_path(&self) -> PathBuf {
        self.path.join(CHECKPOINT_SHA_FILE)
    }

    fn spool_path(&self) -> PathBuf {
        self.path.join(SCAN_SPOOL_FILE)
    }

    fn save_checkpoint(&self, checkpoint: &mut StoredCheckpoint) -> Result<()> {
        checkpoint.updated_unix_secs = now_unix_secs();
        let bytes = serde_json::to_vec_pretty(checkpoint).map_err(|error| {
            HawDBError::or_stop(&error, || {
                HawDBError::Storage(format!(
                    "serialize rebuild checkpoint {}: {error}",
                    self.checkpoint_path().display()
                ))
            })
        })?;
        let sha = sha256_hex(&bytes);
        write_atomic_synced(&self.path, &self.checkpoint_path(), &bytes)?;
        write_atomic_synced(&self.path, &self.checkpoint_sha_path(), sha.as_bytes())?;
        Ok(())
    }

    fn remove_sidecars(&self) {
        let _ = std::fs::remove_file(self.spool_path());
        let _ = std::fs::remove_file(self.checkpoint_path());
        let _ = std::fs::remove_file(self.checkpoint_sha_path());
    }

    fn install(
        &self,
        task: &RuntimeTaskContext,
        stage_lock: hawdb_storage::file_io::PublicationLockGuard,
    ) -> Result<()> {
        task.checkpoint().map_err(HawDBError::RuntimeTaskStopped)?;
        self.remove_sidecars();
        // Release the lock handle before unlinking rebuild.lock so Windows can
        // remove the file and rename the staging directory cleanly.
        drop(stage_lock);
        let _ = std::fs::remove_file(self.lock_path());
        crate::sync_bootstrap_directory(&self.path)?;
        #[cfg(test)]
        hooks::before_install(&self.path, &self.target);
        if let Err(error) = hawdb_storage::file_io::rename_directory_new(&self.path, &self.target) {
            if std::fs::symlink_metadata(&self.path).is_ok() {
                let message = format!(
                    "search projection rebuild target {} could not be installed ({error}); nothing was installed",
                    self.target.display()
                );
                return Err(if error.kind() == std::io::ErrorKind::AlreadyExists {
                    refused(
                        SearchProjectionRebuildRefusal::TargetAppeared,
                        &self.target,
                        message,
                    )
                } else {
                    HawDBError::Storage(message)
                });
            }
            return Err(HawDBError::PublishOutcomeUnknown {
                destination: self.target.clone(),
                message: format!("search projection rebuild: the move reported {error}"),
            });
        }
        let parent = match self.target.parent() {
            Some(parent) if !parent.as_os_str().is_empty() => parent,
            _ => Path::new("."),
        };
        crate::sync_bootstrap_directory(&self.target)
            .and_then(|()| crate::sync_bootstrap_directory(parent))
            .map_err(|error| HawDBError::PublishOutcomeUnknown {
                destination: self.target.clone(),
                message: format!(
                    "search projection rebuild: the directory barrier after the move failed: {error}"
                ),
            })
    }
}

impl EmbeddedStoreHandle {
    /// Resumable variant of [`Self::rebuild_out_of_core_search_projection`] (#1747).
    ///
    /// Persists a SHA-256-checked stage manifest (`rebuild-checkpoint.json`) in
    /// the deterministic sibling staging directory
    /// `.<target>.hawdb-search-rebuild-resumable`. When interrupted after `Scan`,
    /// `Build`, or `Verify`, the next call validates the manifest (snapshot
    /// epoch still matches, options fingerprint matches, host/graph source
    /// identity matches, spool/manifest checksums match) and resumes directly
    /// from the next incomplete phase. Any mismatch or corruption safely
    /// discards the stale stage and starts fresh without touching the active
    /// projection or `target`.
    pub fn rebuild_out_of_core_search_projection_resumable(
        &self,
        target: impl AsRef<Path>,
        options: SearchProjectionRebuildOptions,
        source: &mut dyn SearchProjectionRebuildSource,
        task: RuntimeTaskContext,
    ) -> Result<ResumableSearchProjectionRebuildReport> {
        let started = Instant::now();
        options.maintenance.validate()?;
        let target = target.as_ref();
        self.read_store()?
            .graph
            .database()
            .ensure_disk_capacity_admits_destination("search_projection_rebuild", target)?;
        if self.pending_search_overlay_bytes()?.is_some() {
            self.flush_search_projection_with_task(options.priority, &task)?;
        }
        let stage = PersistedStage::for_target(target)?;
        let working = options.maintenance.working_memory_bytes.get();
        let result_budget = self
            .read_store()?
            .graph
            .runtime_governor()
            .result_budget_bytes();
        let host_query_result_bytes = options
            .host_query_result_bytes
            .get()
            .min(working)
            .min(result_budget);
        let permit = {
            let store = self.read_store()?;
            store.graph.check_runtime_context(&task)?;
            store.graph.try_admit_runtime(
                RuntimeWorkRequest::new(options.priority, RuntimeWorkKind::Maintenance)
                    .with_cpu_slots(1)
                    .with_memory_bytes(working)
                    .with_result_bytes(host_query_result_bytes)
                    .with_io_slots(1)
                    .with_blocking(true),
            )?
        };
        let task = permit.bind_task_context(task).with_memory_reservation(
            hawdb_core::RuntimeMemoryReservation::new(working, host_query_result_bytes),
        );

        let graph_binding = {
            let store = self.read_store()?;
            store
                .graph
                .database()
                .exclusive_directory_lease()
                .ok()
                .and_then(|lease| lease.graph_binding_identity().ok().flatten())
        };
        let source_identity = format!(
            "{}|{}",
            source.source_identity(),
            graph_binding.as_deref().unwrap_or("")
        );
        let options_fingerprint = compute_options_fingerprint(&options)?;

        let scan = {
            let store = self.read_store()?;
            store
                .graph
                .database()
                .begin_read_transaction_with_context(&task)?
        };
        let mut host = scan.fork_at_same_snapshot(Some(task.clone()))?;
        let current_epoch = scan.commit_epoch();

        stage.ensure_created()?;
        let stage_lock = try_lock_stage(&stage.path)?;

        let (mut checkpoint, resumed_from_phase, discarded_stale_stage) =
            if has_non_lock_entries(&stage.path) {
                match validate_existing_checkpoint(
                    &stage,
                    target,
                    current_epoch,
                    &options_fingerprint,
                    &source_identity,
                ) {
                    Some(valid) => {
                        let resume_phase = if valid.verified && valid.generation_built {
                            SearchProjectionRebuildPhase::Install
                        } else if valid.generation_built {
                            SearchProjectionRebuildPhase::Verify
                        } else if valid.scan_complete {
                            SearchProjectionRebuildPhase::Build
                        } else {
                            SearchProjectionRebuildPhase::Scan
                        };
                        (valid, Some(resume_phase), false)
                    }
                    None => {
                        stage.clear_contents_except_lock()?;
                        (
                            fresh_checkpoint(
                                target,
                                current_epoch,
                                options_fingerprint,
                                source_identity,
                            ),
                            None,
                            true,
                        )
                    }
                }
            } else {
                (
                    fresh_checkpoint(target, current_epoch, options_fingerprint, source_identity),
                    None,
                    false,
                )
            };

        let owned = Arc::clone(&self.read_store()?.externally_owned_search_kinds);
        let carry_over_available =
            !owned.is_empty() && self.carry_over_unavailable(&owned).is_none();
        let ownership = Ownership {
            handle: self,
            owned: &owned,
            carry_over: carry_over_available,
        };
        let maintenance = &options.maintenance;

        // Phase 1: Scan graph + host rows into checksummed spool file.
        if !checkpoint.scan_complete {
            let _ = std::fs::remove_file(stage.spool_path());
            let mut progress = SearchProjectionRebuildProgress {
                phase: SearchProjectionRebuildPhase::Scan,
                source_graph_commit_epoch: current_epoch,
                scanned_nodes: 0,
                graph_documents: 0,
                host_documents: 0,
                sorting: SearchUnorderedMutationReport::default(),
            };
            let spool_file = hawdb_storage::file_io::File::create(stage.spool_path())?;
            let mut writer = BufWriter::new(spool_file);
            let mut hasher = IntegrityHasher::new();
            let mut spool_bytes = 0u64;
            let counts = stream_documents(
                &scan,
                &mut host,
                source,
                &ownership,
                Pass::Build,
                options.hydration_batch_rows,
                &task,
                &mut progress,
                &mut |document, _| {
                    let mut line = serde_json::to_vec(&SpoolDocument::from_doc(&document))
                        .map_err(|error| {
                            HawDBError::or_stop(&error, || {
                                HawDBError::Storage(format!(
                                    "serialize rebuild spool document: {error}"
                                ))
                            })
                        })?;
                    line.push(b'\n');
                    writer.write_all(&line)?;
                    hasher.update(&line);
                    spool_bytes = spool_bytes.saturating_add(line.len() as u64);
                    Ok(())
                },
            )?;
            let inner = writer.into_inner().map_err(|error| {
                HawDBError::or_stop(&error, || {
                    HawDBError::Storage(format!("flush rebuild spool: {error}"))
                })
            })?;
            inner.sync_all()?;
            drop(inner);

            checkpoint.scanned_nodes = counts.scanned_nodes;
            checkpoint.graph_documents = counts.graph_documents;
            checkpoint.host_documents = counts.host_documents;
            checkpoint.scan_complete = true;
            checkpoint.scan_spool_bytes = spool_bytes;
            checkpoint.scan_spool_sha256 = Some(hasher.finish().sha256.to_string());
            checkpoint.phase = SearchProjectionRebuildPhase::Build;
            stage.save_checkpoint(&mut checkpoint)?;

            #[cfg(test)]
            resumable_hooks::check_after_scan()?;
        }

        // Phase 2: Build generation from verified spool file.
        if !checkpoint.generation_built {
            // Remove any partial generation artifacts left by an earlier
            // interrupted Build attempt while preserving lock/checkpoint/spool.
            clear_stage_entries_except(
                &stage.path,
                &[
                    STAGE_LOCK_FILE,
                    CHECKPOINT_FILE,
                    CHECKPOINT_SHA_FILE,
                    SCAN_SPOOL_FILE,
                ],
            )?;
            let mut build_options = maintenance.build_options.clone();
            build_options.source_graph_commit_epoch = Some(current_epoch);
            let mut writer =
                SearchOutOfCoreGenerationWriter::create_unordered_replacement_with_context(
                    &stage.path,
                    build_options,
                    &maintenance.reader_config,
                    options.sorting,
                    task.clone(),
                )?;
            writer.set_lexical_term_policy(maintenance.lexical_term_policy);
            let sort_step = options.sort_step;
            let mut progress = SearchProjectionRebuildProgress {
                phase: SearchProjectionRebuildPhase::Build,
                source_graph_commit_epoch: current_epoch,
                scanned_nodes: checkpoint.scanned_nodes,
                graph_documents: checkpoint.graph_documents,
                host_documents: checkpoint.host_documents,
                sorting: writer.report(),
            };
            let spool = BufReader::new(hawdb_storage::file_io::File::open(stage.spool_path())?);
            for line in spool.lines() {
                let line = line?;
                if line.is_empty() {
                    continue;
                }
                let doc: SpoolDocument = serde_json::from_str(&line).map_err(|error| {
                    HawDBError::or_stop(&error, || {
                        HawDBError::Storage(format!("decode rebuild spool document: {error}"))
                    })
                })?;
                writer.queue_upsert(doc.into_doc())?;
                while !writer.ready_for_input() {
                    writer.advance_ordering(sort_step)?;
                }
                progress.sorting = writer.report();
            }
            writer.finish_input()?;
            while !writer.ordering_complete() {
                writer.advance_ordering(sort_step)?;
                progress.sorting = writer.report();
                source.progress(&progress);
            }
            let (sorting, candidate) = writer.prepare_publication()?;
            let build = candidate.publish()?;
            let manifest_bytes = std::fs::read(stage.path.join(OUT_OF_CORE_MANIFEST_FILE))?;

            checkpoint.sorting = sorting;
            checkpoint.build_report = Some(build);
            checkpoint.build_manifest_sha256 = Some(sha256_hex(&manifest_bytes));
            checkpoint.generation_built = true;
            checkpoint.phase = SearchProjectionRebuildPhase::Verify;
            stage.save_checkpoint(&mut checkpoint)?;

            // Remove the scan spool only after the Verify checkpoint is durably
            // committed so a crash mid-checkpoint still retains Scan output.
            let _ = std::fs::remove_file(stage.spool_path());

            #[cfg(test)]
            resumable_hooks::check_after_build()?;
        }

        let build = checkpoint.build_report.clone().ok_or_else(|| {
            HawDBError::StorageIntegrity("resumable rebuild missing build report".into())
        })?;
        let sorting = checkpoint.sorting;

        // Phase 3: Verify built generation against fresh scan of pinned snapshot.
        let verification = if !checkpoint.verified {
            let progress = SearchProjectionRebuildProgress {
                phase: SearchProjectionRebuildPhase::Verify,
                source_graph_commit_epoch: current_epoch,
                scanned_nodes: checkpoint.scanned_nodes,
                graph_documents: checkpoint.graph_documents,
                host_documents: checkpoint.host_documents,
                sorting,
            };
            source.progress(&progress);
            let projection =
                OutOfCoreSearchProjection::open_incremental(&stage.path, maintenance.clone())?;
            if projection.reader.source_graph_commit_epoch() != Some(current_epoch) {
                return Err(refused(
                    SearchProjectionRebuildRefusal::VerificationMismatch,
                    &stage.target,
                    format!(
                        "rebuilt search projection is stamped at {:?}, expected graph snapshot epoch {current_epoch}; nothing was installed",
                        projection.reader.source_graph_commit_epoch()
                    ),
                ));
            }
            let build_options = &maintenance.build_options;
            let budget = SearchProjectionScanBudget {
                max_rows: build_options.max_documents.get(),
                max_payload_bytes: usize::try_from(build_options.max_logical_document_bytes.get())
                    .unwrap_or(usize::MAX),
                max_encoded_record_bytes: usize::try_from(build_options.max_record_bytes.get())
                    .unwrap_or(usize::MAX),
            };
            let mut generation = SearchDocumentSetDigest::default();
            let mut generation_total = 0usize;
            projection
                .reader
                .visit_projection_documents(budget, &task, &mut |document| {
                    generation_total += 1;
                    if !ownership.owns_document(document) {
                        generation.add(document);
                    }
                    Ok(())
                })?;
            drop(projection);
            let mut graph = SearchDocumentSetDigest::default();
            let mut verify_progress = progress;
            stream_documents(
                &scan,
                &mut host,
                source,
                &ownership,
                Pass::Verify,
                options.hydration_batch_rows,
                &task,
                &mut verify_progress,
                &mut |document, _| {
                    graph.add(&document);
                    Ok(())
                },
            )?;
            if graph != generation || generation_total != build.document_count {
                return Err(refused(
                    SearchProjectionRebuildRefusal::VerificationMismatch,
                    &stage.target,
                    format!(
                        "rebuilt search projection differs from graph snapshot {current_epoch}: graph {} documents ({}), generation {} documents ({}), build reported {}; nothing was installed",
                        graph.document_count(),
                        graph.content_digest_hex(),
                        generation.document_count(),
                        generation.content_digest_hex(),
                        build.document_count,
                    ),
                ));
            }
            if !owned.is_empty() {
                record_ownership(&stage.path, &owned)?;
            }
            if let Some(binding) = graph_binding {
                crate::search::projection_ownership::record_graph_binding_if_absent(
                    &stage.path,
                    &binding,
                )?;
            }

            checkpoint.verified = true;
            checkpoint.verification_graph_count = graph.document_count();
            checkpoint.verification_graph_digest_hex = Some(graph.content_digest_hex());
            checkpoint.verification_generation_count = generation.document_count();
            checkpoint.verification_generation_digest_hex = Some(generation.content_digest_hex());
            checkpoint.phase = SearchProjectionRebuildPhase::Install;
            stage.save_checkpoint(&mut checkpoint)?;

            #[cfg(test)]
            resumable_hooks::check_after_verify()?;

            SearchProjectionRebuildVerification { graph, generation }
        } else {
            // Resumed after Verify: re-read the generation and strictly verify
            // epoch, document count, and digest against the stored checkpoint
            // before installing.
            let expected_gen_digest = checkpoint
                .verification_generation_digest_hex
                .as_deref()
                .ok_or_else(|| {
                    refused(
                        SearchProjectionRebuildRefusal::VerificationMismatch,
                        &stage.target,
                        "resumable rebuild checkpoint missing verification generation digest; nothing was installed".to_string(),
                    )
                })?;
            let expected_graph_digest = checkpoint
                .verification_graph_digest_hex
                .as_deref()
                .ok_or_else(|| {
                    refused(
                        SearchProjectionRebuildRefusal::VerificationMismatch,
                        &stage.target,
                        "resumable rebuild checkpoint missing verification graph digest; nothing was installed".to_string(),
                    )
                })?;
            let projection =
                OutOfCoreSearchProjection::open_incremental(&stage.path, maintenance.clone())?;
            if projection.reader.source_graph_commit_epoch() != Some(current_epoch) {
                return Err(refused(
                    SearchProjectionRebuildRefusal::VerificationMismatch,
                    &stage.target,
                    format!(
                        "resumed search projection is stamped at {:?}, expected graph snapshot epoch {current_epoch}; nothing was installed",
                        projection.reader.source_graph_commit_epoch()
                    ),
                ));
            }
            let build_options = &maintenance.build_options;
            let budget = SearchProjectionScanBudget {
                max_rows: build_options.max_documents.get(),
                max_payload_bytes: usize::try_from(build_options.max_logical_document_bytes.get())
                    .unwrap_or(usize::MAX),
                max_encoded_record_bytes: usize::try_from(build_options.max_record_bytes.get())
                    .unwrap_or(usize::MAX),
            };
            let mut generation = SearchDocumentSetDigest::default();
            projection
                .reader
                .visit_projection_documents(budget, &task, &mut |document| {
                    if !ownership.owns_document(document) {
                        generation.add(document);
                    }
                    Ok(())
                })?;
            let actual_digest = generation.content_digest_hex();
            if generation.document_count() != checkpoint.verification_generation_count
                || actual_digest != expected_gen_digest
                || checkpoint.verification_graph_count != checkpoint.verification_generation_count
                || expected_graph_digest != expected_gen_digest
            {
                return Err(refused(
                    SearchProjectionRebuildRefusal::VerificationMismatch,
                    &stage.target,
                    format!(
                        "resumed search projection differs from verified checkpoint: expected {} documents ({expected_gen_digest}), graph checkpoint {} documents ({expected_graph_digest}), found {} documents ({actual_digest}); nothing was installed",
                        checkpoint.verification_generation_count,
                        checkpoint.verification_graph_count,
                        generation.document_count(),
                    ),
                ));
            }
            SearchProjectionRebuildVerification {
                graph: generation,
                generation,
            }
        };

        // Phase 4: Install atomically.
        source.progress(&SearchProjectionRebuildProgress {
            phase: SearchProjectionRebuildPhase::Install,
            source_graph_commit_epoch: current_epoch,
            scanned_nodes: checkpoint.scanned_nodes,
            graph_documents: checkpoint.graph_documents,
            host_documents: checkpoint.host_documents,
            sorting,
        });
        let installed = stage.install(&task, stage_lock);
        permit.release();
        installed?;

        Ok(ResumableSearchProjectionRebuildReport {
            report: SearchProjectionRebuildReport {
                target_path: target.to_path_buf(),
                source_graph_commit_epoch: current_epoch,
                scanned_nodes: checkpoint.scanned_nodes,
                graph_documents: checkpoint.graph_documents,
                host_documents: checkpoint.host_documents,
                sorting,
                build,
                verification,
                working_memory_bytes: working,
                host_query_result_bytes,
                elapsed_micros: u64::try_from(started.elapsed().as_micros()).unwrap_or(u64::MAX),
            },
            resumed_from_phase,
            discarded_stale_stage,
        })
    }

    /// Lists resumable or abandoned rebuild staging directories under `parent_dir`.
    pub fn list_search_projection_rebuild_stages(
        parent_dir: &Path,
    ) -> Result<Vec<SearchProjectionRebuildCheckpointInfo>> {
        if !parent_dir.is_dir() {
            return Ok(Vec::new());
        }
        let mut results = Vec::new();
        for entry in std::fs::read_dir(parent_dir)? {
            let entry = entry?;
            let name = entry.file_name();
            let name = name.to_string_lossy();
            if !name.starts_with('.') || !name.ends_with(RESUMABLE_STAGE_SUFFIX) {
                continue;
            }
            let path = entry.path();
            if !path.is_dir() {
                continue;
            }
            if let Some(cp) = read_checkpoint_checked(&path) {
                results.push(SearchProjectionRebuildCheckpointInfo {
                    stage_path: path,
                    target_path: PathBuf::from(cp.target_path),
                    phase: cp.phase,
                    source_graph_commit_epoch: cp.source_graph_commit_epoch,
                    scanned_nodes: cp.scanned_nodes,
                    graph_documents: cp.graph_documents,
                    host_documents: cp.host_documents,
                    scan_complete: cp.scan_complete,
                    generation_built: cp.generation_built,
                    verified: cp.verified,
                    updated_unix_secs: cp.updated_unix_secs,
                });
            }
        }
        results.sort_by(|a, b| a.stage_path.cmp(&b.stage_path));
        Ok(results)
    }

    /// Safely removes a single resumable rebuild staging directory. Refuses
    /// paths that do not end with the rebuild stage suffix.
    pub fn cleanup_search_projection_rebuild_stage(stage_path: &Path) -> Result<()> {
        let valid_name = stage_path
            .file_name()
            .and_then(|n| n.to_str())
            .is_some_and(|n| n.starts_with('.') && n.ends_with(RESUMABLE_STAGE_SUFFIX));
        if !valid_name {
            return Err(HawDBError::Semantic(format!(
                "refusing to remove non-rebuild-stage directory: {}",
                stage_path.display()
            )));
        }
        if stage_path.exists() {
            let lock = try_lock_stage(stage_path)?;
            clear_stage_entries_except(stage_path, &[STAGE_LOCK_FILE])?;
            drop(lock);
            let _ = std::fs::remove_file(stage_path.join(STAGE_LOCK_FILE));
            hawdb_storage::file_io::remove_dir_all(stage_path)?;
        }
        Ok(())
    }

    /// Removes all inactive resumable/abandoned rebuild staging directories
    /// under `parent_dir`, skipping any stage currently locked by an active
    /// rebuild, and returns the count removed.
    pub fn cleanup_abandoned_search_projection_rebuild_stages(parent_dir: &Path) -> Result<usize> {
        if !parent_dir.is_dir() {
            return Ok(0);
        }
        let mut removed = 0usize;
        for entry in std::fs::read_dir(parent_dir)? {
            let entry = entry?;
            let name = entry.file_name();
            let name = name.to_string_lossy();
            if name.starts_with('.') && name.ends_with(RESUMABLE_STAGE_SUFFIX) {
                let path = entry.path();
                if path.is_dir() {
                    let lock = match try_lock_stage(&path) {
                        Ok(lock) => lock,
                        Err(HawDBError::ProjectionBusy) => continue,
                        Err(error) => return Err(error),
                    };
                    clear_stage_entries_except(&path, &[STAGE_LOCK_FILE])?;
                    drop(lock);
                    let _ = std::fs::remove_file(path.join(STAGE_LOCK_FILE));
                    hawdb_storage::file_io::remove_dir_all(&path)?;
                    removed += 1;
                }
            }
        }
        Ok(removed)
    }
}

fn try_lock_stage(stage_path: &Path) -> Result<hawdb_storage::file_io::PublicationLockGuard> {
    let lock_path = stage_path.join(STAGE_LOCK_FILE);
    let file = hawdb_storage::file_io::OpenOptions::new()
        .read(true)
        .write(true)
        .create(true)
        .truncate(false)
        .open(&lock_path)
        .map_err(|error| {
            HawDBError::or_stop(&error, || {
                HawDBError::Storage(format!(
                    "open resumable rebuild lock {}: {error}",
                    lock_path.display()
                ))
            })
        })?;
    file.try_lock_owned().map_err(|error| match error {
        std::fs::TryLockError::WouldBlock => HawDBError::ProjectionBusy,
        std::fs::TryLockError::Error(error) => HawDBError::or_stop(&error, || {
            HawDBError::Storage(format!(
                "acquire resumable rebuild lock {}: {error}",
                lock_path.display()
            ))
        }),
    })
}

fn has_non_lock_entries(stage_path: &Path) -> bool {
    let Ok(entries) = std::fs::read_dir(stage_path) else {
        return false;
    };
    entries
        .flatten()
        .any(|entry| entry.file_name().to_str() != Some(STAGE_LOCK_FILE))
}

fn clear_stage_entries_except(stage_path: &Path, keep: &[&str]) -> Result<()> {
    let entries = std::fs::read_dir(stage_path)?;
    for entry in entries {
        let entry = entry?;
        let name = entry.file_name();
        if name
            .to_str()
            .is_some_and(|name_str| keep.contains(&name_str))
        {
            continue;
        }
        let path = entry.path();
        if std::fs::symlink_metadata(&path)?.is_dir() {
            hawdb_storage::file_io::remove_dir_all(&path)?;
        } else {
            std::fs::remove_file(&path)?;
        }
    }
    Ok(())
}

fn fresh_checkpoint(
    target: &Path,
    epoch: u64,
    options_fingerprint: String,
    source_identity: String,
) -> StoredCheckpoint {
    StoredCheckpoint {
        version: CHECKPOINT_VERSION,
        target_path: target.display().to_string(),
        source_graph_commit_epoch: epoch,
        options_fingerprint,
        source_identity,
        phase: SearchProjectionRebuildPhase::Scan,
        scanned_nodes: 0,
        graph_documents: 0,
        host_documents: 0,
        scan_complete: false,
        scan_spool_bytes: 0,
        scan_spool_sha256: None,
        generation_built: false,
        build_report: None,
        build_manifest_sha256: None,
        sorting: SearchUnorderedMutationReport::default(),
        verified: false,
        verification_graph_count: 0,
        verification_graph_digest_hex: None,
        verification_generation_count: 0,
        verification_generation_digest_hex: None,
        updated_unix_secs: now_unix_secs(),
    }
}

fn validate_existing_checkpoint(
    stage: &PersistedStage,
    target: &Path,
    current_epoch: u64,
    expected_options_fingerprint: &str,
    expected_source_identity: &str,
) -> Option<StoredCheckpoint> {
    let cp = read_checkpoint_checked(&stage.path)?;
    if cp.version != CHECKPOINT_VERSION
        || cp.target_path != target.display().to_string()
        || cp.source_graph_commit_epoch != current_epoch
        || cp.options_fingerprint != expected_options_fingerprint
        || cp.source_identity != expected_source_identity
    {
        return None;
    }
    if cp.generation_built {
        let expected_sha = cp.build_manifest_sha256.as_deref()?;
        let manifest_bytes = std::fs::read(stage.path.join(OUT_OF_CORE_MANIFEST_FILE)).ok()?;
        if sha256_hex(&manifest_bytes) != expected_sha {
            return None;
        }
    } else if cp.scan_complete {
        let expected_sha = cp.scan_spool_sha256.as_deref()?;
        let spool_path = stage.spool_path();
        let meta = std::fs::symlink_metadata(&spool_path).ok()?;
        if !meta.is_file() || meta.len() != cp.scan_spool_bytes {
            return None;
        }
        let (_, _, digest) = hawdb_storage::backup::file_checksum(&spool_path).ok()?;
        if digest.to_string() != expected_sha {
            return None;
        }
    }
    Some(cp)
}

fn read_checkpoint_checked(stage_path: &Path) -> Option<StoredCheckpoint> {
    let bytes = std::fs::read(stage_path.join(CHECKPOINT_FILE)).ok()?;
    let expected = std::fs::read_to_string(stage_path.join(CHECKPOINT_SHA_FILE))
        .ok()?
        .trim()
        .to_string();
    if sha256_hex(&bytes) != expected {
        return None;
    }
    serde_json::from_slice(&bytes).ok()
}

fn compute_options_fingerprint(options: &SearchProjectionRebuildOptions) -> Result<String> {
    let payload = format!(
        "maint={:?}|hydration={}|sorting=({},{},{},{},{},{},{})|sort_step=({},{},{})|host_result={}",
        options.maintenance,
        options.hydration_batch_rows.get(),
        options.sorting.max_buffer_records.get(),
        options.sorting.max_buffer_payload_bytes.get(),
        options.sorting.max_input_operations.get(),
        options.sorting.max_spill_bytes.get(),
        options.sorting.max_read_bytes.get(),
        options.sorting.max_merge_visits.get(),
        options.sorting.max_sort_work.get(),
        options.sort_step.work.get(),
        options.sort_step.read_bytes.get(),
        options.sort_step.spill_bytes.get(),
        options.host_query_result_bytes.get(),
    );
    Ok(sha256_hex(payload.as_bytes()))
}

fn write_atomic_synced(dir: &Path, path: &Path, bytes: &[u8]) -> Result<()> {
    let tmp = path.with_extension("tmp");
    let mut file = hawdb_storage::file_io::File::create(&tmp)?;
    file.write_all(bytes)?;
    file.sync_all()?;
    drop(file);
    std::fs::rename(&tmp, path)?;
    crate::sync_bootstrap_directory(dir)
}

fn sha256_hex(bytes: &[u8]) -> String {
    let mut hasher = IntegrityHasher::new();
    hasher.update(bytes);
    hasher.finish().sha256.to_string()
}

fn now_unix_secs() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs())
        .unwrap_or(0)
}

#[cfg(test)]
pub(super) mod resumable_hooks {
    use super::*;
    use std::cell::Cell;

    thread_local! {
        static FAIL_AFTER_SCAN: Cell<bool> = const { Cell::new(false) };
        static FAIL_AFTER_BUILD: Cell<bool> = const { Cell::new(false) };
        static FAIL_AFTER_VERIFY: Cell<bool> = const { Cell::new(false) };
    }

    pub(crate) fn fail_after_scan() {
        FAIL_AFTER_SCAN.with(|c| c.set(true));
    }

    pub(crate) fn fail_after_build() {
        FAIL_AFTER_BUILD.with(|c| c.set(true));
    }

    pub(crate) fn fail_after_verify() {
        FAIL_AFTER_VERIFY.with(|c| c.set(true));
    }

    pub(super) fn check_after_scan() -> Result<()> {
        if FAIL_AFTER_SCAN.with(|c| c.replace(false)) {
            return Err(HawDBError::RuntimeTaskStopped(
                hawdb_core::RuntimeCancellationReason::Cancelled,
            ));
        }
        Ok(())
    }

    pub(super) fn check_after_build() -> Result<()> {
        if FAIL_AFTER_BUILD.with(|c| c.replace(false)) {
            return Err(HawDBError::RuntimeTaskStopped(
                hawdb_core::RuntimeCancellationReason::Cancelled,
            ));
        }
        Ok(())
    }

    pub(super) fn check_after_verify() -> Result<()> {
        if FAIL_AFTER_VERIFY.with(|c| c.replace(false)) {
            return Err(HawDBError::RuntimeTaskStopped(
                hawdb_core::RuntimeCancellationReason::Cancelled,
            ));
        }
        Ok(())
    }
}
