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

#[cfg(test)]
use hawdb_storage::file_io as fs;
use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::io;
use std::num::{NonZeroU64, NonZeroUsize};
use std::path::Path;

pub(crate) mod source;

pub const SEARCH_PROJECTION_CLEANUP_PROTOCOL: &str =
    "hawdb-search-projection-generation-cleanup-v1";

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SearchProjectionCleanupOptions {
    /// Maximum deferred candidate names retained across sweeps in
    /// `SearchProjectionCleanupState` when deletion fails or is pinned.
    pub max_pending_files: NonZeroUsize,
    /// Maximum unlink attempts performed in a single cleanup pass.
    pub max_delete_attempts: NonZeroUsize,
    /// Active-closure bytes one pass may re-hash before any unlink, per file
    /// and in total. Re-hashing streams; raising this does not let a pass
    /// decode a larger resident snapshot in memory, which stays under a fixed
    /// 128 MiB bound (above it the snapshot is only stream-verified). Files this process already hashed against the same
    /// reference and that are unchanged since (the publisher verifies every
    /// installed file) are not re-hashed and not charged, and the first file
    /// a pass re-hashes is admitted at any size. Every completed hash is
    /// remembered, so a closure above this ceiling is still verified over
    /// successive passes; a pass that cannot finish deletes nothing.
    ///
    /// Defaults to [`NonZeroU64::MAX`] so large (>128 MiB) multi-segment
    /// closures stream-verify and converge across restarts instead of stalling
    /// permanently when `PUBLISHED` is cold.
    pub max_verification_bytes: NonZeroU64,
    /// Maximum active-closure artifacts inspected in a single cleanup pass.
    pub max_verification_files: NonZeroUsize,
}

impl Default for SearchProjectionCleanupOptions {
    fn default() -> Self {
        Self {
            max_pending_files: NonZeroUsize::new(4096).expect("cleanup capacity is non-zero"),
            max_delete_attempts: NonZeroUsize::MAX,
            max_verification_bytes: NonZeroU64::MAX,
            max_verification_files: NonZeroUsize::MAX,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SearchProjectionCleanupReport {
    pub protocol: String,
    pub max_pending_files: usize,
    pub max_delete_attempts: usize,
    pub lexical_generation: Option<u64>,
    pub out_of_core_generation: Option<u64>,
    pub rabitq_generation: Option<u64>,
    pub rabitq_remove_all: bool,
    pub pending_before: usize,
    pub scanned_entries: usize,
    pub eligible_files: usize,
    pub delete_attempts: usize,
    pub deleted_files: usize,
    pub already_absent_files: usize,
    pub delete_failures: usize,
    pub deferred_files: usize,
    pub pending_after: usize,
    pub queue_overflow_files: usize,
    pub generation_discovery_failures: usize,
    pub scan_failures: usize,
    pub failure_kinds: BTreeMap<String, usize>,
    pub retry_required: bool,
    /// Active-closure bytes this pass read and hashed before any unlink.
    /// Only these count against `max_verification_bytes`.
    pub verification_rehashed_bytes: u64,
    /// Active-closure bytes accepted without a re-hash because this process
    /// already hashed the same unmodified file against the same reference
    /// (the publisher's post-install check or an earlier cleanup pass).
    pub verification_reused_bytes: u64,
    /// Encoded bytes of the resident snapshot this pass decoded in memory to
    /// check its vector count; 0 when the count was already known or the
    /// snapshot exceeded the fixed decode bound and was only stream-verified.
    pub verification_decoded_snapshot_bytes: u64,
    /// The active closure could not be proven intact; nothing was deleted.
    pub closure_unverified: bool,
}

impl Default for SearchProjectionCleanupReport {
    fn default() -> Self {
        Self {
            protocol: SEARCH_PROJECTION_CLEANUP_PROTOCOL.to_string(),
            max_pending_files: SearchProjectionCleanupOptions::default()
                .max_pending_files
                .get(),
            max_delete_attempts: SearchProjectionCleanupOptions::default()
                .max_delete_attempts
                .get(),
            lexical_generation: None,
            out_of_core_generation: None,
            rabitq_generation: None,
            rabitq_remove_all: false,
            pending_before: 0,
            scanned_entries: 0,
            eligible_files: 0,
            delete_attempts: 0,
            deleted_files: 0,
            already_absent_files: 0,
            delete_failures: 0,
            deferred_files: 0,
            pending_after: 0,
            queue_overflow_files: 0,
            generation_discovery_failures: 0,
            scan_failures: 0,
            failure_kinds: BTreeMap::new(),
            retry_required: false,
            verification_rehashed_bytes: 0,
            verification_reused_bytes: 0,
            verification_decoded_snapshot_bytes: 0,
            closure_unverified: false,
        }
    }
}

impl SearchProjectionCleanupReport {
    pub fn json(&self) -> serde_json::Value {
        serde_json::json!({
            "protocol": self.protocol,
            "max_pending_files": self.max_pending_files,
            "max_delete_attempts": self.max_delete_attempts,
            "lexical_generation": self.lexical_generation,
            "out_of_core_generation": self.out_of_core_generation,
            "rabitq_generation": self.rabitq_generation,
            "rabitq_remove_all": self.rabitq_remove_all,
            "pending_before": self.pending_before,
            "scanned_entries": self.scanned_entries,
            "eligible_files": self.eligible_files,
            "delete_attempts": self.delete_attempts,
            "deleted_files": self.deleted_files,
            "already_absent_files": self.already_absent_files,
            "delete_failures": self.delete_failures,
            "deferred_files": self.deferred_files,
            "pending_after": self.pending_after,
            "queue_overflow_files": self.queue_overflow_files,
            "generation_discovery_failures": self.generation_discovery_failures,
            "scan_failures": self.scan_failures,
            "failure_kinds": self.failure_kinds,
            "retry_required": self.retry_required,
            "verification_rehashed_bytes": self.verification_rehashed_bytes,
            "verification_reused_bytes": self.verification_reused_bytes,
            "verification_decoded_snapshot_bytes": self.verification_decoded_snapshot_bytes,
            "closure_unverified": self.closure_unverified,
        })
    }
}

/// Compact result of the generation cleanup pass that ran right after a
/// publication. Hosts read it from [`crate::SearchCheckpointReport`] and
/// [`crate::SearchProjectionDeltaReport`]; the complete report remains
/// available from `SearchIndex::projection_cleanup_report`.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, serde::Serialize)]
pub struct SearchProjectionCleanupOutcome {
    /// Superseded generation files removed by the pass.
    pub deleted_files: usize,
    /// Obsolete files still present (queued for retry or over a pass budget).
    pub pending_files: usize,
    /// Whether the active closure could not be proven intact, so the pass
    /// deleted nothing (`captured_closure_unverified`).
    pub closure_unverified: bool,
    /// Whether superseded generations may remain; the next publication or an
    /// explicit cleanup call retries.
    pub retry_required: bool,
    /// Active-closure bytes re-hashed by the pass.
    pub verification_rehashed_bytes: u64,
    /// Active-closure bytes accepted from an earlier verification in this
    /// process without a re-hash.
    pub verification_reused_bytes: u64,
}

impl From<&SearchProjectionCleanupReport> for SearchProjectionCleanupOutcome {
    fn from(report: &SearchProjectionCleanupReport) -> Self {
        Self {
            deleted_files: report.deleted_files,
            pending_files: report.deferred_files,
            closure_unverified: report.closure_unverified,
            retry_required: report.retry_required,
            verification_rehashed_bytes: report.verification_rehashed_bytes,
            verification_reused_bytes: report.verification_reused_bytes,
        }
    }
}

#[derive(Debug, Clone, Default)]
pub(super) struct SearchProjectionGenerations {
    pub lexical: Option<u64>,
    pub out_of_core: Option<u64>,
    pub rabitq: Option<u64>,
    /// Artifact generations still referenced by the active manifest.
    ///
    /// The current and immediately preceding generation remain eligible for
    /// the existing recovery policy. This set additionally protects older
    /// immutable artifacts retained by a multi-segment manifest.
    pub retained_lexical: BTreeSet<u64>,
    pub retained_out_of_core: BTreeSet<u64>,
    /// Mutation-run generations the active manifest references. A run is
    /// retained only by this set, never by a content segment that happens to
    /// share its generation.
    pub retained_mutation_runs: BTreeSet<u64>,
    pub retained_rabitq: BTreeSet<u64>,
    pub rabitq_remove_all: bool,
    pub out_of_core_discovery_failed: bool,
    pub rabitq_discovery_failed: bool,
    /// True only when all active and retained selectors prove no unnumbered v1
    /// compatibility alias is referenced or needed and no readers are attached.
    pub unnumbered_resident_aliases_obsolete: bool,
    /// True only for a verified pure out-of-core projection whose previous
    /// selector is confirmed absent (`NotFound`) and whose synced selector is
    /// either absent or cleanly decoded and merged into `retained_*`.
    /// Defaults to `false` (fail closed: keep `current - 1`).
    pub reclaim_unreferenced_previous: bool,
}

#[derive(Debug, Default)]
pub(super) struct SearchProjectionCleanupState {
    pending: VecDeque<CleanupCandidate>,
    report: SearchProjectionCleanupReport,
}

impl SearchProjectionCleanupState {
    pub(super) fn report(&self) -> SearchProjectionCleanupReport {
        self.report.clone()
    }

    pub(crate) fn defer_for_publication(
        &mut self,
        options: SearchProjectionCleanupOptions,
    ) -> SearchProjectionCleanupReport {
        self.defer(options, "publication_exclusion_unavailable")
    }

    fn defer(
        &mut self,
        options: SearchProjectionCleanupOptions,
        reason: &str,
    ) -> SearchProjectionCleanupReport {
        let pending_before = self.pending.len();
        let overflow = pending_before.saturating_sub(options.max_pending_files.get());
        // Omitted retry names are rediscovered by the next full sweep; no file
        // is removed while publication authority is unavailable.
        self.pending.truncate(options.max_pending_files.get());
        let mut report = SearchProjectionCleanupReport {
            max_pending_files: options.max_pending_files.get(),
            max_delete_attempts: options.max_delete_attempts.get(),
            pending_before,
            pending_after: self.pending.len(),
            deferred_files: pending_before,
            queue_overflow_files: overflow,
            retry_required: true,
            ..Default::default()
        };
        record_failure(&mut report, reason);
        self.report = report.clone();
        report
    }

    pub(super) fn run_under_publication(
        &mut self,
        root: &Path,
        options: SearchProjectionCleanupOptions,
        publication: &crate::out_of_core::SearchProjectionPublishLease,
        analyzer: &crate::SearchAnalyzerLexicon,
        admission: Option<&crate::build_memory::read::ReadAdmission<'_>>,
    ) -> SearchProjectionCleanupReport {
        let default_task = hawdb_core::RuntimeTaskContext::default();
        let task = admission.map_or(&default_task, |admission| admission.task);
        let result = source::VerifiedRetention::verify(
            root,
            publication,
            analyzer,
            options,
            task,
            admission,
        )
        .and_then(|verified| {
            let work = verified.work();
            verified.with_source(|source, generations| {
                let mut report =
                    self.run_with_policy(root, generations, options, Some(source), |name| {
                        source.remove(name)
                    });
                report.verification_rehashed_bytes = work.rehashed_bytes;
                report.verification_reused_bytes = work.reused_bytes;
                report.verification_decoded_snapshot_bytes = work.decoded_snapshot_bytes;
                self.report = report.clone();
                report
            })
        });
        match result {
            Ok(report) => report,
            Err(_) => {
                let mut report = self.defer(options, "captured_closure_unverified");
                report.generation_discovery_failures = 1;
                report.closure_unverified = true;
                self.report = report.clone();
                report
            }
        }
    }

    #[cfg(test)]
    pub(super) fn run_with_bound_test_generations(
        &mut self,
        root: &Path,
        generations: SearchProjectionGenerations,
        options: SearchProjectionCleanupOptions,
        publication: &crate::out_of_core::SearchProjectionPublishLease,
    ) -> SearchProjectionCleanupReport {
        match publication.with_cleanup_source(root, |source| {
            self.run_with_policy(root, generations, options, Some(source), |name| {
                source.remove(name)
            })
        }) {
            Ok(report) => report,
            Err(_) => self.defer(options, "captured_namespace_unavailable"),
        }
    }

    #[cfg(test)]
    pub(super) fn run(
        &mut self,
        root: &Path,
        generations: SearchProjectionGenerations,
        options: SearchProjectionCleanupOptions,
    ) -> SearchProjectionCleanupReport {
        self.run_with_remover(root, generations, options, |path| fs::remove_file(path))
    }

    #[cfg(test)]
    fn run_with_remover<F>(
        &mut self,
        root: &Path,
        generations: SearchProjectionGenerations,
        options: SearchProjectionCleanupOptions,
        mut remove: F,
    ) -> SearchProjectionCleanupReport
    where
        F: FnMut(&Path) -> io::Result<()>,
    {
        self.run_with_policy(root, generations, options, None, |name| {
            remove(&root.join(name))
        })
    }

    fn run_with_policy<F>(
        &mut self,
        root: &Path,
        generations: SearchProjectionGenerations,
        options: SearchProjectionCleanupOptions,
        source: Option<source::CleanupSource<'_>>,
        mut remove: F,
    ) -> SearchProjectionCleanupReport
    where
        F: FnMut(&str) -> io::Result<()>,
    {
        let capacity = options.max_pending_files.get();
        let delete_limit = options.max_delete_attempts.get();
        let mut report = SearchProjectionCleanupReport {
            max_pending_files: capacity,
            max_delete_attempts: delete_limit,
            lexical_generation: generations.lexical,
            out_of_core_generation: generations.out_of_core,
            rabitq_generation: generations.rabitq,
            rabitq_remove_all: generations.rabitq_remove_all,
            pending_before: self.pending.len(),
            ..SearchProjectionCleanupReport::default()
        };
        if generations.out_of_core_discovery_failed {
            report.generation_discovery_failures = 1;
            record_failure(&mut report, "out_of_core_manifest_invalid");
        }

        let previous = std::mem::take(&mut self.pending);
        let mut known = BTreeSet::new();
        let mut pending = VecDeque::new();
        for candidate in previous {
            known.insert(candidate.name.clone());
            if !candidate.is_obsolete_with_previous_retention(
                &generations,
                !generations.reclaim_unreferenced_previous,
            ) {
                continue;
            }
            report.eligible_files = report.eligible_files.saturating_add(1);
            process_candidate(
                candidate,
                capacity,
                delete_limit,
                source,
                &mut pending,
                &mut report,
                &mut remove,
            );
        }

        let mut deferred_aliases = 0usize;
        let scan = source::visit_names(root, source, &mut |name| {
            report.scanned_entries = report.scanned_entries.saturating_add(1);
            let Some(candidate) = CleanupCandidate::parse(name.to_string()) else {
                if is_obsolete_unnumbered_alias(name, &generations) {
                    report.eligible_files = report.eligible_files.saturating_add(1);
                    if !process_unnumbered_alias(
                        name,
                        delete_limit,
                        source,
                        &mut report,
                        &mut remove,
                    ) {
                        deferred_aliases = deferred_aliases.saturating_add(1);
                    }
                }
                return Ok(());
            };
            if generations.rabitq_discovery_failed
                && candidate.kind == CleanupArtifactKind::RaBitQ
                && !report
                    .failure_kinds
                    .contains_key("rabitq_retention_unverified")
            {
                report.generation_discovery_failures =
                    report.generation_discovery_failures.saturating_add(1);
                record_failure(&mut report, "rabitq_retention_unverified");
            }
            if known.contains(&candidate.name)
                || !candidate.is_obsolete_with_previous_retention(
                    &generations,
                    !generations.reclaim_unreferenced_previous,
                )
            {
                return Ok(());
            }
            report.eligible_files = report.eligible_files.saturating_add(1);
            process_candidate(
                candidate,
                capacity,
                delete_limit,
                source,
                &mut pending,
                &mut report,
                &mut remove,
            );
            Ok(())
        });
        if let Err(error) = scan {
            report.scan_failures = report.scan_failures.saturating_add(1);
            record_failure(&mut report, io_error_code(&error));
        }

        report.pending_after = pending.len();
        report.deferred_files = report
            .pending_after
            .saturating_add(report.queue_overflow_files)
            .saturating_add(deferred_aliases);
        report.retry_required = report.pending_after > 0
            || report.queue_overflow_files > 0
            || deferred_aliases > 0
            || report.generation_discovery_failures > 0
            || report.scan_failures > 0;
        self.pending = pending;
        self.report = report.clone();
        report
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum CleanupArtifactKind {
    Lexical,
    OutOfCore,
    MutationRun,
    RaBitQ,
}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
struct CleanupCandidate<S = String> {
    name: S,
    kind: CleanupArtifactKind,
    generation: u64,
    quarantined: bool,
}

impl<S: AsRef<str>> CleanupCandidate<S> {
    fn artifact_key(&self) -> crate::out_of_core::artifact_key::ArtifactKey {
        let name = quarantined_artifact_name(self.name.as_ref()).unwrap_or(self.name.as_ref());
        crate::out_of_core::artifact_key::ArtifactKey::from_file_name(name)
            .expect("parsed cleanup candidate has a canonical artifact key")
    }

    fn parse(name: S) -> Option<Self> {
        use crate::out_of_core::artifact_key::ArtifactKey;
        // Projection policy, not a generation artifact: never a candidate.
        if crate::projection_ownership::is_record_name(name.as_ref()) {
            return None;
        }
        let (artifact_name, quarantined) = match quarantined_artifact_name(name.as_ref()) {
            Some(artifact_name) => (artifact_name, true),
            None => (name.as_ref(), false),
        };
        let key = ArtifactKey::from_file_name(artifact_name)?;
        let kind = match key {
            ArtifactKey::Content(_) => CleanupArtifactKind::OutOfCore,
            ArtifactKey::MutationRun(_) => CleanupArtifactKind::MutationRun,
            ArtifactKey::Lexical(_) => CleanupArtifactKind::Lexical,
            ArtifactKey::RaBitQ(_) => CleanupArtifactKind::RaBitQ,
        };
        Some(Self {
            name,
            kind,
            generation: key.generation(),
            quarantined,
        })
    }

    #[cfg(test)]
    fn is_obsolete(&self, generations: &SearchProjectionGenerations) -> bool {
        self.is_obsolete_with_previous_retention(generations, true)
    }

    pub(super) fn is_obsolete_with_previous_retention(
        &self,
        generations: &SearchProjectionGenerations,
        keep_previous: bool,
    ) -> bool {
        // Without a validated active closure, its retained generations are
        // unknown. A current generation number alone cannot prove obsolescence.
        if generations.out_of_core_discovery_failed {
            return false;
        }
        if generations.rabitq_discovery_failed && self.kind == CleanupArtifactKind::RaBitQ {
            return false;
        }
        // Quarantine is evidence when selector discovery is uncertain. Only a
        // known active closure permits the ordinary diagnostic-file cleanup.
        if self.quarantined {
            return true;
        }
        match self.kind {
            CleanupArtifactKind::Lexical => obsolete_generation(
                self.generation,
                generations.lexical,
                &generations.retained_lexical,
                keep_previous,
            ),
            CleanupArtifactKind::OutOfCore => obsolete_generation(
                self.generation,
                generations.out_of_core,
                &generations.retained_out_of_core,
                keep_previous,
            ),
            // Judged against the same active generation as content, so the
            // current and previous generations (including a run being
            // published) are never candidates; publication pins and captured
            // readers still protect a referenced run through `protects`.
            CleanupArtifactKind::MutationRun => obsolete_generation(
                self.generation,
                generations.out_of_core,
                &generations.retained_mutation_runs,
                keep_previous,
            ),
            CleanupArtifactKind::RaBitQ
                if generations.retained_rabitq.contains(&self.generation) =>
            {
                false
            }
            CleanupArtifactKind::RaBitQ if generations.rabitq_remove_all => true,
            CleanupArtifactKind::RaBitQ => obsolete_generation(
                self.generation,
                generations.rabitq,
                &generations.retained_rabitq,
                keep_previous,
            ),
        }
    }
}

fn quarantined_artifact_name(name: &str) -> Option<&str> {
    let (artifact_name, quarantine_id) = name.split_once(".corrupt.")?;
    let mut parts = quarantine_id.split('.');
    let first = parts.next()?;
    match parts.next() {
        Some(second) => {
            first.parse::<u32>().ok()?;
            second.parse::<u64>().ok()?;
            if parts.next().is_some() {
                return None;
            }
        }
        None => {
            // Accept legacy single-stamp `.corrupt.<unix_millis>` files from
            // earlier recovery quarantines so they can still be reclaimed.
            first.parse::<u128>().ok()?;
        }
    }
    Some(artifact_name)
}

fn process_candidate<F>(
    candidate: CleanupCandidate,
    capacity: usize,
    delete_limit: usize,
    source: Option<source::CleanupSource<'_>>,
    pending: &mut VecDeque<CleanupCandidate>,
    report: &mut SearchProjectionCleanupReport,
    remove: &mut F,
) where
    F: FnMut(&str) -> io::Result<()>,
{
    if report.delete_attempts >= delete_limit {
        defer_candidate(candidate, capacity, pending, report);
        return;
    }
    let outcome = match source {
        Some(source) => {
            match source.try_remove_if_unprotected(&candidate, || remove(&candidate.name)) {
                Some(outcome) => outcome,
                None => {
                    defer_candidate(candidate, capacity, pending, report);
                    return;
                }
            }
        }
        None => remove(&candidate.name),
    };
    report.delete_attempts = report.delete_attempts.saturating_add(1);
    match outcome {
        Ok(()) => report.deleted_files = report.deleted_files.saturating_add(1),
        Err(error) if error.kind() == io::ErrorKind::NotFound => {
            report.already_absent_files = report.already_absent_files.saturating_add(1);
        }
        Err(error) => {
            report.delete_failures = report.delete_failures.saturating_add(1);
            record_failure(report, io_error_code(&error));
            defer_candidate(candidate, capacity, pending, report);
        }
    }
}

pub(super) fn is_obsolete_unnumbered_alias(
    name: &str,
    generations: &SearchProjectionGenerations,
) -> bool {
    !generations.out_of_core_discovery_failed
        && generations.unnumbered_resident_aliases_obsolete
        && crate::out_of_core::is_resident_compatibility_alias(name)
}

fn process_unnumbered_alias<F>(
    name: &str,
    delete_limit: usize,
    source: Option<source::CleanupSource<'_>>,
    report: &mut SearchProjectionCleanupReport,
    remove: &mut F,
) -> bool
where
    F: FnMut(&str) -> io::Result<()>,
{
    if report.delete_attempts >= delete_limit {
        return false;
    }
    let outcome = match source {
        Some(source) => match source.try_remove_unnumbered_alias(|| remove(name)) {
            Some(outcome) => outcome,
            None => return false,
        },
        None => remove(name),
    };
    report.delete_attempts = report.delete_attempts.saturating_add(1);
    match outcome {
        Ok(()) => {
            report.deleted_files = report.deleted_files.saturating_add(1);
            true
        }
        Err(error) if error.kind() == io::ErrorKind::NotFound => {
            report.already_absent_files = report.already_absent_files.saturating_add(1);
            true
        }
        Err(error) => {
            report.delete_failures = report.delete_failures.saturating_add(1);
            record_failure(report, io_error_code(&error));
            false
        }
    }
}

fn defer_candidate(
    candidate: CleanupCandidate,
    capacity: usize,
    pending: &mut VecDeque<CleanupCandidate>,
    report: &mut SearchProjectionCleanupReport,
) {
    if pending.len() < capacity {
        pending.push_back(candidate);
    } else {
        report.queue_overflow_files = report.queue_overflow_files.saturating_add(1);
    }
}

fn older_than_previous(generation: u64, current: Option<u64>, keep_previous: bool) -> bool {
    current.is_some_and(|current| {
        if keep_previous {
            generation < current.saturating_sub(1)
        } else {
            generation < current
        }
    })
}

fn obsolete_generation(
    generation: u64,
    current: Option<u64>,
    retained: &BTreeSet<u64>,
    keep_previous: bool,
) -> bool {
    !retained.contains(&generation) && older_than_previous(generation, current, keep_previous)
}

fn record_failure(report: &mut SearchProjectionCleanupReport, kind: &str) {
    let count = report.failure_kinds.entry(kind.to_string()).or_default();
    *count = count.saturating_add(1);
}

fn io_error_code(error: &io::Error) -> &'static str {
    match error.kind() {
        io::ErrorKind::NotFound => "not_found",
        io::ErrorKind::PermissionDenied => "permission_denied",
        io::ErrorKind::AlreadyExists => "already_exists",
        io::ErrorKind::WouldBlock => "would_block",
        io::ErrorKind::InvalidInput => "invalid_input",
        io::ErrorKind::InvalidData => "invalid_data",
        io::ErrorKind::TimedOut => "timed_out",
        io::ErrorKind::Interrupted => "interrupted",
        io::ErrorKind::Unsupported => "unsupported",
        io::ErrorKind::OutOfMemory => "out_of_memory",
        _ => "other_io_error",
    }
}

#[cfg(test)]
#[path = "generation_cleanup/tests.rs"]
mod tests;

#[cfg(test)]
#[path = "generation_cleanup/ceiling_tests.rs"]
mod ceiling_tests;

pub(crate) mod once;
