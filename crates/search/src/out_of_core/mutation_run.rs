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

//! Immutable target-specific retractions for incremental search mutations.

use super::{
    SearchOutOfCoreConfig, SearchOutOfCoreManifestBody, SearchOutOfCoreMutationRunManifest,
    SearchOutOfCoreSegmentReader,
};
use crate::error::{HawDBError, Result};
#[cfg(test)]
use crate::lexical_projection::{DocumentsDigest, LexicalProjectionReader};
use crate::SearchAnalyzerLexicon;
#[cfg(test)]
use crate::{checksum_bytes, SearchDocument};
use serde::{Deserialize, Serialize};
use std::collections::BTreeSet;
use std::path::Path;
use std::sync::OnceLock;

mod read;
mod read_encoding;
mod reader_admission;
mod streaming;
pub(crate) mod terms;

pub(super) const MUTATION_RUN_FORMAT: &str = "HAWDB_SEARCH_MUTATION_RUN_V1";
const MUTATION_RUN_PREFIX: &str = "search_projection_mutation_run.";

fn size_overflow() -> HawDBError {
    HawDBError::Storage("search mutation-run working size overflow".into())
}

fn add(left: u64, right: u64) -> Result<u64> {
    left.checked_add(right).ok_or_else(size_overflow)
}

fn multiply(left: u64, right: usize) -> Result<u64> {
    left.checked_mul(right as u64).ok_or_else(size_overflow)
}

/// Prefix admission for all run ownership, plus the later closure-validation
/// sets. Transient read/serde space is checked without retaining its charge.
#[derive(Debug)]
pub(super) struct MutationRunBudget {
    limit: u64,
    retained: u64,
}

impl MutationRunBudget {
    pub(super) fn new(limit: u64, runs: usize, segments: usize) -> Result<Self> {
        let mut budget = Self { limit, retained: 0 };
        if runs != 0 {
            budget.retain(add(
                multiply(runs as u64, std::mem::size_of::<SearchMutationRun>())?,
                multiply(segments as u64, crate::build_memory::SET_ENTRY_BYTES)?,
            )?)?;
        }
        Ok(budget)
    }

    fn check(&self, additional: u64) -> Result<u64> {
        let total = add(self.retained, additional)?;
        if total > self.limit {
            return Err(hawdb_core::ResourceBudgetError {
                resource: hawdb_core::ResourceBudgetKind::MemoryBytes,
                scope: hawdb_core::ResourceBudgetScope::Operator,
                owner: "search mutation-run reader".into(),
                memory_class: None,
                requested: additional,
                used: self.retained,
                budget: self.limit,
                budget_option:
                    hawdb_core::ResourceBudgetOption::SearchOutOfCoreConfigMaxMutationWorkingBytes,
                message: format!(
                    "search mutation-run working set requires {total} bytes, exceeding {}",
                    self.limit,
                ),
                retryable: false,
            }
            .into());
        }
        Ok(total)
    }

    pub(super) fn admit_entries(&self, entries: &[SearchMutationRunEntry]) -> Result<()> {
        self.admit_entries_with_additional_segments(entries, 0)
    }

    pub(super) fn admit_entries_with_additional_segments(
        &self,
        entries: &[SearchMutationRunEntry],
        additional_segments: usize,
    ) -> Result<()> {
        self.check(add(
            streaming::working_bytes(entries.len(), streaming::entries_scalar(entries)?)?,
            multiply(
                additional_segments as u64,
                crate::build_memory::SET_ENTRY_BYTES,
            )?,
        )?)?;
        Ok(())
    }

    pub(super) const fn limit(&self) -> u64 {
        self.limit
    }

    pub(super) fn admit_existing_run(
        &mut self,
        open_working_bytes: u64,
        retained_bytes: u64,
    ) -> Result<()> {
        self.check(open_working_bytes)?;
        self.retain(retained_bytes)
    }

    fn retain(&mut self, additional: u64) -> Result<()> {
        self.retained = self.check(additional)?;
        Ok(())
    }
}

/// Preflight this fixed JSON schema without allocating. Unlike record-only
/// manifest preflight, count scalar strings too: unique_terms is Vec<String>.
/// The capacity formula includes pinned Vec growth/overlap, each array's
/// minimum capacity, owned string bytes and reusable serde/error scratch.
#[cfg(test)]
fn decode_capacity(bytes: &[u8]) -> Result<u64> {
    let mut objects = 0u64;
    let mut arrays = 0u64;
    let mut strings = 0u64;
    let mut quoted = false;
    let mut escaped = false;
    let mut token_bytes = 0u64;
    let mut largest = 8u64;
    for &byte in bytes {
        if quoted {
            token_bytes += 1;
            if escaped {
                escaped = false;
            } else if byte == b'\\' {
                escaped = true;
            } else if byte == b'"' {
                quoted = false;
                largest = largest.max(token_bytes);
                token_bytes = 0;
            }
        } else {
            match byte {
                b'"' => {
                    largest = largest.max(token_bytes);
                    token_bytes = 0;
                    strings += 1;
                    quoted = true;
                }
                b'{' => objects += 1,
                b'[' => arrays += 1,
                b'0'..=b'9' | b'-' | b'+' | b'.' | b'e' | b'E' => token_bytes += 1,
                _ => {
                    largest = largest.max(token_bytes);
                    token_bytes = 0;
                }
            }
        }
    }
    largest = largest.max(token_bytes);
    let entry_bytes = std::mem::size_of::<SearchMutationRunEntry>();
    let entry_slots = multiply(multiply(objects, 3)?, entry_bytes)?;
    let term_slots = multiply(multiply(strings, 3)?, std::mem::size_of::<String>())?;
    let minima = multiply(multiply(arrays, 4)?, entry_bytes)?;
    add(
        add(
            add(add(bytes.len() as u64, entry_slots)?, term_slots)?,
            minima,
        )?,
        add(multiply(largest, 8)?, 4096)?,
    )
}

pub(super) fn artifact_file(generation: u64) -> String {
    format!("{MUTATION_RUN_PREFIX}{generation}.hawdb")
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub(super) enum SearchMutationOperation {
    Delete,
    Replace,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[cfg_attr(test, derive(PartialEq, Eq))]
#[serde(deny_unknown_fields)]
pub(super) struct SearchMutationRetraction {
    pub(super) documents_digest: u64,
    pub(super) lexical_document_len: u64,
    pub(super) unique_terms: terms::Terms,
}

impl SearchMutationRetraction {
    #[cfg(test)]
    pub(super) fn from_document(
        document: &SearchDocument,
        projection: &LexicalProjectionReader,
        analyzer: &SearchAnalyzerLexicon,
    ) -> Result<Self> {
        let (lexical_document_len, unique_terms) =
            projection.document_retraction(document, analyzer)?;
        let mut digest = DocumentsDigest::default();
        digest.add_bytes(crate::encode_search_document_line(document).as_bytes());
        Ok(Self {
            documents_digest: digest.finish(),
            lexical_document_len,
            unique_terms: unique_terms.into(),
        })
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[cfg_attr(test, derive(PartialEq, Eq))]
#[serde(deny_unknown_fields)]
pub(super) struct SearchMutationRunEntry {
    pub(super) document_id: String,
    pub(super) target_segment_id: u64,
    pub(super) operation: SearchMutationOperation,
    pub(super) retraction: SearchMutationRetraction,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[cfg_attr(test, derive(PartialEq, Eq))]
#[serde(deny_unknown_fields)]
pub(super) struct SearchMutationRunBody {
    format: String,
    generation: u64,
    analyzer_digest: u64,
    entries: Vec<SearchMutationRunEntry>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct SearchMutationRunEnvelope {
    body: SearchMutationRunBody,
    checksum: u64,
}

#[derive(Debug, Clone)]
pub(super) struct SearchMutationRun(crate::build_memory::shared::Shared<SearchMutationRunContents>);

#[derive(Debug)]
struct SearchMutationRunContents {
    body: SearchMutationRunBody,
    vector_retraction_count: OnceLock<usize>,
    open_working_bytes: u64,
    _reader_memory: Option<crate::build_memory::read::ReaderMemory>,
}

impl SearchMutationRun {
    fn from_contents(contents: SearchMutationRunContents) -> Self {
        Self(crate::build_memory::shared::Shared::new(contents))
    }

    pub(super) fn retained_capacity(&self) -> Result<u64> {
        self.0.body.retained_capacity()
    }

    pub(super) fn open_working_bytes(&self) -> u64 {
        self.0.open_working_bytes
    }

    pub(super) fn has_reader_memory(&self) -> bool {
        self.0._reader_memory.is_some()
    }

    pub(super) fn artifact_file(&self) -> Option<&hawdb_storage::file_io::File> {
        self.entries()
            .first()
            .and_then(|entry| entry.retraction.unique_terms.stored_file())
    }

    pub(super) fn recorded_vector_retraction_count(&self) -> Option<usize> {
        self.0.vector_retraction_count.get().copied()
    }
}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub(super) struct VerifiedTargetSegmentKey {
    segment_id: u64,
    descriptor: hawdb_storage::immutable_object::ObjectReference,
    payload: hawdb_storage::immutable_object::ObjectReference,
    lexical_manifest: hawdb_storage::immutable_object::ObjectReference,
    lexical_payload: hawdb_storage::immutable_object::ObjectReference,
    vector_payload: hawdb_storage::immutable_object::ObjectReference,
}

/// Cryptographic content-addressed key for an immutable mutation run validated
/// against immutable target segments under a fixed analyzer and source policy.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub(super) struct VerifiedMutationTargetsKey {
    run: hawdb_storage::immutable_object::ObjectReference,
    analyzer_digest: u64,
    max_document_source_bytes: u64,
    max_document_tokens: usize,
    targets: Vec<VerifiedTargetSegmentKey>,
}

static VERIFIED_MUTATION_TARGETS: std::sync::Mutex<
    std::collections::BTreeMap<VerifiedMutationTargetsKey, usize>,
> = std::sync::Mutex::new(std::collections::BTreeMap::new());
const MAX_VERIFIED_MUTATION_TARGETS: usize = 2048;

/// Per-entry cryptographically content-addressed validation key. Allows
/// consolidated mutation runs produced by compaction to skip re-hydrating and
/// re-tokenizing unchanged base-segment targets whose exact retraction terms
/// were already validated in this process against the exact same unmodified
/// target-segment inodes.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
struct VerifiedMutationEntryKey {
    target: VerifiedTargetSegmentKey,
    analyzer_digest: u64,
    max_document_source_bytes: u64,
    max_document_tokens: usize,
    document_id: String,
    documents_digest: u64,
    lexical_document_len: u64,
    terms_sha256: [u8; 32],
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum TargetValidationCacheMode {
    Disabled,
    Refresh,
    Cleanup,
}

#[derive(Debug, Clone, Copy)]
struct VerifiedMutationEntryRecord {
    has_embedding: bool,
    validated_by_cleanup: bool,
}

static VERIFIED_MUTATION_ENTRIES: std::sync::Mutex<
    std::collections::BTreeMap<VerifiedMutationEntryKey, VerifiedMutationEntryRecord>,
> = std::sync::Mutex::new(std::collections::BTreeMap::new());
const MAX_VERIFIED_MUTATION_ENTRIES: usize = 8192;

fn known_verified_mutation_entry(
    key: &VerifiedMutationEntryKey,
    mode: TargetValidationCacheMode,
) -> Option<bool> {
    let record = VERIFIED_MUTATION_ENTRIES
        .lock()
        .unwrap_or_else(|error| error.into_inner())
        .get(key)
        .copied()?;
    match mode {
        TargetValidationCacheMode::Disabled => None,
        TargetValidationCacheMode::Refresh => Some(record.has_embedding),
        TargetValidationCacheMode::Cleanup => {
            record.validated_by_cleanup.then_some(record.has_embedding)
        }
    }
}

fn remember_verified_mutation_entry(
    key: VerifiedMutationEntryKey,
    has_embedding: bool,
    mode: TargetValidationCacheMode,
) {
    if mode == TargetValidationCacheMode::Disabled {
        return;
    }
    let validated_by_cleanup = mode == TargetValidationCacheMode::Cleanup;
    let mut cache = VERIFIED_MUTATION_ENTRIES
        .lock()
        .unwrap_or_else(|error| error.into_inner());
    if let Some(existing) = cache.get_mut(&key) {
        existing.has_embedding = has_embedding;
        existing.validated_by_cleanup |= validated_by_cleanup;
        return;
    }
    if cache.len() >= MAX_VERIFIED_MUTATION_ENTRIES {
        cache.pop_first();
    }
    cache.insert(
        key,
        VerifiedMutationEntryRecord {
            has_embedding,
            validated_by_cleanup,
        },
    );
}

pub(super) fn verified_target_segment_key(
    segment: &SearchOutOfCoreSegmentReader,
    seg_manifest: &super::SearchOutOfCoreSegmentManifest,
    max_artifact_read_bytes: u64,
) -> Option<VerifiedTargetSegmentKey> {
    if segment.payload_length > max_artifact_read_bytes {
        return None;
    }
    let payload_ref = seg_manifest.objects.payload.reference();
    let vector_ref = seg_manifest.objects.vector.reference();
    let lexical_payload_ref = seg_manifest.objects.lexical_payload.reference();
    if !hawdb_storage::immutable_object::verified_file_unchanged(payload_ref, &segment.payload)
        || !hawdb_storage::immutable_object::verified_file_unchanged(
            vector_ref,
            &segment.vector_payload,
        )
        || !hawdb_storage::immutable_object::verified_file_unchanged(
            lexical_payload_ref,
            segment.lexical_projection.artifact_file(),
        )
    {
        return None;
    }
    Some(VerifiedTargetSegmentKey {
        segment_id: segment.content_segment_id,
        descriptor: seg_manifest.objects.descriptor.reference(),
        payload: payload_ref,
        lexical_manifest: seg_manifest.objects.lexical_manifest.reference(),
        lexical_payload: lexical_payload_ref,
        vector_payload: vector_ref,
    })
}

pub(super) fn known_verified_mutation_targets(key: &VerifiedMutationTargetsKey) -> Option<usize> {
    VERIFIED_MUTATION_TARGETS
        .lock()
        .unwrap_or_else(|error| error.into_inner())
        .get(key)
        .copied()
}

pub(super) fn remember_verified_mutation_targets(
    key: VerifiedMutationTargetsKey,
    vector_retraction_count: usize,
) {
    let mut cache = VERIFIED_MUTATION_TARGETS
        .lock()
        .unwrap_or_else(|error| error.into_inner());
    if !cache.contains_key(&key) && cache.len() >= MAX_VERIFIED_MUTATION_TARGETS {
        cache.pop_first();
    }
    cache.insert(key, vector_retraction_count);
}

/// Builds a verified target-validation key only when the run's held file and
/// every target segment's held content/lexical/vector files are still verified
/// unmodified inodes matching their cryptographic manifest `ObjectReference`s.
pub(super) fn build_verified_targets_key(
    run: &SearchMutationRun,
    run_manifest: &SearchOutOfCoreMutationRunManifest,
    segments: &[SearchOutOfCoreSegmentReader],
    segment_manifests: &[super::SearchOutOfCoreSegmentManifest],
    analyzer_digest: u64,
    source_policy: crate::SearchLexicalSourcePolicy,
    max_artifact_read_bytes: u64,
) -> Option<VerifiedMutationTargetsKey> {
    build_verified_targets_key_with(
        run,
        run_manifest,
        analyzer_digest,
        source_policy,
        |target_segment_id| {
            let (segment, seg_manifest) = segments
                .iter()
                .zip(segment_manifests)
                .find(|(segment, _)| segment.content_segment_id == target_segment_id)?;
            verified_target_segment_key(segment, seg_manifest, max_artifact_read_bytes)
        },
    )
}

/// Like [`build_verified_targets_key`] using precomputed per-segment verification
/// keys so streaming closure checks need not keep every segment reader alive.
pub(super) fn build_verified_targets_key_with(
    run: &SearchMutationRun,
    run_manifest: &SearchOutOfCoreMutationRunManifest,
    analyzer_digest: u64,
    source_policy: crate::SearchLexicalSourcePolicy,
    mut lookup_segment_key: impl FnMut(u64) -> Option<VerifiedTargetSegmentKey>,
) -> Option<VerifiedMutationTargetsKey> {
    let run_ref = run_manifest.object.reference();
    let run_file = run.artifact_file()?;
    if !hawdb_storage::immutable_object::verified_file_unchanged(run_ref, run_file) {
        return None;
    }
    let mut targets = std::collections::BTreeSet::new();
    for entry in run.entries() {
        targets.insert(lookup_segment_key(entry.target_segment_id)?);
    }
    Some(VerifiedMutationTargetsKey {
        run: run_ref,
        analyzer_digest,
        max_document_source_bytes: source_policy.max_document_source_bytes().get(),
        max_document_tokens: source_policy.max_document_tokens().get(),
        targets: targets.into_iter().collect(),
    })
}

/// One target-bound predicate shared by every read path of a validated closure.
/// Runs are ordered by document ID; the segment match must remain separate so
/// an old version's retraction cannot hide a replacement with the same ID.
#[derive(Debug, Default)]
pub(super) struct MutationVisibility {
    runs: Vec<SearchMutationRun>,
}

impl MutationVisibility {
    pub(super) fn publication_budget(
        &self,
        limit: u64,
        content_segments: usize,
        append_run: bool,
    ) -> Result<MutationRunBudget> {
        let runs = self
            .runs
            .len()
            .checked_add(usize::from(append_run))
            .ok_or_else(size_overflow)?;
        let mut budget = MutationRunBudget::new(limit, runs, content_segments)?;
        for run in &self.runs {
            budget.check(run.open_working_bytes())?;
            budget.retain(add(
                add(
                    run.retained_capacity()?,
                    (std::mem::size_of::<terms::TermFile>() + 2 * std::mem::size_of::<usize>())
                        as u64,
                )?,
                multiply(
                    run.entries().len() as u64,
                    crate::build_memory::SET_ENTRY_BYTES,
                )?,
            )?)?;
        }
        Ok(budget)
    }

    pub(super) fn from_validated_runs(runs: Vec<SearchMutationRun>) -> Self {
        Self { runs }
    }

    pub(super) fn is_empty(&self) -> bool {
        self.runs.is_empty()
    }

    pub(super) fn has_target_segment(&self, segment_id: u64) -> bool {
        self.retractions()
            .any(|entry| entry.target_segment_id == segment_id)
    }

    pub(super) fn is_visible(&self, segment_id: u64, document_id: &str) -> bool {
        !self.runs.iter().any(|run| {
            let entries = run.entries();
            let Ok(mut index) =
                entries.binary_search_by(|entry| entry.document_id.as_str().cmp(document_id))
            else {
                return false;
            };
            while index > 0 && entries[index - 1].document_id == document_id {
                index -= 1;
            }
            entries[index..]
                .iter()
                .take_while(|entry| entry.document_id == document_id)
                .any(|entry| entry.target_segment_id == segment_id)
        })
    }

    pub(super) fn retractions(&self) -> impl Iterator<Item = &SearchMutationRunEntry> {
        self.runs.iter().flat_map(SearchMutationRun::entries)
    }

    pub(super) fn vector_retraction_count(&self, index: usize) -> Option<usize> {
        self.runs
            .get(index)?
            .0
            .vector_retraction_count
            .get()
            .copied()
    }

    pub(super) fn run(&self, index: usize) -> Option<&SearchMutationRun> {
        self.runs.get(index)
    }

    #[cfg(feature = "vector-search")]
    pub(super) fn total_vector_retractions(&self) -> Option<usize> {
        self.runs.iter().try_fold(0usize, |total, run| {
            total.checked_add(*run.0.vector_retraction_count.get()?)
        })
    }

    pub(super) fn visible_count(
        &self,
        content_segment_id: u64,
        segment: &super::SearchSegmentDescriptorEntry,
    ) -> Result<usize> {
        let hidden = self
            .retractions()
            .filter(|entry| {
                entry.target_segment_id == content_segment_id
                    && entry.document_id >= segment.first_document_id
                    && entry.document_id <= segment.last_document_id
            })
            .count();
        segment
            .document_count
            .checked_sub(hidden)
            .ok_or_else(|| HawDBError::Storage("search mutation visibility count underflow".into()))
    }
}

impl SearchMutationRunBody {
    fn retained_capacity(&self) -> Result<u64> {
        let mut bytes = add(
            self.format.capacity() as u64,
            multiply(
                self.entries.capacity() as u64,
                std::mem::size_of::<SearchMutationRunEntry>(),
            )?,
        )?;
        for entry in &self.entries {
            bytes = add(bytes, entry.document_id.capacity() as u64)?;
            bytes = add(bytes, entry.retraction.unique_terms.retained_bytes()?)?;
        }
        Ok(bytes)
    }

    #[cfg(test)]
    pub(super) fn new(
        generation: u64,
        analyzer_digest: u64,
        entries: Vec<SearchMutationRunEntry>,
    ) -> Result<Self> {
        let body = Self {
            format: MUTATION_RUN_FORMAT.to_string(),
            generation,
            analyzer_digest,
            entries,
        };
        body.validate()?;
        Ok(body)
    }

    #[cfg(test)]
    pub(super) fn encode(&self) -> Result<Vec<u8>> {
        self.validate()?;
        let body = serde_json::to_vec(self).map_err(|error| {
            HawDBError::or_stop(&error, || {
                HawDBError::Storage(format!("failed to encode search mutation run: {error}"))
            })
        })?;
        serde_json::to_vec(&SearchMutationRunEnvelope {
            body: self.clone(),
            checksum: checksum_bytes(&body),
        })
        .map_err(|error| {
            HawDBError::or_stop(&error, || {
                HawDBError::Storage(format!(
                    "failed to encode search mutation-run envelope: {error}"
                ))
            })
        })
    }

    fn validate(&self) -> Result<()> {
        self.validate_with_query_context(None)
    }

    fn validate_with_query_context(
        &self,
        context: Option<crate::lexical_projection::QueryContext<'_>>,
    ) -> Result<()> {
        context.map_or(Ok(()), |context| context.checkpoint())?;
        if self.format != MUTATION_RUN_FORMAT || self.generation == 0 || self.entries.is_empty() {
            return Err(HawDBError::Storage(
                "search mutation-run header or entries are invalid".to_string(),
            ));
        }
        let mut previous_key: Option<(&str, u64)> = None;
        for entry in &self.entries {
            context.map_or(Ok(()), |context| context.checkpoint())?;
            let key = (entry.document_id.as_str(), entry.target_segment_id);
            if entry.document_id.is_empty() || previous_key.is_some_and(|previous| previous >= key)
            {
                return Err(HawDBError::Storage(
                    "search mutation-run entries are not ordered by document and target segment"
                        .to_string(),
                ));
            }
            entry
                .retraction
                .unique_terms
                .validate_with_query_context(context)?;
            previous_key = Some(key);
        }
        Ok(())
    }
}

impl SearchMutationRun {
    pub(super) fn open_pooled(
        root: &Path,
        manifest: &SearchOutOfCoreMutationRunManifest,
        max_bytes: u64,
        expected_analyzer_digest: u64,
        budget: &mut MutationRunBudget,
        fd_pool: Option<(
            &hawdb_storage::file_io::ReadOnlyFilePool,
            Option<hawdb_storage::file_io::PooledEvictionPinFactory>,
        )>,
    ) -> Result<Self> {
        if manifest.len > max_bytes {
            return Err(HawDBError::Storage(
                "search mutation-run artifact exceeds the configured read budget".to_string(),
            ));
        }
        budget.check(8192)?;
        let path = root.join(&manifest.file);
        let file = match fd_pool {
            Some((pool, pin_factory)) => {
                hawdb_storage::file_io::File::open_pooled_read_only_with_pin(
                    pool,
                    &path,
                    manifest.len,
                    pin_factory,
                )
                .map_err(|error| {
                    if error.kind() == std::io::ErrorKind::InvalidData {
                        HawDBError::Storage(
                            "search mutation-run artifact length or checksum mismatch".to_string(),
                        )
                    } else {
                        HawDBError::from(error)
                    }
                })?
            }
            None => hawdb_storage::file_io::File::open(path)?,
        };
        Self::open_ordinary_file(file, manifest, max_bytes, expected_analyzer_digest, budget)
    }

    pub(super) fn retain_reused_in_budget(
        &self,
        manifest: &SearchOutOfCoreMutationRunManifest,
        budget: &mut MutationRunBudget,
    ) -> Result<()> {
        budget.check(self.open_working_bytes())?;
        let target_index_bytes = multiply(
            manifest.entry_count as u64,
            crate::build_memory::SET_ENTRY_BYTES,
        )?;
        let retained = add(
            self.retained_capacity()?,
            (std::mem::size_of::<terms::TermFile>() + 2 * std::mem::size_of::<usize>()) as u64,
        )?;
        budget.retain(add(retained, target_index_bytes)?)
    }

    #[cfg(test)]
    pub(super) fn open(
        root: &Path,
        manifest: &SearchOutOfCoreMutationRunManifest,
        max_bytes: u64,
        expected_analyzer_digest: u64,
        budget: &mut MutationRunBudget,
    ) -> Result<Self> {
        Self::open_with_read_admission(
            root,
            manifest,
            max_bytes,
            expected_analyzer_digest,
            budget,
            None,
            max_bytes,
        )
    }

    pub(super) fn open_for_capture(
        root: &Path,
        manifest: &SearchOutOfCoreMutationRunManifest,
        max_bytes: u64,
        expected_analyzer_digest: u64,
        budget: &mut MutationRunBudget,
        capture: &super::root_registry::PendingCapture<'_, '_>,
        maximum_artifact_bytes: u64,
    ) -> Result<Self> {
        let key = super::artifact_key::ArtifactKey::from_file_name(&manifest.file)
            .filter(|key| matches!(key, super::artifact_key::ArtifactKey::MutationRun(_)))
            .ok_or_else(|| {
                HawDBError::StorageIntegrity("invalid mutation-run artifact key".into())
            })?;
        Self::open_admitted(
            reader_admission::OpenContext {
                captured_file: Some(
                    capture.open_artifact(&manifest.file, manifest.object.reference())?,
                ),
                source_pin: Some(capture.pin(key)?),
                root,
                admission: capture.admission(),
                maximum_encoded_bytes: max_bytes,
                maximum_artifact_bytes,
                analyzer_digest: expected_analyzer_digest,
                budget,
            },
            manifest,
        )
    }

    pub(super) fn open_for_cleanup(
        root: &Path,
        manifest: &SearchOutOfCoreMutationRunManifest,
        budget: &mut MutationRunBudget,
        source: &super::captured_cleanup::Source<'_>,
        admission: &crate::build_memory::read::ReadAdmission<'_>,
        limits: (u64, u64),
        analyzer_digest: u64,
    ) -> Result<Self> {
        Self::open_admitted(
            reader_admission::OpenContext {
                captured_file: Some(source.open_admitted(
                    &manifest.file,
                    manifest.object,
                    admission,
                )?),
                source_pin: None,
                root,
                admission,
                maximum_encoded_bytes: limits.0,
                maximum_artifact_bytes: limits.1,
                analyzer_digest,
                budget,
            },
            manifest,
        )
    }

    pub(super) fn open_with_read_admission(
        root: &Path,
        manifest: &SearchOutOfCoreMutationRunManifest,
        max_bytes: u64,
        expected_analyzer_digest: u64,
        budget: &mut MutationRunBudget,
        admission: Option<&crate::build_memory::read::ReadAdmission<'_>>,
        maximum_artifact_bytes: u64,
    ) -> Result<Self> {
        if let Some(admission) = admission {
            return Self::open_admitted(
                reader_admission::OpenContext {
                    captured_file: None,
                    source_pin: None,
                    root,
                    admission,
                    maximum_encoded_bytes: max_bytes,
                    maximum_artifact_bytes,
                    analyzer_digest: expected_analyzer_digest,
                    budget,
                },
                manifest,
            );
        }
        if manifest.len > max_bytes {
            return Err(HawDBError::Storage(
                "search mutation-run artifact exceeds the configured read budget".to_string(),
            ));
        }
        budget.check(8192)?;
        let file = hawdb_storage::file_io::File::open(root.join(&manifest.file))?;
        Self::open_ordinary_file(file, manifest, max_bytes, expected_analyzer_digest, budget)
    }

    pub(super) fn open_ordinary_file(
        file: hawdb_storage::file_io::File,
        manifest: &SearchOutOfCoreMutationRunManifest,
        max_bytes: u64,
        expected_analyzer_digest: u64,
        budget: &mut MutationRunBudget,
    ) -> Result<Self> {
        if manifest.len > max_bytes {
            return Err(HawDBError::Execution(
                "captured mutation exceeds read ceiling".into(),
            ));
        }
        budget.check(8192)?;
        let scalar = streaming::preflight(&file, manifest)?;
        let working_bytes = streaming::working_bytes(manifest.entry_count, scalar)?;
        budget.check(working_bytes)?;
        let file = terms::TermFile::new(file, None)?;
        let envelope = streaming::decode(file, manifest, scalar)?;
        let target_index_bytes = multiply(
            manifest.entry_count as u64,
            crate::build_memory::SET_ENTRY_BYTES,
        )?;
        if crate::build_control::json::checksum_with_context(&envelope.body, None)?
            != envelope.checksum
        {
            return Err(HawDBError::Storage(
                "search mutation-run envelope checksum mismatch".to_string(),
            ));
        }
        envelope.body.validate()?;
        if envelope.body.generation != manifest.generation
            || envelope.body.analyzer_digest != manifest.analyzer_digest
            || envelope.body.entries.len() != manifest.entry_count
        {
            return Err(HawDBError::Storage(
                "search mutation-run metadata does not match its manifest reference".to_string(),
            ));
        }
        if envelope.body.analyzer_digest != expected_analyzer_digest {
            return Err(HawDBError::Storage(
                "search mutation-run analyzer identity does not match the active reader"
                    .to_string(),
            ));
        }
        let retained = add(
            envelope.body.retained_capacity()?,
            (std::mem::size_of::<terms::TermFile>() + 2 * std::mem::size_of::<usize>()) as u64,
        )?;
        budget.retain(add(retained, target_index_bytes)?)?;
        Ok(Self::from_contents(SearchMutationRunContents {
            body: envelope.body,
            vector_retraction_count: OnceLock::new(),
            open_working_bytes: working_bytes,
            _reader_memory: None,
        }))
    }

    pub(super) fn entries(&self) -> &[SearchMutationRunEntry] {
        &self.0.body.entries
    }

    pub(super) fn record_vector_retraction_count(&self, count: usize) -> Result<()> {
        if *self.0.vector_retraction_count.get_or_init(|| count) != count {
            return Err(HawDBError::StorageIntegrity(
                "validated vector retraction count changed".into(),
            ));
        }
        Ok(())
    }
}

#[derive(Debug, Clone, Copy)]
pub(super) struct RebasedRunInspection {
    pub(super) targets_selected: bool,
    pub(super) open_working_bytes: u64,
    pub(super) retained_bytes: u64,
}

pub(super) fn inspect_rebased_run(
    root: &Path,
    manifest: &SearchOutOfCoreMutationRunManifest,
    selected_segment_ids: &BTreeSet<u64>,
    memory: &crate::build_memory::BuildMemory,
    task: &hawdb_core::RuntimeTaskContext,
) -> Result<RebasedRunInspection> {
    let io = super::generation_writer::io::GenerationIo::new(memory, task);
    let path = io.path(root, Path::new(&manifest.file))?;
    let file = io.native(&[&path], || hawdb_storage::file_io::File::open(&path))??;
    let scalar = streaming::preflight(&file, manifest)?;
    let open_working_bytes = streaming::working_bytes(manifest.entry_count, scalar)?;
    let working_bytes = usize::try_from(open_working_bytes.max(8192))
        .map_err(|_| HawDBError::Storage("search mutation-run budget exceeds usize".into()))?;
    let _lease = memory.spool.reserve(working_bytes)?;
    let file = terms::TermFile::new(file, Some(memory))?;
    let envelope = streaming::decode(file, manifest, scalar)?;
    if crate::build_control::json::checksum_with_context(&envelope.body, Some(task))?
        != envelope.checksum
    {
        return Err(HawDBError::Storage(
            "search mutation-run envelope checksum mismatch".to_string(),
        ));
    }
    let targets_selected = !selected_segment_ids.is_empty()
        && envelope
            .body
            .entries
            .iter()
            .any(|entry| selected_segment_ids.contains(&entry.target_segment_id));
    let retained_bytes = add(
        add(
            envelope.body.retained_capacity()?,
            (std::mem::size_of::<terms::TermFile>() + 2 * std::mem::size_of::<usize>()) as u64,
        )?,
        multiply(
            envelope.body.entries.len() as u64,
            crate::build_memory::SET_ENTRY_BYTES,
        )?,
    )?;
    Ok(RebasedRunInspection {
        targets_selected,
        open_working_bytes,
        retained_bytes,
    })
}

pub(super) fn validate_closure(
    manifest: &SearchOutOfCoreManifestBody,
    runs: &[SearchMutationRun],
) -> Result<()> {
    validate_closure_with_context(manifest, runs, None)
}

pub(super) fn validate_closure_with_context(
    manifest: &SearchOutOfCoreManifestBody,
    runs: &[SearchMutationRun],
    task: Option<&hawdb_core::RuntimeTaskContext>,
) -> Result<()> {
    let checkpoint = || task.map_or(Ok(()), crate::build_control::checkpoint);
    checkpoint()?;
    if runs.len() != manifest.mutation_runs.len() {
        return Err(HawDBError::Storage(
            "search mutation-run closure does not match the active manifest".to_string(),
        ));
    }
    // Existing content-only manifests retain their historical validation path.
    // The exact reconstruction becomes mandatory when retractions make the
    // top-level identity depend on artifacts outside the content segments.
    if runs.is_empty() {
        return Ok(());
    }
    let mut active_segments = BTreeSet::new();
    for segment in &manifest.segments {
        checkpoint()?;
        active_segments.insert(segment.segment_id);
    }
    let mut visible_document_count =
        manifest
            .segments
            .iter()
            .try_fold(0usize, |total, segment| {
                checkpoint()?;
                total.checked_add(segment.document_count).ok_or_else(|| {
                    HawDBError::Storage("search mutation-run document count overflows".to_string())
                })
            })?;
    let mut visible_documents_digest = manifest.segments.iter().fold(0u64, |digest, segment| {
        crate::lexical_projection::DocumentsDigest::combine(digest, segment.documents_digest)
    });
    let mut retracted_targets = BTreeSet::new();
    for run in runs {
        for entry in run.entries() {
            checkpoint()?;
            if !active_segments.contains(&entry.target_segment_id) {
                return Err(HawDBError::Storage(
                    "search mutation-run targets a segment outside the active manifest".to_string(),
                ));
            }
            if !retracted_targets.insert((entry.target_segment_id, entry.document_id.as_str())) {
                return Err(HawDBError::Storage(
                    "search mutation-run retracts the same segment document more than once"
                        .to_string(),
                ));
            }
            visible_document_count = visible_document_count.checked_sub(1).ok_or_else(|| {
                HawDBError::Storage(
                    "search mutation-run retractions exceed the active content count".to_string(),
                )
            })?;
            visible_documents_digest = crate::lexical_projection::DocumentsDigest::replace(
                visible_documents_digest,
                entry.retraction.documents_digest,
                0,
            );
        }
    }
    if visible_document_count != manifest.document_count
        || visible_documents_digest != manifest.documents_digest
    {
        return Err(HawDBError::Storage(
            "search mutation-run retractions do not match the active manifest identity".to_string(),
        ));
    }
    Ok(())
}

/// Verify each retraction against the immutable version it claims to remove.
/// Checksums and aggregate identity alone cannot prove that a target exists or
/// that its term/length contribution is exact. Stage one version at a time and
/// compare spillable contributions without retaining a complete body or term set.
pub(super) struct TargetValidationContext<'a, 'execution> {
    pub(super) admission: Option<(
        &'a crate::build_memory::read::ReadAdmission<'execution>,
        u64,
    )>,
    pub(super) source: Option<&'a super::captured_cleanup::Source<'a>>,
    pub(super) capture: Option<&'a super::root_registry::PendingCapture<'a, 'execution>>,
    pub(super) active_manifest: Option<&'a super::SearchOutOfCoreManifestBody>,
    pub(super) segment_manifests: Option<&'a [super::SearchOutOfCoreSegmentManifest]>,
    pub(super) cache_mode: TargetValidationCacheMode,
}

pub(super) type SegmentOpener<'a> = Box<
    dyn FnMut(&super::SearchOutOfCoreSegmentManifest) -> Result<SearchOutOfCoreSegmentReader> + 'a,
>;

/// Supplies target segments to [`validate_targets_with_source`], either
/// from an already-loaded slice or by opening at most one segment on demand so
/// cleanup verification keeps `O(1)` segment memory.
pub(super) enum SegmentTargetSource<'a> {
    Loaded(&'a [SearchOutOfCoreSegmentReader]),
    Streaming {
        segments: &'a [super::SearchOutOfCoreSegmentManifest],
        open_segment: SegmentOpener<'a>,
    },
}

pub(super) fn validate_targets_with_admission<'a>(
    root: &Path,
    segments: &[SearchOutOfCoreSegmentReader],
    runs: impl Iterator<Item = &'a SearchMutationRun>,
    config: &SearchOutOfCoreConfig,
    analyzer: &SearchAnalyzerLexicon,
    source_policy: crate::SearchLexicalSourcePolicy,
    context: TargetValidationContext<'_, '_>,
) -> Result<()> {
    validate_targets_with_source(
        root,
        SegmentTargetSource::Loaded(segments),
        runs,
        config,
        analyzer,
        source_policy,
        context,
    )
}

pub(super) fn validate_targets_with_source<'a>(
    root: &Path,
    mut target_source: SegmentTargetSource<'_>,
    runs: impl Iterator<Item = &'a SearchMutationRun>,
    config: &SearchOutOfCoreConfig,
    analyzer: &SearchAnalyzerLexicon,
    source_policy: crate::SearchLexicalSourcePolicy,
    context: TargetValidationContext<'_, '_>,
) -> Result<()> {
    let TargetValidationContext {
        admission,
        source: cleanup_source,
        capture,
        active_manifest,
        segment_manifests,
        cache_mode,
    } = context;
    #[cfg(not(feature = "vector-search"))]
    let _ = active_manifest;
    let mut runs = runs.peekable();
    if runs.peek().is_none() {
        return Ok(());
    }
    if let Some(capture) = capture
        && admission.is_none_or(|(admission, _)| !std::ptr::eq(admission, capture.admission()))
    {
        return Err(HawDBError::Execution(
            "mutation validation admission differs from its capture".into(),
        ));
    }
    if admission.is_none() && runs.peek().is_some_and(|run| run.has_reader_memory()) {
        return Err(HawDBError::Execution(
            "admitted mutation validation requires borrowed execution".into(),
        ));
    }
    let legacy;
    let (memory, task) = match admission {
        Some((admission, _)) => (admission.memory, admission.task),
        None => {
            let task = hawdb_core::RuntimeTaskContext::default().with_memory_reservation(
                hawdb_core::RuntimeMemoryReservation::new(
                    config.max_reanalysis_working_bytes.get(),
                    0,
                ),
            );
            let memory = crate::build_memory::BuildMemory::new(&task)?;
            legacy = (memory, task);
            (&legacy.0, &legacy.1)
        }
    };
    let query = admission.map(|(admission, _)| {
        crate::lexical_projection::QueryContext::from_read_admission(admission)
    });
    crate::build_control::checkpoint(task)?;
    let mut stage_state: Option<(
        super::generation_writer::StageDirectory,
        crate::build_memory::path::OwnedPath,
        Option<hawdb_storage::file_io::File>,
    )> = None;
    let max_read_bytes = admission.map_or(u64::MAX, |(_, maximum)| maximum);
    #[cfg(feature = "vector-search")]
    let mut external_projections: std::collections::BTreeMap<
        usize,
        super::SegmentVectorProjection,
    > = std::collections::BTreeMap::new();
    let mut cached_streaming: Option<(usize, SearchOutOfCoreSegmentReader)> = None;
    for run in runs {
        let mut vector_retractions = 0usize;
        let run_analyzer_digest = run.0.body.analyzer_digest;
        for entry in run.entries() {
            crate::build_control::checkpoint(task)?;
            let missing = || {
                HawDBError::Storage(
                    "search mutation-run target document is absent from its content segment".into(),
                )
            };
            let (seg_index, artifact) = match &mut target_source {
                SegmentTargetSource::Loaded(segments) => segments
                    .iter()
                    .enumerate()
                    .find(|(_, segment)| segment.content_segment_id == entry.target_segment_id)
                    .ok_or_else(missing)?,
                SegmentTargetSource::Streaming {
                    segments,
                    open_segment,
                } => {
                    let (seg_index, seg_manifest) = segments
                        .iter()
                        .enumerate()
                        .find(|(_, segment)| segment.segment_id == entry.target_segment_id)
                        .ok_or_else(missing)?;
                    if cached_streaming
                        .as_ref()
                        .is_none_or(|(cached_index, _)| *cached_index != seg_index)
                    {
                        // Drop the previous segment reader (and any external vector
                        // projection) before opening the next one so validation keeps
                        // O(1)-segment peak blocking memory.
                        drop(cached_streaming.take());
                        #[cfg(feature = "vector-search")]
                        external_projections.clear();
                        let opened = open_segment(seg_manifest)?;
                        cached_streaming = Some((seg_index, opened));
                    }
                    let (_, artifact) = cached_streaming.as_ref().expect("cached above");
                    (seg_index, artifact)
                }
            };
            let id = entry.document_id.as_str();
            let position = artifact
                .descriptor
                .segments
                .binary_search_by(|segment| {
                    if segment.last_document_id.as_str() < id {
                        std::cmp::Ordering::Less
                    } else if segment.first_document_id.as_str() > id {
                        std::cmp::Ordering::Greater
                    } else {
                        std::cmp::Ordering::Equal
                    }
                })
                .map_err(|_| missing())?;
            let verified_entry_key = if cache_mode != TargetValidationCacheMode::Disabled
                && let Some(seg_manifests) = segment_manifests
                && let Some(target_key) =
                    verified_target_segment_key(artifact, &seg_manifests[seg_index], max_read_bytes)
            {
                let mut hash_terms = entry
                    .retraction
                    .unique_terms
                    .cursor_with_query_context(query)?;
                let mut hasher = hawdb_integrity::IntegrityHasher::new();
                while let Some(term) = hash_terms.next()? {
                    hasher.update(&(term.len() as u64).to_le_bytes());
                    hasher.update(term.as_bytes());
                }
                let terms_sha256 = *hasher.finish().sha256.as_bytes();
                let key = VerifiedMutationEntryKey {
                    target: target_key,
                    analyzer_digest: run_analyzer_digest,
                    max_document_source_bytes: source_policy.max_document_source_bytes().get(),
                    max_document_tokens: source_policy.max_document_tokens().get(),
                    document_id: entry.document_id.clone(),
                    documents_digest: entry.retraction.documents_digest,
                    lexical_document_len: entry.retraction.lexical_document_len,
                    terms_sha256,
                };
                if let Some(has_embedding) = known_verified_mutation_entry(&key, cache_mode) {
                    vector_retractions = vector_retractions
                        .checked_add(usize::from(has_embedding))
                        .ok_or_else(size_overflow)?;
                    continue;
                }
                Some(key)
            } else {
                None
            };
            let mut terms = entry
                .retraction
                .unique_terms
                .cursor_with_query_context(query)?;
            if !artifact
                .lexical_projection
                .probe_document_id_with_admission(id, admission)?
                .present
            {
                return Err(missing());
            }
            if stage_state.is_none() {
                let mut stage = match cleanup_source {
                    Some(source) => source.validation_stage(
                        root,
                        memory,
                        task,
                        admission.map(|(admission, _)| admission),
                    )?,
                    None => match capture {
                        Some(capture) => capture.validation_stage(root)?,
                        None => {
                            super::generation_writer::StageDirectory::create(root, memory, task)?
                        }
                    },
                };
                stage.reserve_disk(
                    config
                        .max_uncompressed_segment_bytes
                        .get()
                        .checked_add(config.max_reanalysis_spill_bytes.get())
                        .ok_or_else(size_overflow)?,
                );
                let path = crate::build_memory::path::OwnedPath::join(
                    &stage.path,
                    Path::new("validate-target.body"),
                    memory,
                    task,
                )?;
                let captured_body = if let Some(directory) = stage.scratch_directory() {
                    let _io = admission
                        .map(|(admission, _)| admission.io())
                        .transpose()
                        .map_err(HawDBError::from_execution_error)?;
                    Some(directory.create(&path)?)
                } else {
                    None
                };
                stage_state = Some((stage, path, captured_body));
            }
            let (stage, path, captured_body) = stage_state.as_mut().expect("initialized above");
            let file = {
                let _io = admission
                    .map(|(admission, _)| admission.io())
                    .transpose()
                    .map_err(HawDBError::from_execution_error)?;
                if let Some(body) = captured_body {
                    use std::io::{Seek, SeekFrom};
                    body.set_len(0)?;
                    body.seek(SeekFrom::Start(0))?;
                    body.try_clone()?
                } else {
                    hawdb_storage::file_io::OpenOptions::new()
                        .read(true)
                        .write(true)
                        .create(true)
                        .truncate(true)
                        .open(&**path)?
                }
            };
            let limits = (
                config.max_uncompressed_segment_bytes.get(),
                config.max_document_header_bytes.get(),
            );
            #[cfg(feature = "vector-search")]
            let external_projection = {
                if artifact.vector_storage.is_deduplicated()
                    && artifact.rabitq_projection.is_none()
                    && let (Some(active_manifest), Some(seg_manifests)) =
                        (active_manifest, segment_manifests)
                    && seg_manifests[seg_index].diskann_source_digest.is_some()
                    && !external_projections.contains_key(&seg_index)
                    && let Some(opened) = super::open_segment_vector_projection(
                        root,
                        capture,
                        cleanup_source,
                        active_manifest,
                        &seg_manifests[seg_index],
                        config.max_vector_search_working_bytes.get(),
                        admission.map(|(admission, _)| admission),
                        max_read_bytes,
                        false,
                    )?
                {
                    external_projections.insert(seg_index, opened);
                }
                external_projections.get(&seg_index)
            };
            #[cfg(not(feature = "vector-search"))]
            let external_projection: Option<&super::SegmentVectorProjection> = None;
            let target = super::hydration::source::CaptureTarget {
                artifact,
                segment: &artifact.descriptor.segments[position],
                id,
                output: file,
                limits,
            };
            let source = match admission {
                Some((admission, maximum)) => {
                    super::hydration::source::Source::capture_with_read_admission_and_external(
                        target,
                        admission,
                        maximum,
                        external_projection,
                    )?
                }
                None => super::hydration::source::Source::capture_with_external(
                    target,
                    memory,
                    task,
                    external_projection,
                )?,
            };
            let length = artifact.lexical_projection.source_retraction(
                &source,
                analyzer,
                crate::lexical_projection::retraction::RetractionContext {
                    root: &stage.path,
                    scratch: stage.scratch_directory(),
                    memory,
                    task,
                    needs_chinese: source.needs_chinese,
                    source_policy,
                },
                |term| {
                    if terms.next()?.as_deref() != Some(&term) {
                        return Err(HawDBError::Storage(
                            "search mutation-run retraction does not match its target document"
                                .into(),
                        ));
                    }
                    Ok(())
                },
            )?;
            if terms.next()?.is_some()
                || length != entry.retraction.lexical_document_len
                || source.documents_digest()? != entry.retraction.documents_digest
            {
                return Err(HawDBError::Storage(
                    "search mutation-run retraction does not match its target document".into(),
                ));
            }
            let has_embedding = if source.header.embedding.is_some() {
                true
            } else if artifact.vector_quantization.drops_raw_vectors() {
                let (vec_index, _) = artifact.open_external_vector_index(
                    &artifact.descriptor.segments[position],
                    artifact.embedding_dimension,
                    memory,
                    task,
                )?;
                vec_index.lookup_ordinal(id)?.is_some()
            } else {
                false
            };
            if let Some(key) = verified_entry_key {
                remember_verified_mutation_entry(key, has_embedding, cache_mode);
            }
            vector_retractions = vector_retractions
                .checked_add(usize::from(has_embedding))
                .ok_or_else(size_overflow)?;
        }
        run.record_vector_retraction_count(vector_retractions)?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::test_allocation as allocation;

    #[test]
    fn empty_retractions_obey_the_shared_term_file_quota() {
        let root = crate::out_of_core::tests::test_dir("empty_retraction_quota");
        std::fs::create_dir_all(&root).unwrap();
        let memory = crate::build_memory::BuildMemory::new(&Default::default()).unwrap();
        let file = terms::TermFile::new(
            hawdb_storage::file_io::OpenOptions::new()
                .read(true)
                .write(true)
                .create_new(true)
                .open(root.join("terms.json"))
                .unwrap(),
            Some(&memory),
        )
        .unwrap();
        assert!(terms::Writer::new(file.clone(), &memory, 1).is_err());
        assert_eq!(file.file.metadata().unwrap().len(), 0);
        let empty = terms::Writer::new(file.clone(), &memory, 2)
            .unwrap()
            .finish()
            .unwrap();
        assert_eq!(empty.len(), 0);
        empty.validate_with_query_context(None).unwrap();
        assert!(terms::Writer::new(file.clone(), &memory, 3).is_err());
        assert_eq!(file.file.metadata().unwrap().len(), 2);
        drop(empty);
        drop(file);
        std::fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn streamed_terms_preserve_escaped_json_and_detect_late_range_corruption() {
        let root = crate::out_of_core::tests::test_dir("mutation_json_ranges");
        std::fs::create_dir_all(&root).unwrap();
        let mut target = entry("memory:escaped");
        target.retraction.unique_terms =
            vec!["graph".to_owned(), "quote\"slash\\\u{96ea}".to_owned()].into();
        let body = SearchMutationRunBody::new(3, 5, vec![target]).unwrap();
        let value: serde_json::Value = serde_json::from_slice(&body.encode().unwrap()).unwrap();
        let text = serde_json::to_string_pretty(&value)
            .unwrap()
            .replace("\"graph\"", "\"gr\\u0061ph\"");
        let path = root.join(artifact_file(3));
        std::fs::write(&path, text.as_bytes()).unwrap();
        let manifest = SearchOutOfCoreMutationRunManifest {
            object: crate::out_of_core::ArtifactObject::for_bytes(text.as_bytes()),
            generation: 3,
            file: artifact_file(3),
            len: text.len() as u64,
            checksum: checksum_bytes(text.as_bytes()),
            entry_count: 1,
            analyzer_digest: 5,
        };
        let mut budget = MutationRunBudget::new(64 * 1024, 1, 1).unwrap();
        let run = SearchMutationRun::open(&root, &manifest, u64::MAX, 5, &mut budget).unwrap();
        assert_eq!(run.0.body, body);
        // Alter a syntactically valid term after open without changing its size.
        let changed = text.replace("gr\\u0061ph", "gr\\u0061px");
        assert_ne!(changed, text);
        std::fs::write(&path, changed).unwrap();
        let error = run.entries()[0]
            .retraction
            .unique_terms
            .visit_with_query_context(None, |_| Ok(()))
            .unwrap_err();
        assert!(
            error.to_string().contains("range checksum mismatch"),
            "{error}"
        );
        drop(run);
        std::fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn mutation_decode_preflight_covers_scalar_terms_and_escaped_strings() {
        let _serial = allocation::serial();
        for count in [0, 1, 8, 512, 16_385] {
            let mut target = entry("memory:allocation");
            target.retraction.unique_terms = (0..count)
                .map(|index| format!("t{index:05}\"\\\n雪"))
                .collect();
            let body = SearchMutationRunBody::new(3, 5, vec![target]).unwrap();
            let bytes = body.encode().unwrap();
            let bound = decode_capacity(&bytes).unwrap();
            let (decoded, peak) = allocation::measure(|| {
                serde_json::from_slice::<SearchMutationRunEnvelope>(&bytes).unwrap()
            });
            assert!(
                peak as u64 <= bound,
                "terms={count}, peak={peak}, bound={bound}"
            );
            assert!(decoded.body.retained_capacity().unwrap() <= bound);
            assert_eq!(decoded.body, body);
            drop(decoded);
            assert_eq!(allocation::live(), 0);
        }
        let mut target = entry("memory:long-term");
        target.retraction.unique_terms = vec!["\"\\\n雪".repeat(16_384)].into();
        let bytes = SearchMutationRunBody::new(3, 5, vec![target])
            .unwrap()
            .encode()
            .unwrap();
        let (decoded, peak) = allocation::measure(|| {
            serde_json::from_slice::<SearchMutationRunEnvelope>(&bytes).unwrap()
        });
        assert!(peak as u64 <= decode_capacity(&bytes).unwrap());
        drop(decoded);
        assert_eq!(allocation::live(), 0);
    }

    #[test]
    fn mutation_working_budget_rejects_combined_runs_before_second_decode() {
        let _serial = allocation::serial();
        let mut sequence = 0u64;
        let path = loop {
            let candidate = std::env::temp_dir().join(format!(
                "hawdb-mutation-budget-{}-{sequence}",
                std::process::id()
            ));
            match std::fs::create_dir(&candidate) {
                Ok(()) => break candidate,
                Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => {
                    sequence += 1;
                }
                Err(error) => panic!("create mutation fixture: {error}"),
            }
        };
        // Model the real reader's existing project domain, rather than
        // initializing process-global standalone FD state inside observation.
        let project = hawdb_storage::file_descriptors::ProjectFileDescriptors::acquire_component(
            &path, false,
        )
        .unwrap();
        let mut manifests = Vec::new();
        let mut phases = Vec::new();
        for generation in [3, 4] {
            let mut target = entry(&format!("memory:{generation:03}"));
            target.retraction.unique_terms =
                (0..4096).map(|index| format!("term{index:05}")).collect();
            let bytes = SearchMutationRunBody::new(generation, 5, vec![target])
                .unwrap()
                .encode()
                .unwrap();
            let file = artifact_file(generation);
            std::fs::write(path.join(&file), &bytes).unwrap();
            phases.push(streaming::working_bytes(1, 30).unwrap());
            assert!(*phases.last().unwrap() < bytes.len() as u64);
            manifests.push(SearchOutOfCoreMutationRunManifest {
                object: crate::out_of_core::ArtifactObject::for_bytes(&bytes),
                generation,
                file,
                len: bytes.len() as u64,
                checksum: checksum_bytes(&bytes),
                entry_count: 1,
                analyzer_digest: 5,
            });
        }
        let base = MutationRunBudget::new(u64::MAX, 2, 1).unwrap().retained;
        let first_limit = base + phases[0];
        let mut rejected = MutationRunBudget::new(first_limit - 1, 2, 1).unwrap();
        let (error, rejected_peak) = allocation::measure(|| {
            SearchMutationRun::open(&path, &manifests[0], u64::MAX, 5, &mut rejected).unwrap_err()
        });
        assert!(
            matches!(&error, HawDBError::ResourceBudgetExceeded(cause)
                if cause.resource == hawdb_core::ResourceBudgetKind::MemoryBytes
                    && cause.scope == hawdb_core::ResourceBudgetScope::Operator
                    && cause.owner == "search mutation-run reader"
                    && cause.requested == phases[0]
                    && cause.used == base
                    && cause.budget == first_limit - 1
                    && cause.budget_option == hawdb_core::ResourceBudgetOption::SearchOutOfCoreConfigMaxMutationWorkingBytes),
            "{error:?}"
        );
        assert_eq!(rejected.retained, base);
        drop(error);
        // Rejected decoding scanned fixed blocks without retaining the term array.
        assert!(rejected_peak as u64 <= 2 * manifests[0].len + 8192);
        // Native mutex backing belongs to the project cache on macOS. Close
        // that owner too before asserting complete measured-heap reclamation.
        drop(project);
        assert_eq!(allocation::live(), 0);

        let project = hawdb_storage::file_descriptors::ProjectFileDescriptors::acquire_component(
            &path, false,
        )
        .unwrap();
        let limit = base + phases.iter().copied().max().unwrap();
        let mut budget = MutationRunBudget::new(limit, 2, 1).unwrap();
        let (first, peak) = allocation::measure(|| {
            SearchMutationRun::open(&path, &manifests[0], u64::MAX, 5, &mut budget).unwrap()
        });
        assert!(peak as u64 <= limit);
        let retained = budget.retained;
        let (error, peak) = allocation::measure(|| {
            SearchMutationRun::open(&path, &manifests[1], u64::MAX, 5, &mut budget).unwrap_err()
        });
        assert!(
            matches!(&error, HawDBError::ResourceBudgetExceeded(cause)
                if cause.resource == hawdb_core::ResourceBudgetKind::MemoryBytes
                    && cause.scope == hawdb_core::ResourceBudgetScope::Operator
                    && cause.owner == "search mutation-run reader"
                    && cause.used == retained
                    && cause.budget == limit
                    && cause.budget_option == hawdb_core::ResourceBudgetOption::SearchOutOfCoreConfigMaxMutationWorkingBytes),
            "{error:?}"
        );
        assert!(peak as u64 <= limit);
        assert_eq!(budget.retained, retained);
        drop(error);
        drop(first);
        drop(project);
        assert_eq!(allocation::live(), 0);
        let mut standalone = MutationRunBudget::new(limit, 2, 1).unwrap();
        SearchMutationRun::open(&path, &manifests[1], u64::MAX, 5, &mut standalone).unwrap();
        std::fs::remove_dir_all(path).unwrap();
    }

    fn entry(document_id: &str) -> SearchMutationRunEntry {
        SearchMutationRunEntry {
            document_id: document_id.to_string(),
            target_segment_id: 7,
            operation: SearchMutationOperation::Replace,
            retraction: SearchMutationRetraction {
                documents_digest: 11,
                lexical_document_len: 3,
                unique_terms: vec!["graph".to_string(), "memory".to_string()].into(),
            },
        }
    }

    #[test]
    fn visibility_preserves_latest_version_after_repeated_replacements() {
        let first = entry("memory:001");
        let mut second = first.clone();
        second.target_segment_id = 8;
        let visibility = MutationVisibility::from_validated_runs(vec![
            SearchMutationRun::from_contents(SearchMutationRunContents {
                vector_retraction_count: OnceLock::new(),
                open_working_bytes: 0,
                _reader_memory: None,
                body: SearchMutationRunBody::new(3, 5, vec![first]).unwrap(),
            }),
            SearchMutationRun::from_contents(SearchMutationRunContents {
                vector_retraction_count: OnceLock::new(),
                open_working_bytes: 0,
                _reader_memory: None,
                body: SearchMutationRunBody::new(4, 5, vec![second]).unwrap(),
            }),
        ]);
        for segment in [7, 8, 9] {
            assert_eq!(visibility.is_visible(segment, "memory:001"), segment == 9);
            assert!(visibility.is_visible(segment, "memory:002"));
        }
        let mut combined = entry("memory:001");
        combined.target_segment_id = 8;
        let combined_visibility =
            MutationVisibility::from_validated_runs(vec![SearchMutationRun::from_contents(
                SearchMutationRunContents {
                    vector_retraction_count: OnceLock::new(),
                    open_working_bytes: 0,
                    _reader_memory: None,
                    body: SearchMutationRunBody::new(5, 5, vec![entry("memory:001"), combined])
                        .unwrap(),
                },
            )]);
        assert!(!combined_visibility.is_visible(7, "memory:001"));
        assert!(!combined_visibility.is_visible(8, "memory:001"));
        assert!(combined_visibility.is_visible(9, "memory:001"));
        assert!(MutationVisibility::default().is_visible(7, "memory:001"));
    }

    #[test]
    fn encoding_requires_ordered_document_target_and_term_entries() {
        assert!(
            SearchMutationRunBody::new(3, 5, vec![entry("memory:002"), entry("memory:001")])
                .is_err()
        );
        let mut same_document = entry("memory:001");
        same_document.target_segment_id = 8;
        assert!(SearchMutationRunBody::new(3, 5, vec![entry("memory:001"), same_document]).is_ok());
        let mut repeated_term = entry("memory:001");
        repeated_term
            .retraction
            .unique_terms
            .owned_mut()
            .push("memory".to_string());
        assert!(SearchMutationRunBody::new(3, 5, vec![repeated_term]).is_err());
    }

    #[test]
    fn encoding_round_trips_a_checksumming_envelope() {
        let body = SearchMutationRunBody::new(3, 5, vec![entry("memory:001")]).unwrap();
        let encoded = body.encode().unwrap();
        let envelope: SearchMutationRunEnvelope = serde_json::from_slice(&encoded).unwrap();
        assert_eq!(envelope.body, body);
        assert_eq!(
            checksum_bytes(&serde_json::to_vec(&envelope.body).unwrap()),
            envelope.checksum
        );
    }
}
