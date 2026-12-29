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

use super::{document_token_fields, SearchAnalyzerLexicon, SearchDocument, TokenOccurrence};
#[cfg(test)]
use super::{BM25_B, BM25_K1};
#[cfg(test)]
use crate::analyzer_stream::visit_token_list;
use crate::bounded_file::read_bounded_file;
use crate::build_control::checkpoint;
use crate::build_memory::reserved::{native_path, Grant};
use crate::build_memory::{
    checked_add, BuildMemory, MAP_ENTRY_BYTES, SCORE_MAP_ENTRY_BYTES, SCORE_MAP_ROOT_BYTES,
};
use crate::build_term::Term;
use crate::error::{HawDBError, Result};
use crate::lexical_term_policy::SearchLexicalOversizedTermPolicy;
use hawdb_core::{
    ResourceBudgetError, ResourceBudgetKind, ResourceBudgetScope, RuntimeTaskContext,
};
use hawdb_executor::QueryMemoryLease;
use hawdb_integrity::Crc32cHasher as Digest;
use hawdb_storage::file_io::{self as fs, File};
use serde::{Deserialize, Serialize};
use std::borrow::Borrow;
use std::cell::RefCell;
use std::cmp::Reverse;
use std::collections::{BTreeMap, BTreeSet, BinaryHeap};
use std::io::{BufReader, BufWriter, Read, Seek, SeekFrom, Write};
use std::num::{NonZeroU64, NonZeroUsize};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, AtomicU8, AtomicUsize, Ordering};
use std::sync::Arc;

#[cfg(test)]
mod analysis_tests;

mod artifacts;
mod block_encoding;
use artifacts::ArtifactBuilder;
mod build_manifest;
mod document_frequency;
pub(crate) mod retraction;
pub(crate) mod source;
pub(crate) use source::DocumentSource;
mod documents;
pub(crate) use documents::DocumentIdProber;
use documents::DocumentLookup;
mod query_context;
pub(super) use query_context::AccountedQueryReport;
pub(super) use query_context::{QueryContext, ScoringInputs};
mod corpus_query;
pub(super) use corpus_query::AccountedCorpusStatistics;
mod query_term_selection;
pub(crate) use query_term_selection::{
    refuse_exact_overflow, retain_most_selective_terms, QueryTermSelection,
};
mod raw_query;
mod spill_control;
#[cfg(test)]
pub(crate) use spill_control::take_captured_io;
use spill_control::Control as SpillControl;
mod spill_memory;
use spill_memory::{PendingPostings, RunPosting};
mod manifest_encoding;
mod posting_cache;
mod posting_directory;
mod posting_merge;
mod posting_ranges;
pub(crate) use posting_cache::{PostingBlockCache, SharedPostingBlockCache};
pub(crate) use posting_directory::ManifestDirectorySource;
use posting_directory::{PostingBlockDirectory, ResolvedPostingBlocks};
mod reader_admission;
pub(super) use reader_admission::{Identity as ReaderIdentity, OpenContext as ReaderOpenContext};
mod posting_codec;
use posting_codec::Posting as QueryPosting;

#[cfg(test)]
mod positioned_read_tests;

#[cfg(test)]
mod spill_tests;

#[cfg(test)]
mod term_policy_tests;

const ARTIFACT_HEADER: &[u8; 16] = b"HAWDBLEXICAL0001";
const BLOCK_HEADER: &[u8; 8] = b"SKNLEX01";
const RUN_HEADER: &[u8; 8] = b"SKNLEXR1";
const SPILL_IO_BUFFER_BYTES: usize = 8192;
pub(super) const DEFAULT_MAX_MANIFEST_BYTES: u64 = 256 * 1024 * 1024;
pub(super) const MANIFEST_FILE: &str = "search_lexical.manifest.hawdb";

pub(super) fn artifact_file(generation: u64) -> String {
    format!("search_lexical.{generation}.hawdb")
}

pub(super) fn generation_manifest_file(generation: u64) -> String {
    format!("search_lexical.manifest.{generation}.hawdb")
}

pub(super) fn manifest_generation(path: &Path, max_bytes: u64) -> Result<Option<u64>> {
    // Invalid candidates remain skippable. Admission or I/O failures must not
    // hide existing generations and allow their identities to be reused.
    let bytes = read_bounded_file(path, max_bytes)?;
    Ok(ManifestBody::decode(&bytes)
        .ok()
        .map(|body| body.generation))
}

pub(super) fn admitted_manifest_generation(
    bytes: &[u8],
    memory: &BuildMemory,
    task: &RuntimeTaskContext,
) -> Result<Option<u64>> {
    let capacity = crate::build_control::json::decode_capacity(
        bytes,
        std::mem::size_of::<BlockDescriptor>(),
        2,
        task,
    )?;
    let capacity = crate::build_memory::checked_add(capacity, 3 * 128)?;
    let _decode = memory.spool.reserve(capacity)?;
    let result = ManifestBody::decode_with_context(bytes, Some(task));
    // A cancelled checksum/validation must never become a skippable candidate.
    checkpoint(task)?;
    Ok(result.ok().map(|body| body.generation))
}

const SINGLE_STEM_FORMAT_VERSION_PREFIX: &[u8] =
    b"hawdb-search-analyzer-v6-single-stem-sql-ngram-lang:";
const COMPOUND_SPLITTING_DIGEST_MARKER: &[u8] = b"\x03compound_splitting:v1\0";

fn language_prefix(analyzer: &SearchAnalyzerLexicon) -> &'static [u8] {
    if analyzer.legacy_language {
        crate::cjk_tokenizer::LANGUAGE_ANALYZER_FORMAT_VERSION_PREFIX
    } else {
        SINGLE_STEM_FORMAT_VERSION_PREFIX
    }
}

pub(super) fn analyzer_digest(analyzer: &SearchAnalyzerLexicon) -> u64 {
    let mut digest = Digest::new();
    if let Some(language) = analyzer.analyzer_language() {
        digest.update(language_prefix(analyzer));
        digest.update(language.as_str().as_bytes());
        digest.update(&[0]);
    } else {
        digest.update(analyzer.format_version_bytes());
    }
    for rule in &analyzer.alias_rules {
        for input in &rule.inputs {
            digest.update(input.as_bytes());
            digest.update(&[0]);
        }
        digest.update(&[1]);
        for alias in &rule.aliases {
            digest.update(alias.as_bytes());
            digest.update(&[0]);
        }
        digest.update(&[2]);
    }
    for stopword in &analyzer.stopwords {
        digest.update(stopword.as_bytes());
        digest.update(&[0]);
    }
    if analyzer.compound_splitting() {
        digest.update(COMPOUND_SPLITTING_DIGEST_MARKER);
    }
    digest.finish()
}

pub(super) fn analyzer_digest_with_context(
    analyzer: &SearchAnalyzerLexicon,
    task: &RuntimeTaskContext,
) -> Result<u64> {
    let mut digest = Digest::new();
    let mut update = |bytes: &[u8]| -> Result<()> {
        for chunk in bytes.chunks(8192) {
            checkpoint(task)?;
            digest.update(chunk);
        }
        Ok(())
    };
    checkpoint(task)?;
    if let Some(language) = analyzer.analyzer_language() {
        update(language_prefix(analyzer))?;
        update(language.as_str().as_bytes())?;
        update(&[0])?;
    } else {
        update(analyzer.format_version_bytes())?;
    }
    for rule in &analyzer.alias_rules {
        checkpoint(task)?;
        for input in &rule.inputs {
            update(input.as_bytes())?;
            update(&[0])?;
        }
        update(&[1])?;
        for alias in &rule.aliases {
            update(alias.as_bytes())?;
            update(&[0])?;
        }
        update(&[2])?;
    }
    for stopword in &analyzer.stopwords {
        update(stopword.as_bytes())?;
        update(&[0])?;
    }
    if analyzer.compound_splitting() {
        update(COMPOUND_SPLITTING_DIGEST_MARKER)?;
    }
    checkpoint(task)?;
    Ok(digest.finish())
}

/// An order-independent document-set identity used to join immutable search artifacts.
///
/// Artifact checksums remain the integrity boundary. This summary is deliberately
/// reversible so an incremental manifest can add a new segment and remove the
/// segment it supersedes without re-reading every unchanged document.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) struct DocumentsDigest(u64);

impl DocumentsDigest {
    pub(crate) fn add_bytes(&mut self, bytes: &[u8]) {
        let mut checksum = Digest::new();
        checksum.update(bytes);
        self.add_record(checksum.finish(), bytes.len() as u64);
    }

    pub(crate) fn add_record(&mut self, checksum: u64, bytes: u64) {
        self.0 = self
            .0
            .wrapping_add(document_digest_contribution(checksum, bytes));
    }

    #[allow(dead_code)]
    pub(crate) fn remove_record(&mut self, checksum: u64, bytes: u64) {
        self.0 = self
            .0
            .wrapping_sub(document_digest_contribution(checksum, bytes));
    }

    pub(crate) const fn finish(self) -> u64 {
        self.0
    }

    pub(crate) const fn combine(left: u64, right: u64) -> u64 {
        left.wrapping_add(right)
    }

    pub(crate) const fn replace(total: u64, previous: u64, replacement: u64) -> u64 {
        total.wrapping_sub(previous).wrapping_add(replacement)
    }
}

fn document_digest_contribution(checksum: u64, bytes: u64) -> u64 {
    let mut value = checksum ^ bytes.rotate_left(17) ^ 0x9e37_79b9_7f4a_7c15;
    value ^= value >> 30;
    value = value.wrapping_mul(0xbf58_476d_1ce4_e5b9);
    value ^= value >> 27;
    value = value.wrapping_mul(0x94d0_49bb_1331_11eb);
    value ^ (value >> 31)
}

pub(super) fn documents_digest(documents: &impl crate::resident_documents::DocumentView) -> u64 {
    let mut digest = DocumentsDigest::default();
    for document in documents.values() {
        digest.add_bytes(super::encode_search_document_line(document).as_bytes());
    }
    digest.finish()
}

/// Default scored-term cap for one lexical query.
pub(crate) const DEFAULT_MAX_QUERY_TERMS: usize = 64;
/// Default cap on distinct analyzed terms before scored-term selection.
pub(crate) const DEFAULT_MAX_QUERY_ANALYZED_TERMS: usize = 1024;

/// How a lexical query with more scored terms than `max_query_terms` is
/// treated. The cap bounds scoring work and stream memory per query.
#[repr(u8)]
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum LexicalQueryTermPolicy {
    /// Refuse the query: results are complete BM25 for the supplied query,
    /// or an error naming the cap.
    #[default]
    Exact = 0,
    /// Score the `max_query_terms` most selective terms (lowest corpus
    /// document frequency, then term bytes) and report
    /// `text_query_terms_reduced`. Lossy by design: documents matching only
    /// the dropped terms are not candidates.
    MostSelective = 1,
}

impl LexicalQueryTermPolicy {
    const fn to_u8(self) -> u8 {
        self as u8
    }

    const fn from_u8(value: u8) -> Self {
        match value {
            1 => Self::MostSelective,
            _ => Self::Exact,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct LexicalProjectionConfig {
    pub max_manifest_bytes: NonZeroU64,
    pub build_memory_bytes: NonZeroU64,
    pub max_spill_bytes: NonZeroU64,
    pub max_spill_runs: NonZeroUsize,
    pub max_merge_fan_in: NonZeroUsize,
    pub target_block_bytes: NonZeroU64,
    pub max_block_bytes: NonZeroU64,
    pub max_term_bytes: NonZeroU64,
    pub oversized_term_policy: SearchLexicalOversizedTermPolicy,
    pub max_document_tokens: NonZeroUsize,
    pub max_document_source_bytes: NonZeroU64,
    /// Scored terms per query.
    pub max_query_terms: NonZeroUsize,
    /// What a query above `max_query_terms` does; refused by default.
    pub query_term_policy: LexicalQueryTermPolicy,
    /// Distinct analyzed terms admitted before selection; exceeding it fails.
    pub max_query_analyzed_terms: NonZeroUsize,
    pub query_memory_bytes: NonZeroU64,
    pub max_query_score_entries: NonZeroUsize,
    pub mini_delta_bytes: NonZeroU64,
    /// Candidate postings below this count fall back to exhaustive scoring.
    /// Block skipping still needs an explicit opt-in from the caller because it
    /// changes `matching_document_count` (`LexicalQueryReport`), which the text
    /// route uses as its total hit count.
    pub pruning_min_postings: u64,
}

impl LexicalProjectionConfig {
    /// Analyzed terms admitted for selection, never fewer than the scored cap.
    pub(crate) fn analyzed_query_term_limit(&self) -> usize {
        self.max_query_analyzed_terms
            .get()
            .max(self.max_query_terms.get())
    }

    pub(crate) fn analyzed_query_term_error(&self) -> HawDBError {
        HawDBError::Storage(format!(
            "lexical query produced more than {} analyzed terms (max_query_analyzed_terms)",
            self.analyzed_query_term_limit()
        ))
    }

    pub(crate) const fn skip_term_bytes_above(&self) -> Option<NonZeroU64> {
        match self.oversized_term_policy {
            SearchLexicalOversizedTermPolicy::Reject => None,
            SearchLexicalOversizedTermPolicy::Skip => Some(self.max_term_bytes),
        }
    }
}

impl Default for LexicalProjectionConfig {
    fn default() -> Self {
        Self {
            max_manifest_bytes: NonZeroU64::new(DEFAULT_MAX_MANIFEST_BYTES).unwrap(),
            build_memory_bytes: NonZeroU64::new(32 * 1024 * 1024).unwrap(),
            max_spill_bytes: NonZeroU64::new(4 * 1024 * 1024 * 1024 * 1024).unwrap(),
            max_spill_runs: NonZeroUsize::new(4_096).unwrap(),
            max_merge_fan_in: NonZeroUsize::new(32).unwrap(),
            target_block_bytes: NonZeroU64::new(1024 * 1024).unwrap(),
            max_block_bytes: NonZeroU64::new(2 * 1024 * 1024).unwrap(),
            max_term_bytes: crate::SearchLexicalTermPolicy::default().max_term_bytes(),
            oversized_term_policy: crate::SearchLexicalTermPolicy::default()
                .oversized_term_policy(),
            max_document_tokens: NonZeroUsize::new(1_000_000).unwrap(),
            max_document_source_bytes: NonZeroU64::new(4 * 1024 * 1024).unwrap(),
            max_query_terms: NonZeroUsize::new(DEFAULT_MAX_QUERY_TERMS).unwrap(),
            query_term_policy: LexicalQueryTermPolicy::Exact,
            max_query_analyzed_terms: NonZeroUsize::new(DEFAULT_MAX_QUERY_ANALYZED_TERMS).unwrap(),
            query_memory_bytes: NonZeroU64::new(128 * 1024 * 1024).unwrap(),
            max_query_score_entries: NonZeroUsize::new(1_000_000).unwrap(),
            mini_delta_bytes: NonZeroU64::new(8 * 1024 * 1024).unwrap(),
            pruning_min_postings: BLOCK_MAX_PRUNING_MIN_POSTINGS,
        }
    }
}

#[repr(u8)]
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
enum BlockKind {
    Documents = 1,
    Postings = 2,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct BlockDescriptor {
    block_id: u64,
    kind: BlockKind,
    min_key: String,
    max_key: String,
    offset: u64,
    length: u64,
    checksum: u64,
    entry_count: u32,
    ordinal_start: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct ManifestBody {
    format: String,
    layout: String,
    generation: u64,
    source_graph_commit_epoch: Option<u64>,
    analyzer_digest: u64,
    documents_digest: u64,
    artifact_file: String,
    artifact_len: u64,
    artifact_checksum: u64,
    document_count: u64,
    total_document_len: u64,
    posting_count: u64,
    legacy_posting_bytes: u64,
    posting_bytes: u64,
    max_term_bytes: u64,
    #[serde(deserialize_with = "manifest_encoding::deserialize_blocks")]
    blocks: Vec<BlockDescriptor>,
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct ManifestEnvelope {
    body: ManifestBody,
    checksum: u64,
}

impl ManifestBody {
    fn required_term_bytes(&self, task: Option<&RuntimeTaskContext>) -> Result<u64> {
        task.map_or(Ok(()), checkpoint)?;
        Ok(self.max_term_bytes)
    }

    #[cfg(test)]
    fn validate(&self) -> Result<()> {
        self.validate_with_context(None)
    }

    fn validate_with_context(&self, task: Option<&RuntimeTaskContext>) -> Result<()> {
        task.map_or(Ok(()), checkpoint)?;
        if self.format != "HAWDB_LEXICAL_MANIFEST_V2"
            || self.layout != "HAWDB_LEXICAL_ORDINAL_FST_V1"
            || self.artifact_file != artifact_file(self.generation)
            || Path::new(&self.artifact_file)
                .file_name()
                .and_then(|name| name.to_str())
                != Some(self.artifact_file.as_str())
            || self.artifact_len < ARTIFACT_HEADER.len() as u64 + 8
        {
            return Err(HawDBError::Storage(
                "lexical projection manifest header is invalid".to_string(),
            ));
        }
        let mut previous_end = ARTIFACT_HEADER.len() as u64 + 8;
        let mut previous = None;
        let mut documents = 0u64;
        let mut previous_document_id: Option<&str> = None;
        let mut postings = 0u64;
        let mut posting_bytes = 0u64;
        let mut boundary_term_bytes = 0u64;
        let mut saw_postings = false;
        let mut previous_posting_max: Option<&str> = None;
        for block in &self.blocks {
            task.map_or(Ok(()), checkpoint)?;
            if block.length == 0
                || block.entry_count == 0
                || block.min_key > block.max_key
                || block.offset != previous_end
            {
                return Err(HawDBError::Storage(format!(
                    "lexical projection block {} has invalid bounds",
                    block.block_id
                )));
            }
            let key = (block.kind as u8, block.min_key.as_str(), block.block_id);
            if previous.is_some_and(|previous| previous >= key) {
                return Err(HawDBError::Storage(
                    "lexical projection blocks are not ordered".to_string(),
                ));
            }
            previous = Some(key);
            previous_end = previous_end.checked_add(block.length).ok_or_else(|| {
                HawDBError::Storage("lexical projection block range overflows".to_string())
            })?;
            match block.kind {
                BlockKind::Documents => {
                    if saw_postings
                        || block.ordinal_start != documents
                        || previous_document_id.is_some_and(|id| id >= block.min_key.as_str())
                    {
                        return Err(HawDBError::Storage(
                            "lexical document ranges are not contiguous or ordered".to_string(),
                        ));
                    }
                    previous_document_id = Some(&block.max_key);
                    documents = documents
                        .checked_add(u64::from(block.entry_count))
                        .ok_or_else(|| {
                            HawDBError::Storage(
                                "lexical document ordinal range overflows".to_string(),
                            )
                        })?;
                }
                BlockKind::Postings => {
                    // Readers binary-search posting blocks per query term, so
                    // key ranges must be non-decreasing and non-overlapping:
                    // adjacent blocks may share only a boundary term whose
                    // postings span them.
                    if previous_posting_max.is_some_and(|max| max > block.min_key.as_str()) {
                        return Err(HawDBError::Storage(
                            "lexical projection blocks are not ordered".to_string(),
                        ));
                    }
                    previous_posting_max = Some(&block.max_key);
                    saw_postings = true;
                    if block.ordinal_start != 0 {
                        return Err(HawDBError::Storage(
                            "lexical posting block has a document mapping ordinal".to_string(),
                        ));
                    }
                    postings = postings.saturating_add(u64::from(block.entry_count));
                    posting_bytes = posting_bytes.checked_add(block.length).ok_or_else(|| {
                        HawDBError::Storage("lexical posting bytes overflow".to_string())
                    })?;
                    boundary_term_bytes = boundary_term_bytes
                        .max(block.min_key.len() as u64)
                        .max(block.max_key.len() as u64);
                }
            }
        }
        if previous_end != self.artifact_len
            || documents != self.document_count
            || postings != self.posting_count
            || posting_bytes != self.posting_bytes
            || self.max_term_bytes < boundary_term_bytes
            || (self.posting_count == 0 && self.max_term_bytes != 0)
            || (self.posting_count > 0 && self.max_term_bytes == 0)
            || (self.posting_count == 0
                && (self.legacy_posting_bytes != 0 || self.posting_bytes != 0))
            || (self.posting_count > 0
                && self.legacy_posting_bytes < self.posting_count.saturating_mul(16))
        {
            return Err(HawDBError::Storage(
                "lexical projection manifest counts are inconsistent".to_string(),
            ));
        }
        Ok(())
    }

    #[cfg(test)]
    fn encode(&self, max_bytes: u64) -> Result<Vec<u8>> {
        self.validate()?;
        manifest_encoding::encode(self, max_bytes)
    }

    fn decode(bytes: &[u8]) -> Result<Self> {
        Self::decode_with_context(bytes, None)
    }

    fn decode_with_context(bytes: &[u8], task: Option<&RuntimeTaskContext>) -> Result<Self> {
        task.map_or(Ok(()), checkpoint)?;
        let envelope = serde_json::from_slice::<ManifestEnvelope>(bytes);
        task.map_or(Ok(()), checkpoint)?;
        let envelope = envelope.map_err(|error| {
            HawDBError::or_stop(&error, || {
                HawDBError::Storage(format!("invalid lexical manifest: {error}"))
            })
        })?;
        if manifest_encoding::checksum_with_context(&envelope.body, task)? != envelope.checksum {
            return Err(HawDBError::Storage(
                "lexical projection manifest checksum mismatch".to_string(),
            ));
        }
        envelope.body.validate_with_context(task)?;
        Ok(envelope.body)
    }
}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
struct Posting {
    term: Term,
    ordinal: u64,
    term_frequency: u32,
}

impl Posting {
    fn resident_bytes(term: &str) -> u64 {
        (std::mem::size_of::<Self>() as u64).saturating_add(term.len() as u64)
    }

    fn encoded_len(&self) -> u64 {
        Self::encoded_parts_len(self.term.len())
    }

    fn encoded_parts_len(term: usize) -> u64 {
        (term as u64).saturating_add(16)
    }
}

#[derive(Debug)]
pub(crate) struct DeltaDocument {
    pub(crate) document_len: u32,
    pub(crate) frequencies: BTreeMap<String, u32>,
    pub(crate) resident_bytes: u64,
    base: Option<Arc<BaseDocumentTerms>>,
}

impl DeltaDocument {
    fn total_resident_bytes(&self) -> u64 {
        self.resident_bytes
            .saturating_add(self.base.as_ref().map_or(0, |base| base.resident_bytes))
    }
}

#[derive(Debug)]
struct BaseDocumentTerms {
    document_len: u32,
    terms: BTreeSet<String>,
    resident_bytes: u64,
}

impl BaseDocumentTerms {
    fn from_analyzed(document: DeltaDocument) -> Self {
        Self {
            document_len: document.document_len,
            terms: document.frequencies.into_keys().collect(),
            resident_bytes: document.resident_bytes,
        }
    }
}

#[derive(Debug, Clone, Default)]
pub(super) struct LexicalMiniDelta {
    // A mutation can share unchanged terms with a retained query snapshot.
    upserts: BTreeMap<String, Arc<DeltaDocument>>,
    deletes: BTreeMap<String, Arc<BaseDocumentTerms>>,
    resident_bytes: u64,
}

impl LexicalMiniDelta {
    pub(super) fn retained_capacity_bytes(&self) -> usize {
        let base_bytes = |base: &BaseDocumentTerms| {
            base.terms
                .iter()
                .fold(std::mem::size_of::<BaseDocumentTerms>(), |bytes, term| {
                    bytes
                        .saturating_add(term.capacity())
                        .saturating_add(crate::build_memory::MAP_ENTRY_BYTES)
                })
        };
        let mut bytes = std::mem::size_of::<Self>();
        for (id, document) in &self.upserts {
            bytes = bytes
                .saturating_add(id.capacity())
                .saturating_add(crate::build_memory::MAP_ENTRY_BYTES);
            for term in document.frequencies.keys() {
                bytes = bytes
                    .saturating_add(term.capacity())
                    .saturating_add(crate::build_memory::MAP_ENTRY_BYTES);
            }
            if let Some(base) = &document.base {
                bytes = bytes.saturating_add(base_bytes(base));
            }
        }
        for (id, base) in &self.deletes {
            bytes = bytes
                .saturating_add(id.capacity())
                .saturating_add(crate::build_memory::MAP_ENTRY_BYTES)
                .saturating_add(base_bytes(base));
        }
        bytes
    }

    pub(super) fn upsert(
        self: &mut Arc<Self>,
        document: &SearchDocument,
        previous_document: Option<&SearchDocument>,
        analyzer: &SearchAnalyzerLexicon,
        config: LexicalProjectionConfig,
    ) -> Result<()> {
        let mut delta = analyze_delta_document(document, analyzer, config)?;
        let base = if let Some(previous) = self.upserts.get(&document.id) {
            previous.base.clone()
        } else if let Some(previous) = self.deletes.get(&document.id) {
            Some(previous.clone())
        } else {
            previous_document
                .map(|document| analyze_delta_document(document, analyzer, config))
                .transpose()?
                .map(BaseDocumentTerms::from_analyzed)
                .map(Arc::new)
        };
        let removed_upsert = self
            .upserts
            .get(&document.id)
            .map_or(0, |document| document.total_resident_bytes());
        let removed_delete = self
            .deletes
            .get(&document.id)
            .map_or(0, |document| document.resident_bytes);
        delta.base = base;
        let required = self
            .resident_bytes
            .saturating_sub(removed_upsert)
            .saturating_sub(removed_delete)
            .saturating_add(delta.total_resident_bytes());
        if required > config.mini_delta_bytes.get() {
            return Err(crate::build_control::ConfiguredBudgetRefusal {
                resource: hawdb_core::ResourceBudgetKind::MemoryBytes,
                scope: hawdb_core::ResourceBudgetScope::Operator,
                owner: "lexical mini-delta",
                requested: required,
                used: 0,
                budget: config.mini_delta_bytes.get(),
                budget_option:
                    hawdb_core::ResourceBudgetOption::LexicalProjectionConfigMiniDeltaBytes,
                message: format!(
                    "lexical mini-delta requires {required} bytes, exceeding {}",
                    config.mini_delta_bytes
                ),
            }
            .into_error());
        }
        // A retained query snapshot must not force a map clone for rejected work.
        let current = Arc::make_mut(self);
        current.upserts.remove(&document.id);
        current.deletes.remove(&document.id);
        current.resident_bytes = required;
        current.upserts.insert(document.id.clone(), Arc::new(delta));
        Ok(())
    }

    pub(super) fn delete(
        self: &mut Arc<Self>,
        document_id: &str,
        previous_document: Option<&SearchDocument>,
        analyzer: &SearchAnalyzerLexicon,
        config: LexicalProjectionConfig,
    ) -> Result<bool> {
        if self.deletes.contains_key(document_id) {
            return Ok(true);
        }
        let existing_upsert = self.upserts.get(document_id);
        let base = if let Some(previous) = existing_upsert {
            previous.base.clone()
        } else {
            previous_document
                .map(|document| analyze_delta_document(document, analyzer, config))
                .transpose()?
                .map(BaseDocumentTerms::from_analyzed)
                .map(Arc::new)
        };
        let removed = existing_upsert.map_or(0, |document| document.total_resident_bytes());
        let Some(base) = base else {
            if existing_upsert.is_some() {
                let current = Arc::make_mut(self);
                current.upserts.remove(document_id);
                current.resident_bytes = current.resident_bytes.saturating_sub(removed);
            }
            return Ok(true);
        };
        let required = self
            .resident_bytes
            .saturating_sub(removed)
            .saturating_add(base.resident_bytes);
        if required > config.mini_delta_bytes.get() {
            return Ok(false);
        }
        let current = Arc::make_mut(self);
        current.upserts.remove(document_id);
        current.deletes.insert(document_id.to_string(), base);
        current.resident_bytes = required;
        Ok(true)
    }

    fn overrides(&self, document_id: &str) -> bool {
        self.deletes.contains_key(document_id) || self.upserts.contains_key(document_id)
    }

    fn projected_document_frequency(&self, term: &str, base_frequency: u64) -> usize {
        let removed = self
            .upserts
            .values()
            .filter(|document| {
                document
                    .base
                    .as_ref()
                    .is_some_and(|base| base.terms.contains(term))
            })
            .count()
            .saturating_add(
                self.deletes
                    .values()
                    .filter(|document| document.terms.contains(term))
                    .count(),
            );
        let added = self
            .upserts
            .values()
            .filter(|document| document.frequencies.contains_key(term))
            .count();
        usize::try_from(base_frequency)
            .unwrap_or(usize::MAX)
            .saturating_sub(removed)
            .saturating_add(added)
    }

    fn projected_corpus(&self, base_document_count: u64, base_total_len: u64) -> (usize, u64) {
        let mut document_count = base_document_count;
        let mut total_document_len = base_total_len;
        for document in self.upserts.values() {
            if let Some(base) = &document.base {
                document_count = document_count.saturating_sub(1);
                total_document_len =
                    total_document_len.saturating_sub(u64::from(base.document_len));
            }
            document_count = document_count.saturating_add(1);
            total_document_len =
                total_document_len.saturating_add(u64::from(document.document_len));
        }
        for document in self.deletes.values() {
            document_count = document_count.saturating_sub(1);
            total_document_len =
                total_document_len.saturating_sub(u64::from(document.document_len));
        }
        (
            usize::try_from(document_count).unwrap_or(usize::MAX),
            total_document_len,
        )
    }
}

pub(crate) fn analyze_delta_document(
    document: &SearchDocument,
    analyzer: &SearchAnalyzerLexicon,
    config: LexicalProjectionConfig,
) -> Result<DeltaDocument> {
    admit_document_source(document, config)?;
    if crate::analyzer_workspace::document_needs_workspace(document) {
        let task = RuntimeTaskContext::default();
        let memory = BuildMemory::new(&task)?;
        return crate::analyzer_workspace::run(&memory, &task, |workspace| {
            analyze_delta_document_with_workspace(document, analyzer, config, Some(workspace))
        });
    }
    analyze_delta_document_with_workspace(document, analyzer, config, None)
}

fn analyze_delta_document_with_workspace(
    document: &SearchDocument,
    analyzer: &SearchAnalyzerLexicon,
    config: LexicalProjectionConfig,
    workspace: Option<&crate::analyzer_workspace::Workspace>,
) -> Result<DeltaDocument> {
    let mut accumulator = DocumentAnalysis::new(&document.id, config)?;
    let control = crate::analyzer_stream::Control {
        workspace,
        skip_term_bytes_above: config.skip_term_bytes_above(),
        ..crate::analyzer_stream::Control::default()
    };
    for (field, (text, weight)) in document_token_fields(document).enumerate() {
        let field = u8::try_from(field).expect("document analysis has at most six fields");
        crate::analyzer_stream::visit_token_list_with_control(
            text,
            analyzer,
            control,
            |term, occurrence| accumulator.push(term, occurrence, field, weight),
        )?;
    }
    accumulator.finish()
}

fn admit_document_source(document: &SearchDocument, config: LexicalProjectionConfig) -> Result<()> {
    let source_bytes = document
        .title
        .len()
        .saturating_add(document.content.len())
        .saturating_add(
            document
                .metadata
                .iter()
                .fold(0usize, |bytes, (key, value)| {
                    bytes.saturating_add(key.len()).saturating_add(value.len())
                }),
        );
    if source_bytes as u64 > config.max_document_source_bytes.get() {
        return Err(crate::build_control::ConfiguredBudgetRefusal {
            resource: hawdb_core::ResourceBudgetKind::MemoryBytes,
            scope: hawdb_core::ResourceBudgetScope::Operator,
            owner: "lexical document source",
            requested: source_bytes as u64,
            used: 0,
            budget: config.max_document_source_bytes.get(),
            budget_option:
                hawdb_core::ResourceBudgetOption::LexicalProjectionConfigMaxDocumentSourceBytes,
            message: format!(
                "lexical document {} uses {source_bytes} source bytes, exceeding {}",
                document.id, config.max_document_source_bytes
            ),
        }
        .into_error());
    }
    Ok(())
}

struct AnalyzedTerm {
    frequency: u32,
    last_field: u8,
}

fn admit_term_bytes(bytes: u64, max_term_bytes: NonZeroU64) -> Result<()> {
    if bytes > max_term_bytes.get() {
        return Err(crate::build_control::ConfiguredBudgetRefusal {
            resource: hawdb_core::ResourceBudgetKind::MemoryBytes,
            scope: hawdb_core::ResourceBudgetScope::Operator,
            owner: "lexical term",
            requested: bytes,
            used: 0,
            budget: max_term_bytes.get(),
            budget_option: hawdb_core::ResourceBudgetOption::LexicalProjectionConfigMaxTermBytes,
            message: format!("lexical term uses {bytes} bytes, exceeding {max_term_bytes}"),
        }
        .into_error());
    }
    Ok(())
}

pub(super) fn admit_or_skip_term_bytes(
    bytes: u64,
    max_term_bytes: NonZeroU64,
    oversized_term_policy: SearchLexicalOversizedTermPolicy,
) -> Result<bool> {
    if bytes > max_term_bytes.get() {
        return match oversized_term_policy {
            SearchLexicalOversizedTermPolicy::Reject => {
                Err(crate::build_control::ConfiguredBudgetRefusal {
                    resource: hawdb_core::ResourceBudgetKind::MemoryBytes,
                    scope: hawdb_core::ResourceBudgetScope::Operator,
                    owner: "lexical term",
                    requested: bytes,
                    used: 0,
                    budget: max_term_bytes.get(),
                    budget_option:
                        hawdb_core::ResourceBudgetOption::LexicalProjectionConfigMaxTermBytes,
                    message: format!("lexical term uses {bytes} bytes, exceeding {max_term_bytes}"),
                }
                .into_error())
            }
            SearchLexicalOversizedTermPolicy::Skip => Ok(false),
        };
    }
    Ok(true)
}

struct DocumentAnalysis<'a> {
    document_id: &'a str,
    config: LexicalProjectionConfig,
    document_len: u32,
    frequencies: BTreeMap<Term, AnalyzedTerm>,
    resident_bytes: u64,
    map_memory: Option<QueryMemoryLease>,
}

// The iterator owns the map's allocation lease through early return and unwind.
// Its remaining nodes and terms are destroyed before the lease is released.
struct FrequencyEntries {
    entries: std::collections::btree_map::IntoIter<Term, AnalyzedTerm>,
    _memory: Option<QueryMemoryLease>,
}

impl Iterator for FrequencyEntries {
    type Item = (Term, AnalyzedTerm);

    fn next(&mut self) -> Option<Self::Item> {
        self.entries.next()
    }

    fn size_hint(&self) -> (usize, Option<usize>) {
        self.entries.size_hint()
    }
}

impl<'a> DocumentAnalysis<'a> {
    fn new(document_id: &'a str, config: LexicalProjectionConfig) -> Result<Self> {
        Self::new_with_memory(document_id, config, None)
    }

    fn new_with_memory(
        document_id: &'a str,
        config: LexicalProjectionConfig,
        memory: Option<&BuildMemory>,
    ) -> Result<Self> {
        Self::new_with_accounts(
            document_id,
            config,
            memory.map(crate::analyzer_memory::Memory::Build),
        )
    }

    fn new_with_accounts(
        document_id: &'a str,
        config: LexicalProjectionConfig,
        memory: Option<crate::analyzer_memory::Memory<'_>>,
    ) -> Result<Self> {
        let analysis = Self {
            document_id,
            config,
            document_len: 0,
            frequencies: BTreeMap::new(),
            resident_bytes: document_id.len() as u64 + 64,
            map_memory: memory
                .map(|memory| memory.retained().reserve(0))
                .transpose()?,
        };
        analysis.admit_map_bytes(analysis.resident_bytes, 0)?;
        Ok(analysis)
    }

    fn push(
        &mut self,
        term: String,
        occurrence: TokenOccurrence,
        field: u8,
        weight: usize,
    ) -> Result<()> {
        self.push_term(Term::untracked(term), occurrence, field, weight)
    }

    fn push_term(
        &mut self,
        term: Term,
        occurrence: TokenOccurrence,
        field: u8,
        weight: usize,
    ) -> Result<()> {
        if !admit_or_skip_term_bytes(
            term.len() as u64,
            self.config.max_term_bytes,
            self.config.oversized_term_policy,
        )? {
            return Ok(());
        }
        let previous = self.frequencies.get(&term);
        if occurrence == TokenOccurrence::UniqueInField
            && previous.is_some_and(|entry| entry.last_field == field)
        {
            return Ok(());
        }
        let required_tokens = u64::from(self.document_len).saturating_add(weight as u64);
        if required_tokens > self.config.max_document_tokens.get() as u64 {
            return Err(crate::build_control::ConfiguredBudgetRefusal {
                resource: hawdb_core::ResourceBudgetKind::WorkUnits,
                scope: hawdb_core::ResourceBudgetScope::Operator,
                owner: "lexical document tokens",
                requested: weight as u64,
                used: u64::from(self.document_len),
                budget: self.config.max_document_tokens.get() as u64,
                budget_option:
                    hawdb_core::ResourceBudgetOption::LexicalProjectionConfigMaxDocumentTokens,
                message: format!(
                    "lexical document {} produced at least {required_tokens} tokens, exceeding {}",
                    self.document_id, self.config.max_document_tokens,
                ),
            }
            .into_error());
        }
        let document_len = u32::try_from(required_tokens)
            .map_err(|_| HawDBError::Storage("lexical document length exceeds u32".to_string()))?;
        if previous.is_none() {
            let required_bytes = self.resident_bytes.saturating_add(term.len() as u64 + 32);
            self.admit_map_bytes(required_bytes, self.frequencies.len() + 1)?;
            if let Some(memory) = self.map_memory.as_mut() {
                memory.grow(MAP_ENTRY_BYTES)?;
            }
            self.resident_bytes = required_bytes;
        }
        // One field marker per distinct term preserves phrase uniqueness without
        // retaining a separate document-wide token sequence or seen-term set.
        let entry = self.frequencies.entry(term).or_insert(AnalyzedTerm {
            frequency: 0,
            last_field: field,
        });
        entry.frequency = entry.frequency.saturating_add(weight as u32);
        entry.last_field = field;
        self.document_len = document_len;
        Ok(())
    }

    fn admit_map_bytes(&self, resident_bytes: u64, terms: usize) -> Result<()> {
        let required_bytes = self.required_map_bytes(resident_bytes, terms);
        if required_bytes > self.config.build_memory_bytes.get() {
            return Err(HawDBError::Storage(format!(
                "lexical document {} requires more than {} analyzer bytes",
                self.document_id, self.config.build_memory_bytes,
            )));
        }
        Ok(())
    }

    fn required_map_bytes(&self, resident_bytes: u64, terms: usize) -> u64 {
        let marker_bytes =
            (std::mem::size_of::<AnalyzedTerm>() - std::mem::size_of::<u32>()) as u64;
        resident_bytes.saturating_add((terms as u64).saturating_mul(marker_bytes))
    }

    fn tracked_map_bytes(&self, resident_bytes: u64, terms: usize) -> u64 {
        self.required_map_bytes(resident_bytes, terms)
            .saturating_add(
                (terms as u64).saturating_mul((MAP_ENTRY_BYTES + Term::tracking_overhead()) as u64),
            )
    }

    fn into_frequencies(self) -> FrequencyEntries {
        FrequencyEntries {
            entries: self.frequencies.into_iter(),
            _memory: self.map_memory,
        }
    }

    fn finish(self) -> Result<DeltaDocument> {
        let document_len = self.document_len;
        let resident_bytes = self.resident_bytes;
        Ok(DeltaDocument {
            document_len,
            frequencies: self
                .into_frequencies()
                .map(|(term, entry)| Ok((term.into_untracked()?, entry.frequency)))
                .collect::<Result<_>>()?,
            resident_bytes,
            base: None,
        })
    }
}

#[derive(Debug, Clone, Default, PartialEq)]
pub(super) struct LexicalQueryReport {
    pub scores: BTreeMap<String, f64>,
    pub matching_document_count: usize,
    pub postings_visited: u64,
    pub bytes_read: u64,
    pub document_bytes_read: u64,
    /// Posting blocks whose frame-header bound put every posting below the
    /// retained floor, so their payloads were never decoded.
    pub blocks_skipped: u64,
}

/// Exact corpus statistics for scoring a disjoint lexical artifact set.
///
/// A segment reader still owns document and posting I/O, while its score must
/// use the aggregate live corpus's document count, length and per-term DF.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(super) struct LexicalCorpusStatistics {
    document_count: usize,
    total_document_len: u64,
    document_frequencies: BTreeMap<String, u64>,
    bytes_read: u64,
}

impl LexicalCorpusStatistics {
    pub(super) fn aggregate<'a>(
        projections: impl IntoIterator<Item = &'a LexicalProjectionReader>,
        query_terms: &BTreeSet<String>,
        max_term_bytes: NonZeroU64,
    ) -> Result<Self> {
        let mut statistics = Self::default();
        for projection in projections {
            statistics.merge(&projection.query_statistics(query_terms, max_term_bytes)?)?;
        }
        Ok(statistics)
    }

    pub(super) fn merge(&mut self, other: &Self) -> Result<()> {
        self.document_count = self
            .document_count
            .checked_add(other.document_count)
            .ok_or_else(|| HawDBError::Storage("lexical corpus document count overflow".into()))?;
        self.total_document_len = self
            .total_document_len
            .checked_add(other.total_document_len)
            .ok_or_else(|| HawDBError::Storage("lexical corpus length overflow".into()))?;
        self.bytes_read = self.bytes_read.saturating_add(other.bytes_read);
        for (term, frequency) in &other.document_frequencies {
            if let Some(entry) = self.document_frequencies.get_mut(term.as_str()) {
                *entry = entry.checked_add(*frequency).ok_or_else(|| {
                    HawDBError::Storage("lexical corpus document frequency overflow".into())
                })?;
            } else {
                self.document_frequencies.insert(term.clone(), *frequency);
            }
        }
        Ok(())
    }

    /// Subtract verified physical versions from the aggregate corpus. Stage the
    /// small query-term map so even a late invalid retraction changes no state.
    #[cfg(test)]
    pub(super) fn retract_documents<'a>(
        &mut self,
        retractions: impl IntoIterator<Item = (u64, &'a [String])>,
    ) -> Result<()> {
        let invalid = || HawDBError::Storage("invalid lexical corpus retraction".into());
        let mut staged = self.clone();
        for (length, terms) in retractions {
            if terms.iter().any(String::is_empty) || terms.windows(2).any(|pair| pair[0] >= pair[1])
            {
                return Err(invalid());
            }
            let count = staged.document_count.checked_sub(1).ok_or_else(invalid)?;
            let total_len = staged
                .total_document_len
                .checked_sub(length)
                .ok_or_else(invalid)?;
            let count_u64 = u64::try_from(count).map_err(|_| invalid())?;
            for (term, frequency) in &mut staged.document_frequencies {
                let removed = u64::from(terms.binary_search(term).is_ok());
                *frequency = frequency.checked_sub(removed).ok_or_else(invalid)?;
                if *frequency > count_u64 {
                    return Err(invalid());
                }
            }
            if count == 0 && total_len != 0 {
                return Err(invalid());
            }
            staged.document_count = count;
            staged.total_document_len = total_len;
        }
        *self = staged;
        Ok(())
    }

    pub(super) fn retract_streamed<'a>(
        &mut self,
        retractions: impl Iterator<Item = (u64, &'a crate::out_of_core::mutation_run::terms::Terms)>,
    ) -> Result<()> {
        self.retract_streamed_with_context(retractions, None)
    }

    pub(super) fn retract_streamed_with_context<'a>(
        &mut self,
        retractions: impl Iterator<Item = (u64, &'a crate::out_of_core::mutation_run::terms::Terms)>,
        context: Option<QueryContext<'_>>,
    ) -> Result<()> {
        query_context::check(context)?;
        let invalid = || HawDBError::Storage("invalid lexical corpus retraction".into());
        let mut staged = self.clone();
        for (length, terms) in retractions {
            query_context::check(context)?;
            let count = staged.document_count.checked_sub(1).ok_or_else(invalid)?;
            let total_len = staged
                .total_document_len
                .checked_sub(length)
                .ok_or_else(invalid)?;
            terms.visit_with_query_context(context, |term| {
                if let Some(frequency) = staged.document_frequencies.get_mut(term) {
                    *frequency = frequency.checked_sub(1).ok_or_else(invalid)?;
                }
                Ok(())
            })?;
            if staged
                .document_frequencies
                .values()
                .any(|frequency| *frequency > count as u64)
                || (count == 0 && total_len != 0)
            {
                return Err(invalid());
            }
            staged.document_count = count;
            staged.total_document_len = total_len;
        }
        query_context::check(context)?;
        *self = staged;
        Ok(())
    }

    pub(crate) fn retract_term_sets<'a>(
        &mut self,
        retractions: impl Iterator<Item = (u32, &'a BTreeSet<String>)>,
    ) -> Result<()> {
        let invalid = || HawDBError::Storage("invalid lexical corpus retraction".into());
        let mut staged = self.clone();
        for (length, terms) in retractions {
            let count = staged.document_count.checked_sub(1).ok_or_else(invalid)?;
            let total_len = staged
                .total_document_len
                .checked_sub(u64::from(length))
                .ok_or_else(invalid)?;
            for term in terms {
                if let Some(frequency) = staged.document_frequencies.get_mut(term) {
                    *frequency = frequency.checked_sub(1).ok_or_else(invalid)?;
                }
            }
            if staged
                .document_frequencies
                .values()
                .any(|frequency| *frequency > count as u64)
                || (count == 0 && total_len != 0)
            {
                return Err(invalid());
            }
            staged.document_count = count;
            staged.total_document_len = total_len;
        }
        *self = staged;
        Ok(())
    }

    pub(crate) const fn document_count(&self) -> usize {
        self.document_count
    }

    pub(crate) fn average_document_len(&self) -> f64 {
        if self.document_count == 0 {
            0.0
        } else {
            self.total_document_len as f64 / self.document_count as f64
        }
    }

    pub(crate) fn add_overlay_document_terms(
        &mut self,
        document_len: u32,
        query_terms: &BTreeSet<String>,
        term_frequencies: &BTreeMap<String, u32>,
    ) -> Result<()> {
        self.document_count = self
            .document_count
            .checked_add(1)
            .ok_or_else(|| HawDBError::Storage("lexical corpus document count overflow".into()))?;
        self.total_document_len = self
            .total_document_len
            .checked_add(u64::from(document_len))
            .ok_or_else(|| HawDBError::Storage("lexical corpus length overflow".into()))?;
        for term in query_terms {
            if term_frequencies.contains_key(term) {
                if let Some(entry) = self.document_frequencies.get_mut(term) {
                    *entry = entry.checked_add(1).ok_or_else(|| {
                        HawDBError::Storage("lexical corpus document frequency overflow".into())
                    })?;
                } else {
                    self.document_frequencies.insert(term.clone(), 1);
                }
            }
        }
        Ok(())
    }

    pub(crate) fn document_frequency(&self, term: &str) -> u64 {
        self.document_frequencies
            .get(term)
            .copied()
            .unwrap_or_default()
    }

    pub(super) const fn bytes_read(&self) -> u64 {
        self.bytes_read
    }
}

#[derive(Debug, Clone, Copy)]
pub(super) struct ProducerReferences {
    pub(super) manifest: hawdb_storage::immutable_object::ObjectReference,
    pub(super) artifact: hawdb_storage::immutable_object::ObjectReference,
}

const VERIFIED_TERM_RUN_SETS: usize = 128;
const VERIFIED_TERM_RUN_WAYS: usize = 2;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct VerifiedTermRunKey {
    block_offset: u64,
    block_length: u64,
    block_checksum: u64,
    term_meta: u64,
}

impl VerifiedTermRunKey {
    fn new(block: &BlockDescriptor, term_offset: usize, document_frequency: u32) -> Option<Self> {
        let term_offset = u32::try_from(term_offset).ok()?;
        Some(Self {
            block_offset: block.offset,
            block_length: block.length,
            block_checksum: block.checksum,
            term_meta: (u64::from(term_offset) << 32) | u64::from(document_frequency),
        })
    }

    #[inline]
    fn hash(&self) -> u64 {
        let mut h = self.block_checksum ^ self.block_offset.rotate_left(13);
        h ^= self.term_meta.wrapping_mul(0x517c_c1b7_2722_0a95);
        (h ^ (h >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9)
    }

    #[inline]
    fn set_index(&self) -> usize {
        (self.hash() as usize) & (VERIFIED_TERM_RUN_SETS - 1)
    }
}

#[derive(Debug)]
struct VerifiedTermRunSlot {
    /// Seqlock generation: `0` = empty, odd = writer active, even > 0 = stable.
    seq: AtomicU64,
    block_offset: AtomicU64,
    block_length: AtomicU64,
    block_checksum: AtomicU64,
    term_meta: AtomicU64,
}

impl VerifiedTermRunSlot {
    const fn empty() -> Self {
        Self {
            seq: AtomicU64::new(0),
            block_offset: AtomicU64::new(0),
            block_length: AtomicU64::new(0),
            block_checksum: AtomicU64::new(0),
            term_meta: AtomicU64::new(0),
        }
    }

    #[inline]
    fn matches(&self, key: VerifiedTermRunKey) -> bool {
        let s1 = self.seq.load(Ordering::Acquire);
        if s1 == 0 || (s1 & 1) == 1 {
            return false;
        }
        let eq = self.block_checksum.load(Ordering::Relaxed) == key.block_checksum
            && self.block_offset.load(Ordering::Relaxed) == key.block_offset
            && self.block_length.load(Ordering::Relaxed) == key.block_length
            && self.term_meta.load(Ordering::Relaxed) == key.term_meta;
        std::sync::atomic::fence(Ordering::Acquire);
        let s2 = self.seq.load(Ordering::Relaxed);
        eq && s1 == s2
    }

    fn write(&self, key: VerifiedTermRunKey) {
        let s = self.seq.load(Ordering::Relaxed);
        if (s & 1) == 1 {
            return;
        }
        if self
            .seq
            .compare_exchange(s, s.wrapping_add(1), Ordering::AcqRel, Ordering::Relaxed)
            .is_err()
        {
            return;
        }
        // Prevent payload-field stores from reordering before the odd seqlock
        // transition observed by concurrent readers.
        std::sync::atomic::fence(Ordering::Release);
        self.block_checksum
            .store(key.block_checksum, Ordering::Relaxed);
        self.block_offset.store(key.block_offset, Ordering::Relaxed);
        self.block_length.store(key.block_length, Ordering::Relaxed);
        self.term_meta.store(key.term_meta, Ordering::Relaxed);
        let next = s.wrapping_add(2);
        self.seq
            .store(if next == 0 { 2 } else { next }, Ordering::Release);
    }
}

/// Fixed-size inline lock-free 2-way set-associative cache of
/// `(block_offset, block_length, block_checksum, term_offset, df)` tuples whose
/// concatenated `LXP1` frames have already passed full structural payload
/// validation under this reader.
///
/// Bound to exact physical block bytes via `block_checksum`, so any on-disk
/// corruption without checksum update fails in `read_block_into`, and any
/// mutated block with a recomputed checksum misses this table and re-runs full
/// fail-closed validation across every frame before yielding a posting.
/// Uses pure `AtomicU64` seqlock slots (zero `unsafe`, zero heap allocation,
/// zero `Mutex` allocation on macOS).
#[derive(Debug)]
struct VerifiedTermRuns {
    sets: [[VerifiedTermRunSlot; VERIFIED_TERM_RUN_WAYS]; VERIFIED_TERM_RUN_SETS],
}

impl VerifiedTermRuns {
    fn new() -> Self {
        Self {
            sets: std::array::from_fn(|_| std::array::from_fn(|_| VerifiedTermRunSlot::empty())),
        }
    }

    fn contains(&self, key: VerifiedTermRunKey) -> bool {
        let set = &self.sets[key.set_index()];
        set[0].matches(key) || set[1].matches(key)
    }

    fn insert(&self, key: VerifiedTermRunKey) {
        let set = &self.sets[key.set_index()];
        if set[0].matches(key) || set[1].matches(key) {
            return;
        }
        let way = if set[0].seq.load(Ordering::Relaxed) == 0 {
            0
        } else if set[1].seq.load(Ordering::Relaxed) == 0 {
            1
        } else {
            ((key.hash() >> 16) as usize) & (VERIFIED_TERM_RUN_WAYS - 1)
        };
        set[way].write(key);
    }
}

#[derive(Debug)]
pub(super) struct LexicalProjectionReader {
    manifest: ManifestBody,
    posting_directory: PostingBlockDirectory,
    file: Arc<File>,
    config: LexicalProjectionConfig,
    runtime_max_query_terms: AtomicUsize,
    runtime_max_query_analyzed_terms: AtomicUsize,
    runtime_query_term_policy: AtomicU8,
    required_term_bytes: u64,
    producer_references: Option<ProducerReferences>,
    verified_term_runs: VerifiedTermRuns,
    // Only build-created readers retain an operation-owned metadata lease.
    _build_memory: Option<QueryMemoryLease>,
    // Admitted immutable readers retain capacity without construction execution.
    _reader_memory: Option<crate::build_memory::read::ReaderMemory>,
}

enum ManifestFile<'a> {
    Path(&'a Path),
    Held(File),
}

#[derive(Clone, Copy)]
struct ManifestIdentity {
    source_graph_commit_epoch: Option<u64>,
    analyzer_digest: u64,
    documents_digest: u64,
}

struct ManifestLoadContext<'a> {
    identity: ManifestIdentity,
    config: LexicalProjectionConfig,
    build: Option<(&'a BuildMemory, &'a RuntimeTaskContext)>,
    build_memory: Option<QueryMemoryLease>,
    captured_object: Option<hawdb_storage::immutable_object::ObjectReference>,
    lazy_verify: bool,
    raw_manifest_bytes: Option<&'a [u8]>,
    manifest_source: Option<ManifestDirectorySource<'a>>,
}

#[derive(Clone, Copy)]
pub(super) struct LexicalProjectionIdentity {
    pub generation: u64,
    pub source_graph_commit_epoch: Option<u64>,
    pub analyzer_digest: u64,
    pub documents_digest: u64,
}

#[cfg(test)]
struct ScoreTestOptions<'a> {
    delta: &'a LexicalMiniDelta,
    max_term_bytes: NonZeroU64,
    retained_score_limit: Option<usize>,
    global_statistics: Option<&'a LexicalCorpusStatistics>,
    prune_blocks: bool,
}

struct DocumentScoreContext<'a> {
    stream_idf: &'a [f64],
    delta: &'a LexicalMiniDelta,
    global_statistics: Option<&'a LexicalCorpusStatistics>,
    average_document_len: f64,
    reuse_filter: bool,
}

impl LexicalProjectionReader {
    pub(super) fn retained_capacity_bytes(&self) -> usize {
        self.manifest.blocks.iter().fold(
            std::mem::size_of::<Self>()
                .saturating_add(self.manifest.format.capacity())
                .saturating_add(self.manifest.layout.capacity())
                .saturating_add(self.manifest.artifact_file.capacity())
                .saturating_add(
                    self.manifest
                        .blocks
                        .capacity()
                        .saturating_mul(std::mem::size_of::<BlockDescriptor>()),
                )
                .saturating_add(self.posting_directory.retained_capacity_bytes())
                .saturating_add(crate::build_memory::ACCOUNT_METADATA_BYTES),
            |bytes, block| {
                bytes
                    .saturating_add(block.min_key.capacity())
                    .saturating_add(block.max_key.capacity())
            },
        )
    }

    pub(super) fn set_query_term_config(&self, config: LexicalProjectionConfig) {
        self.runtime_max_query_terms
            .store(config.max_query_terms.get(), Ordering::Release);
        self.runtime_max_query_analyzed_terms
            .store(config.max_query_analyzed_terms.get(), Ordering::Release);
        self.runtime_query_term_policy
            .store(config.query_term_policy.to_u8(), Ordering::Release);
    }

    pub(crate) fn effective_max_query_terms(&self) -> NonZeroUsize {
        NonZeroUsize::new(self.runtime_max_query_terms.load(Ordering::Acquire))
            .unwrap_or(self.config.max_query_terms)
    }

    pub(crate) fn effective_analyzed_query_term_limit(&self) -> usize {
        self.runtime_max_query_analyzed_terms
            .load(Ordering::Acquire)
            .max(self.effective_max_query_terms().get())
    }

    pub(crate) fn effective_analyzed_query_term_error(&self) -> HawDBError {
        HawDBError::Storage(format!(
            "lexical query produced more than {} analyzed terms (max_query_analyzed_terms)",
            self.effective_analyzed_query_term_limit()
        ))
    }

    pub(crate) fn effective_query_term_policy(&self) -> LexicalQueryTermPolicy {
        LexicalQueryTermPolicy::from_u8(self.runtime_query_term_policy.load(Ordering::Acquire))
    }

    pub(super) fn producer_references(&self) -> Option<ProducerReferences> {
        self.producer_references
    }

    /// Reconstruct a version's exact contribution with this reader's analyzer
    /// admission limits. Used before accepting an immutable mutation retraction.
    #[cfg(test)]
    pub(super) fn document_retraction(
        &self,
        document: &SearchDocument,
        analyzer: &SearchAnalyzerLexicon,
    ) -> Result<(u64, Vec<String>)> {
        let analyzed = analyze_delta_document(document, analyzer, self.config)?;
        Ok((
            u64::from(analyzed.document_len),
            analyzed.frequencies.into_keys().collect(),
        ))
    }

    pub(crate) fn document_id_bounds(&self) -> Option<(&str, &str)> {
        let mut blocks = self
            .manifest
            .blocks
            .iter()
            .filter(|block| block.kind == BlockKind::Documents);
        let first = blocks.next()?;
        let last = blocks.next_back().unwrap_or(first);
        Some((first.min_key.as_str(), last.max_key.as_str()))
    }

    pub(super) fn artifact_file(&self) -> &File {
        &self.file
    }

    pub(super) fn load(
        root: &Path,
        expected_source_epoch: Option<u64>,
        expected_analyzer_digest: u64,
        expected_documents_digest: u64,
        config: LexicalProjectionConfig,
    ) -> Result<Option<Arc<Self>>> {
        Self::load_named(
            root,
            MANIFEST_FILE,
            expected_source_epoch,
            expected_analyzer_digest,
            expected_documents_digest,
            config,
        )
    }

    pub(super) fn load_under_publication(
        publication: &crate::out_of_core::SearchProjectionPublishLease,
        expected_source_epoch: Option<u64>,
        expected_analyzer_digest: u64,
        expected_documents_digest: u64,
        config: LexicalProjectionConfig,
    ) -> Result<Option<Arc<Self>>> {
        let file = match publication.open_captured_child(MANIFEST_FILE) {
            Ok(file) => file,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(None),
            Err(error) => return Err(error.into()),
        };
        let bytes = crate::bounded_file::read_bounded_open_file(
            file,
            MANIFEST_FILE,
            config.max_manifest_bytes.get(),
        )?;
        let manifest = ManifestBody::decode(&bytes)?;
        let artifact = publication.open_captured_child(&manifest.artifact_file)?;
        Self::load_decoded_manifest(
            ManifestFile::Held(artifact),
            manifest,
            ManifestLoadContext {
                identity: ManifestIdentity {
                    source_graph_commit_epoch: expected_source_epoch,
                    analyzer_digest: expected_analyzer_digest,
                    documents_digest: expected_documents_digest,
                },
                config,
                build: None,
                build_memory: None,
                captured_object: None,
                lazy_verify: false,
                raw_manifest_bytes: Some(&bytes),
                manifest_source: None,
            },
        )
    }

    fn load_named(
        root: &Path,
        manifest_file: &str,
        expected_source_epoch: Option<u64>,
        expected_analyzer_digest: u64,
        expected_documents_digest: u64,
        config: LexicalProjectionConfig,
    ) -> Result<Option<Arc<Self>>> {
        if Path::new(manifest_file)
            .file_name()
            .and_then(|name| name.to_str())
            != Some(manifest_file)
        {
            return Err(HawDBError::Storage(
                "lexical projection manifest name is invalid".to_string(),
            ));
        }
        let manifest_path = root.join(manifest_file);
        if !manifest_path.exists() {
            return Ok(None);
        }
        let bytes = read_bounded_file(&manifest_path, config.max_manifest_bytes.get())?;
        let manifest_source = ManifestDirectorySource::Path {
            len: bytes.len() as u64,
            path: &manifest_path,
        };
        Self::load_manifest_bytes_with_source(
            root,
            &bytes,
            expected_source_epoch,
            expected_analyzer_digest,
            expected_documents_digest,
            config,
            None,
            false,
            Some(manifest_source),
        )
    }

    #[cfg(test)]
    pub(super) fn load_manifest_bytes(
        root: &Path,
        bytes: &[u8],
        expected_source_epoch: Option<u64>,
        expected_analyzer_digest: u64,
        expected_documents_digest: u64,
        config: LexicalProjectionConfig,
    ) -> Result<Option<Arc<Self>>> {
        Self::load_manifest_bytes_with_source(
            root,
            bytes,
            expected_source_epoch,
            expected_analyzer_digest,
            expected_documents_digest,
            config,
            None,
            false,
            None,
        )
    }

    #[allow(clippy::too_many_arguments)]
    pub(super) fn load_manifest_bytes_with_source(
        root: &Path,
        bytes: &[u8],
        expected_source_epoch: Option<u64>,
        expected_analyzer_digest: u64,
        expected_documents_digest: u64,
        config: LexicalProjectionConfig,
        fd_pool: Option<(
            &hawdb_storage::file_io::ReadOnlyFilePool,
            Option<hawdb_storage::file_io::PooledEvictionPinFactory>,
        )>,
        lazy_verify: bool,
        manifest_source: Option<ManifestDirectorySource<'_>>,
    ) -> Result<Option<Arc<Self>>> {
        if bytes.len() as u64 > config.max_manifest_bytes.get() {
            return Err(HawDBError::Storage(
                "lexical projection manifest exceeds its read budget".to_string(),
            ));
        }
        let manifest = ManifestBody::decode(bytes)?;
        let artifact_path = root.join(&manifest.artifact_file);
        let source = match fd_pool {
            Some((pool, pin_factory)) => ManifestFile::Held(File::open_pooled_read_only_with_pin(
                pool,
                &artifact_path,
                manifest.artifact_len,
                pin_factory,
            )?),
            None => ManifestFile::Path(&artifact_path),
        };
        Self::load_decoded_manifest(
            source,
            manifest,
            ManifestLoadContext {
                identity: ManifestIdentity {
                    source_graph_commit_epoch: expected_source_epoch,
                    analyzer_digest: expected_analyzer_digest,
                    documents_digest: expected_documents_digest,
                },
                config,
                build: None,
                build_memory: None,
                captured_object: None,
                lazy_verify,
                raw_manifest_bytes: Some(bytes),
                manifest_source,
            },
        )
    }

    #[allow(clippy::too_many_arguments)]
    pub(super) fn load_captured_manifest_bytes_with_object(
        bytes: &[u8],
        expected_source_epoch: Option<u64>,
        expected_analyzer_digest: u64,
        expected_documents_digest: u64,
        config: LexicalProjectionConfig,
        file: File,
        generation: u64,
        captured_object: Option<hawdb_storage::immutable_object::ObjectReference>,
    ) -> Result<Option<Arc<Self>>> {
        if bytes.len() as u64 > config.max_manifest_bytes.get() {
            return Err(HawDBError::Execution(
                "captured lexical manifest exceeds read ceiling".into(),
            ));
        }
        let manifest = ManifestBody::decode(bytes)?;
        if manifest.generation != generation {
            return Err(HawDBError::StorageIntegrity(
                "captured lexical generation mismatch".into(),
            ));
        }
        Self::load_decoded_manifest(
            ManifestFile::Held(file),
            manifest,
            ManifestLoadContext {
                identity: ManifestIdentity {
                    source_graph_commit_epoch: expected_source_epoch,
                    analyzer_digest: expected_analyzer_digest,
                    documents_digest: expected_documents_digest,
                },
                config,
                build: None,
                build_memory: None,
                captured_object,
                lazy_verify: false,
                raw_manifest_bytes: None,
                manifest_source: None,
            },
        )
    }

    fn load_decoded_manifest(
        artifact_file: ManifestFile<'_>,
        decoded: ManifestBody,
        load: ManifestLoadContext<'_>,
    ) -> Result<Option<Arc<Self>>> {
        let ManifestLoadContext {
            identity,
            config,
            build: context,
            build_memory,
            captured_object,
            lazy_verify,
            raw_manifest_bytes,
            manifest_source,
        } = load;
        // Bind after the lease so the decoded payload drops first on every early return.
        let mut manifest = decoded;
        let task = context.map(|(_, task)| task);
        task.map_or(Ok(()), checkpoint)?;
        if manifest.source_graph_commit_epoch != identity.source_graph_commit_epoch
            || manifest.analyzer_digest != identity.analyzer_digest
            || manifest.documents_digest != identity.documents_digest
        {
            return Ok(None);
        }
        let required_term_bytes = manifest.required_term_bytes(task)?;
        admit_term_bytes(required_term_bytes, config.max_term_bytes)?;
        for block in &manifest.blocks {
            task.map_or(Ok(()), checkpoint)?;
            if block.length > config.max_block_bytes.get() {
                return Err(HawDBError::Storage(
                    "lexical projection contains a block above the read admission limit"
                        .to_string(),
                ));
            }
        }
        let file = match artifact_file {
            ManifestFile::Path(path) => File::open(path)?,
            ManifestFile::Held(file) => file,
        };
        if file.metadata()?.len() != manifest.artifact_len {
            return Err(HawDBError::Storage(
                "lexical projection artifact length mismatch".to_string(),
            ));
        }
        let skip_full_digest = lazy_verify
            || captured_object.is_some_and(|reference| {
                reader_admission::known_verified_lexical_checksum(reference)
                    == Some(manifest.artifact_checksum)
                    && hawdb_storage::immutable_object::verified_file_unchanged(reference, &file)
            });
        if !skip_full_digest {
            let (length, digest) = match context {
                Some((memory, task)) => build_manifest::file_digest(&file, memory, task)?,
                None => file_digest(&file)?,
            };
            if length != manifest.artifact_len || digest != manifest.artifact_checksum {
                return Err(HawDBError::Storage(
                    "lexical projection artifact checksum mismatch".to_string(),
                ));
            }
            if let Some(reference) = captured_object
                && hawdb_storage::immutable_object::verified_file_unchanged(reference, &file)
            {
                reader_admission::remember_verified_lexical_checksum(
                    reference,
                    manifest.artifact_checksum,
                );
            }
        }
        let mut header = [0u8; 24];
        let mut cloned = file.try_clone()?;
        cloned.seek(SeekFrom::Start(0))?;
        cloned.read_exact(&mut header)?;
        task.map_or(Ok(()), checkpoint)?;
        if &header[..16] != ARTIFACT_HEADER
            || u64::from_le_bytes(header[16..24].try_into().unwrap()) != manifest.generation
        {
            return Err(HawDBError::Storage(
                "lexical projection artifact header mismatch".to_string(),
            ));
        }
        let posting_directory = PostingBlockDirectory::build(
            &mut manifest.blocks,
            raw_manifest_bytes,
            manifest_source,
            config.max_block_bytes.get(),
        )?;
        Ok(Some(Arc::new(Self {
            manifest,
            posting_directory,
            file: Arc::new(file),
            config,
            runtime_max_query_terms: AtomicUsize::new(config.max_query_terms.get()),
            runtime_max_query_analyzed_terms: AtomicUsize::new(
                config.max_query_analyzed_terms.get(),
            ),
            runtime_query_term_policy: AtomicU8::new(config.query_term_policy.to_u8()),
            required_term_bytes,
            producer_references: None,
            verified_term_runs: VerifiedTermRuns::new(),
            _build_memory: build_memory,
            _reader_memory: None,
        })))
    }

    pub(super) fn generation(&self) -> u64 {
        self.manifest.generation
    }

    pub(super) fn artifact_len(&self) -> u64 {
        self.manifest.artifact_len
    }

    #[cfg(test)]
    pub(crate) fn diag_block_stats(
        &self,
    ) -> (u64, u64, usize, usize, usize, usize, usize, bool, usize) {
        let mut doc_blocks = 0usize;
        let mut inline_bytes = 0usize;
        let mut str_cap_bytes = 0usize;
        let mut str_len_bytes = 0usize;
        for b in &self.manifest.blocks {
            inline_bytes += std::mem::size_of_val(b);
            str_cap_bytes += b.min_key.capacity() + b.max_key.capacity();
            str_len_bytes += b.min_key.len() + b.max_key.len();
            if b.kind == BlockKind::Documents {
                doc_blocks += 1;
            }
        }
        (
            self.manifest.posting_count,
            self.manifest.posting_bytes,
            doc_blocks,
            self.posting_directory
                .posting_block_count(&self.manifest.blocks),
            inline_bytes,
            str_cap_bytes,
            str_len_bytes,
            self.posting_directory.is_paged(),
            self.posting_directory.anchor_count(),
        )
    }

    pub(super) fn validate_term_limit(&self, max_term_bytes: NonZeroU64) -> Result<()> {
        admit_term_bytes(self.required_term_bytes, max_term_bytes)
    }

    #[cfg(test)]
    fn posting_blocks(&self, term: &str) -> impl Iterator<Item = &BlockDescriptor> {
        self.posting_blocks_in(self.posting_block_range(term))
            .iter()
    }

    #[cfg(test)]
    pub(super) fn tokenize_query(
        &self,
        text: &str,
        analyzer: &SearchAnalyzerLexicon,
        max_term_bytes: NonZeroU64,
    ) -> Result<BTreeSet<String>> {
        self.tokenize_query_with_policy(
            text,
            analyzer,
            max_term_bytes,
            self.config.oversized_term_policy,
        )
    }

    pub(super) fn tokenize_query_with_policy(
        &self,
        text: &str,
        analyzer: &SearchAnalyzerLexicon,
        max_term_bytes: NonZeroU64,
        oversized_term_policy: SearchLexicalOversizedTermPolicy,
    ) -> Result<BTreeSet<String>> {
        if text.len() as u64 > self.config.query_memory_bytes.get() {
            return Err(self.query_memory_error(
                "lexical query source",
                text.len() as u64,
                0,
                "lexical query source exceeds its memory budget",
            ));
        }
        let mut terms = BTreeSet::new();
        let mut retained_bytes = 0u64;
        let control = crate::analyzer_stream::Control {
            query: true,
            skip_term_bytes_above: match oversized_term_policy {
                SearchLexicalOversizedTermPolicy::Reject => None,
                SearchLexicalOversizedTermPolicy::Skip => Some(max_term_bytes),
            },
            ..crate::analyzer_stream::Control::default()
        };
        crate::analyzer_stream::visit_token_list_with_control(
            text,
            analyzer,
            control,
            |term, _| {
                if !admit_or_skip_term_bytes(
                    term.len() as u64,
                    max_term_bytes,
                    oversized_term_policy,
                )? {
                    return Ok(());
                }
                if !terms.contains(&term) {
                    if terms.len() >= self.effective_analyzed_query_term_limit() {
                        return Err(self.effective_analyzed_query_term_error());
                    }
                    let requested = (term.len() as u64).saturating_add(32);
                    let next_bytes = retained_bytes.saturating_add(requested);
                    if next_bytes > self.config.query_memory_bytes.get() {
                        return Err(self.query_memory_error(
                            "lexical query terms",
                            requested,
                            retained_bytes,
                            "lexical query terms exceed their memory budget",
                        ));
                    }
                    retained_bytes = next_bytes;
                    terms.insert(term);
                }
                Ok(())
            },
        )?;
        Ok(terms)
    }

    fn query_memory_error(
        &self,
        owner: &str,
        requested: u64,
        used: u64,
        message: impl Into<String>,
    ) -> HawDBError {
        ResourceBudgetError {
            resource: ResourceBudgetKind::MemoryBytes,
            scope: ResourceBudgetScope::Operator,
            owner: owner.into(),
            memory_class: None,
            requested,
            used,
            budget: self.config.query_memory_bytes.get(),
            budget_option:
                hawdb_core::ResourceBudgetOption::LexicalProjectionConfigQueryMemoryBytes,
            message: message.into(),
            retryable: false,
        }
        .into()
    }

    pub(super) fn query_statistics(
        &self,
        query_terms: &BTreeSet<String>,
        max_term_bytes: NonZeroU64,
    ) -> Result<LexicalCorpusStatistics> {
        self.query_statistics_with_context(query_terms, max_term_bytes, None)
    }

    fn query_statistics_with_context(
        &self,
        query_terms: &BTreeSet<String>,
        max_term_bytes: NonZeroU64,
        context: Option<QueryContext<'_>>,
    ) -> Result<LexicalCorpusStatistics> {
        self.query_statistics_for_terms(query_terms, max_term_bytes, context)
    }

    fn query_statistics_for_terms<T: Borrow<str> + Ord>(
        &self,
        query_terms: &BTreeSet<T>,
        max_term_bytes: NonZeroU64,
        context: Option<QueryContext<'_>>,
    ) -> Result<LexicalCorpusStatistics> {
        let resolved = self.resolve_posting_blocks(query_terms, context)?;
        self.query_statistics_in_resolved(query_terms, &resolved, max_term_bytes, context, None)
    }

    pub(crate) fn query_statistics_cached<T: Borrow<str> + Ord>(
        &self,
        query_terms: &BTreeSet<T>,
        max_term_bytes: NonZeroU64,
        context: Option<QueryContext<'_>>,
        cache: Option<&PostingBlockCache>,
    ) -> Result<LexicalCorpusStatistics> {
        let resolved = self.resolve_posting_blocks(query_terms, context)?;
        self.query_statistics_in_resolved(query_terms, &resolved, max_term_bytes, context, cache)
    }

    fn query_statistics_in_resolved<T: Borrow<str> + Ord>(
        &self,
        query_terms: &BTreeSet<T>,
        resolved: &ResolvedPostingBlocks<'_>,
        max_term_bytes: NonZeroU64,
        context: Option<QueryContext<'_>>,
        cache: Option<&PostingBlockCache>,
    ) -> Result<LexicalCorpusStatistics> {
        let ranges = resolved.ranges();
        debug_assert_eq!(ranges.len(), query_terms.len());
        query_context::check(context)?;
        self.validate_term_limit(max_term_bytes)?;
        if query_terms.len() > self.effective_analyzed_query_term_limit() {
            return Err(self.effective_analyzed_query_term_error());
        }
        for term in query_terms.iter().map(query_term) {
            admit_term_bytes(term.len() as u64, max_term_bytes)?;
        }
        let relevant_block_bytes = resolved.statistics_block_bytes();
        if relevant_block_bytes > self.config.query_memory_bytes.get() {
            return Err(self.query_memory_error(
                "lexical query statistics",
                relevant_block_bytes,
                0,
                format!(
                    "lexical query statistics require {relevant_block_bytes} bytes, exceeding {}",
                    self.config.query_memory_bytes
                ),
            ));
        }
        let mut document_frequencies = query_terms
            .iter()
            .map(query_term)
            .map(|term| (term.to_owned(), 0u64))
            .collect::<BTreeMap<_, _>>();
        let mut bytes_read = 0u64;
        let terms = query_terms.iter().map(query_term).collect::<Vec<_>>();
        // Ranges are ordered by both bounds. A block below `visited` was read
        // for an earlier term together with every later term covering it.
        let mut visited = 0usize;
        let mut buffer = PostingReadBuffer::default();
        for (first_term, range) in ranges.iter().enumerate() {
            for index in range.start.max(visited)..range.end {
                query_context::check(context)?;
                let block = resolved.block(index);
                let (dictionary, read) = buffer.read_cached(
                    self,
                    block,
                    context.map(|context| context.task),
                    cache,
                    context,
                )?;
                bytes_read = bytes_read.saturating_add(read);
                let count = dictionary.as_fst().as_inner().count;
                catch_dictionary_panic(|| {
                    for (term, _) in terms[first_term..]
                        .iter()
                        .zip(&ranges[first_term..])
                        .take_while(|(_, range)| range.start <= index)
                        .filter(|(_, range)| index < range.end)
                    {
                        let Some(value) = dictionary.get(term) else {
                            continue;
                        };
                        let (_, document_frequency) = unpack_dictionary_value(value)?;
                        if document_frequency > count {
                            return Err(HawDBError::Storage(
                                "lexical term dictionary count exceeds its block".to_string(),
                            ));
                        }
                        let entry = document_frequencies
                            .get_mut(*term)
                            .expect("query term was inserted before block lookup");
                        *entry = entry
                            .checked_add(u64::from(document_frequency))
                            .ok_or_else(|| {
                                HawDBError::Storage(
                                    "lexical term document frequency overflows".to_string(),
                                )
                            })?;
                    }
                    Ok(())
                })?;
            }
            visited = visited.max(range.end);
        }
        Ok(LexicalCorpusStatistics {
            document_count: usize::try_from(self.manifest.document_count).unwrap_or(usize::MAX),
            total_document_len: self.manifest.total_document_len,
            document_frequencies,
            bytes_read,
        })
    }

    pub(super) fn score_with_stable_filter(
        &self,
        query_terms: &BTreeSet<String>,
        delta: &LexicalMiniDelta,
        retained_score_limit: Option<usize>,
        allowed: impl FnMut(&str) -> Result<bool>,
    ) -> Result<LexicalQueryReport> {
        self.score_terms_with_stable_filter(
            query_terms,
            ScoringInputs {
                posting_cache: None,
                complete_candidate_limit: None,
                delta,
                max_term_bytes: self.config.max_term_bytes,
                retained_score_limit,
                global_statistics: None,
                prune_blocks: false,
                context: None,
            },
            allowed,
        )
        .map(|output| output.report)
    }

    #[cfg(test)]
    pub(super) fn score(
        &self,
        query_terms: &BTreeSet<String>,
        delta: &LexicalMiniDelta,
        retained_score_limit: Option<usize>,
        allowed: impl FnMut(&str) -> Result<bool>,
    ) -> Result<LexicalQueryReport> {
        self.score_with_term_limit(
            query_terms,
            delta,
            self.config.max_term_bytes,
            retained_score_limit,
            allowed,
        )
    }

    #[cfg(test)]
    pub(super) fn score_with_term_limit(
        &self,
        query_terms: &BTreeSet<String>,
        delta: &LexicalMiniDelta,
        max_term_bytes: NonZeroU64,
        retained_score_limit: Option<usize>,
        allowed: impl FnMut(&str) -> Result<bool>,
    ) -> Result<LexicalQueryReport> {
        self.score_with_term_limit_and_statistics(
            query_terms,
            ScoreTestOptions {
                delta,
                max_term_bytes,
                retained_score_limit,
                global_statistics: None,
                prune_blocks: false,
            },
            allowed,
        )
    }

    /// Scores one generation while optionally skipping posting blocks whose
    /// frame-header bound cannot reach the retained floor. Callers that report
    /// `matching_document_count` as a user-visible total (the text route) must
    /// pass `false`: skipping changes that count, not the retained window.
    #[cfg(test)]
    pub(super) fn score_with_global_statistics_and_pruning(
        &self,
        query_terms: &BTreeSet<String>,
        max_term_bytes: NonZeroU64,
        retained_score_limit: Option<usize>,
        statistics: &LexicalCorpusStatistics,
        prune_blocks: bool,
        allowed: impl FnMut(&str) -> Result<bool>,
    ) -> Result<LexicalQueryReport> {
        self.score_with_term_limit_and_statistics(
            query_terms,
            ScoreTestOptions {
                delta: &LexicalMiniDelta::default(),
                max_term_bytes,
                retained_score_limit,
                global_statistics: Some(statistics),
                prune_blocks,
            },
            allowed,
        )
    }

    #[cfg(test)]
    fn score_with_term_limit_and_statistics(
        &self,
        query_terms: &BTreeSet<String>,
        options: ScoreTestOptions<'_>,
        allowed: impl FnMut(&str) -> Result<bool>,
    ) -> Result<LexicalQueryReport> {
        self.score_accounted(
            query_terms,
            ScoringInputs {
                posting_cache: None,
                complete_candidate_limit: None,
                delta: options.delta,
                max_term_bytes: options.max_term_bytes,
                retained_score_limit: options.retained_score_limit,
                global_statistics: options.global_statistics,
                prune_blocks: options.prune_blocks,
                context: None,
            },
            allowed,
        )
        .map(|output| output.report)
    }

    #[cfg(test)]
    fn score_accounted(
        &self,
        query_terms: &BTreeSet<String>,
        inputs: ScoringInputs<'_>,
        allowed: impl FnMut(&str) -> Result<bool>,
    ) -> Result<AccountedQueryReport> {
        self.score_terms_accounted(query_terms, inputs, allowed)
    }

    pub(super) fn score_terms_accounted<T: Borrow<str> + Ord>(
        &self,
        query_terms: &BTreeSet<T>,
        inputs: ScoringInputs<'_>,
        allowed: impl FnMut(&str) -> Result<bool>,
    ) -> Result<AccountedQueryReport> {
        self.score_terms_with_filter(query_terms, inputs, false, None, None, allowed)
    }

    /// Internal predicates over a pinned view may reuse one result per document.
    /// Arbitrary host callbacks must keep using `score_terms_accounted`.
    pub(super) fn score_terms_with_stable_filter<T: Borrow<str> + Ord>(
        &self,
        query_terms: &BTreeSet<T>,
        inputs: ScoringInputs<'_>,
        allowed: impl FnMut(&str) -> Result<bool>,
    ) -> Result<AccountedQueryReport> {
        self.score_terms_with_stable_filter_and_floor(query_terms, inputs, None, allowed)
    }

    pub(super) fn score_terms_with_stable_filter_and_floor<T: Borrow<str> + Ord>(
        &self,
        query_terms: &BTreeSet<T>,
        inputs: ScoringInputs<'_>,
        floor: Option<f64>,
        allowed: impl FnMut(&str) -> Result<bool>,
    ) -> Result<AccountedQueryReport> {
        self.score_terms_with_filter(query_terms, inputs, true, floor, None, allowed)
    }

    pub(super) fn score_terms_with_allowed_ordinals_and_floor<T: Borrow<str> + Ord>(
        &self,
        query_terms: &BTreeSet<T>,
        inputs: ScoringInputs<'_>,
        floor: Option<f64>,
        allowed_ordinals: &[u64],
        allowed: impl FnMut(&str) -> Result<bool>,
    ) -> Result<AccountedQueryReport> {
        self.score_terms_with_filter(
            query_terms,
            inputs,
            true,
            floor,
            Some(allowed_ordinals),
            allowed,
        )
    }

    fn score_terms_with_filter<T: Borrow<str> + Ord>(
        &self,
        query_terms: &BTreeSet<T>,
        inputs: ScoringInputs<'_>,
        reuse_filter: bool,
        inherited_floor: Option<f64>,
        allowed_ordinals: Option<&[u64]>,
        mut allowed: impl FnMut(&str) -> Result<bool>,
    ) -> Result<AccountedQueryReport> {
        let ScoringInputs {
            complete_candidate_limit,
            delta,
            max_term_bytes,
            retained_score_limit,
            global_statistics,
            prune_blocks,
            context,
            posting_cache,
        } = inputs;
        query_context::check(context)?;
        self.validate_term_limit(max_term_bytes)?;
        for term in query_terms.iter().map(query_term) {
            admit_term_bytes(term.len() as u64, max_term_bytes)?;
        }
        let max_query_terms = self.effective_max_query_terms();
        if query_terms.len() > max_query_terms.get() {
            return Err(HawDBError::Storage(format!(
                "lexical query scores {} terms, exceeding max_query_terms {}; \
                 select the most selective terms first",
                query_terms.len(),
                max_query_terms
            )));
        }
        if query_terms.is_empty() {
            return query_context::complete(
                context,
                AccountedQueryReport {
                    report: LexicalQueryReport::default(),
                    _memory: None,
                },
            );
        }
        let document_mapping_bytes = self
            .document_blocks()
            .iter()
            .map(|block| block.length)
            .max()
            .unwrap_or(0);
        // Resolve each term's posting blocks once; statistics, admission and
        // streams all reuse these ranges instead of rescanning the manifest.
        let resolved = self.resolve_posting_blocks(query_terms, context)?;
        let ranges = resolved.ranges();
        // Encoded bytes are shared by every term cursor. Decoded postings stay
        // private because cursors can advance through different frames.
        let encoded_block_bytes = resolved.statistics_block_bytes();
        // Bound simultaneous decoded postings across active streams by the tighter
        // of (a) per-term single-block/df caps and (b) the total postings across
        // all distinct physical blocks covered by the query, avoiding O(terms * block_entries)
        // over-reservation when many query terms share one ~1 MiB posting block.
        let mut per_term_cap = 0u64;
        let mut per_term_overhead = 0u64;
        for (term, range) in query_terms.iter().map(query_term).zip(ranges) {
            let (max_entries, references) = resolved.blocks_in(range.clone()).iter().fold(
                (0u64, 0u64),
                |(entries, count), block| {
                    (
                        entries.max(u64::from(block.entry_count)),
                        count.saturating_add(1),
                    )
                },
            );
            let term_cap = match global_statistics {
                Some(statistics) => max_entries.min(statistics.document_frequency(term)),
                None => max_entries,
            };
            per_term_cap = per_term_cap.saturating_add(term_cap);
            per_term_overhead = per_term_overhead
                .saturating_add(
                    references.saturating_mul(2 * std::mem::size_of::<&BlockDescriptor>() as u64),
                )
                .saturating_add((term.len() as u64).saturating_mul(3))
                .saturating_add(32);
        }
        let mut sorted_ranges: Vec<(usize, usize)> =
            ranges.iter().map(|r| (r.start, r.end)).collect();
        sorted_ranges.sort_unstable();
        let mut distinct_block_entries = 0u64;
        let mut distinct_block_bytes = 0u64;
        let mut distinct_blocks = 0usize;
        let mut visited_block = 0usize;
        for (start, end) in sorted_ranges {
            let from = start.max(visited_block);
            if from < end {
                distinct_blocks = distinct_blocks.saturating_add(end - from);
                for block in resolved.blocks_in(from..end) {
                    distinct_block_entries =
                        distinct_block_entries.saturating_add(u64::from(block.entry_count));
                    distinct_block_bytes = distinct_block_bytes
                        .saturating_add(block.length)
                        .saturating_add(MAP_ENTRY_BYTES as u64);
                }
                visited_block = end;
            }
        }
        let decoded_entry_slots = per_term_cap.min(distinct_block_entries);
        let admitted_stream_bytes = encoded_block_bytes
            .saturating_mul(2)
            .saturating_add(document_mapping_bytes)
            .saturating_add(
                decoded_entry_slots.saturating_mul(4 * std::mem::size_of::<QueryPosting>() as u64),
            )
            .saturating_add(per_term_overhead);
        if admitted_stream_bytes > self.config.query_memory_bytes.get() {
            return Err(self.query_memory_error(
                "lexical query streams",
                admitted_stream_bytes,
                0,
                format!(
                    "lexical query streams require {admitted_stream_bytes} bytes, exceeding {}",
                    self.config.query_memory_bytes
                ),
            ));
        }
        if let Some(cache) = posting_cache {
            cache.prepare_scoring(admitted_stream_bytes, self.config.query_memory_bytes.get());
        }
        let _working = context
            .map(|context| {
                let mut bytes = usize::try_from(admitted_stream_bytes).map_err(|_| {
                    HawDBError::Execution("lexical query workspace exceeds address space".into())
                })?;
                // Keep room for encoded document-block transitions (`Vec::resize`
                // growth up to 2x across `document_mapping_bytes` + this slot).
                let document_bytes = usize::try_from(document_mapping_bytes).map_err(|_| {
                    HawDBError::Execution("lexical document block exceeds address space".into())
                })?;
                bytes = checked_add(bytes, document_bytes)?;
                for _ in query_terms {
                    bytes = checked_add(bytes, 4 * MAP_ENTRY_BYTES)?;
                }
                PostingBlockCache::reclaim_on_refusal(posting_cache, || {
                    context.memory.reserve(bytes)
                })
            })
            .transpose()?;
        let local_statistics = global_statistics
            .is_none()
            .then(|| {
                self.query_statistics_in_resolved(
                    query_terms,
                    &resolved,
                    max_term_bytes,
                    context,
                    posting_cache,
                )
            })
            .transpose()?;
        let (document_count, total_document_len) = global_statistics.map_or_else(
            || {
                delta.projected_corpus(
                    self.manifest.document_count,
                    self.manifest.total_document_len,
                )
            },
            |statistics| (statistics.document_count, statistics.total_document_len),
        );
        query_context::check(context)?;
        let mut bytes_read = local_statistics
            .as_ref()
            .map_or(0, |statistics| statistics.bytes_read);
        if document_count == 0 {
            return query_context::complete(
                context,
                AccountedQueryReport {
                    report: LexicalQueryReport::default(),
                    _memory: None,
                },
            );
        }
        let mut document_frequency = BTreeMap::new();
        let mut postings_visited = 0u64;
        for term in query_terms.iter().map(query_term) {
            document_frequency.insert(
                term.to_owned(),
                match global_statistics {
                    Some(statistics) => {
                        usize::try_from(statistics.document_frequency(term)).unwrap_or(usize::MAX)
                    }
                    None => delta.projected_document_frequency(
                        term,
                        local_statistics
                            .as_ref()
                            .expect("local statistics are present without global statistics")
                            .document_frequency(term),
                    ),
                },
            );
        }
        let average_document_len = (total_document_len as f64 / document_count as f64).max(1.0);
        let mut collector = PostingBlockCache::reclaim_on_refusal(posting_cache, || {
            ScoreCollector::new(
                retained_score_limit,
                self.config.max_query_score_entries.get(),
                context,
            )
        })?
        .with_posting_cache(posting_cache)
        .with_complete_candidate_limit(complete_candidate_limit);
        let mut streams = Vec::new();
        let encoded = RefCell::new(PostingReadBuffer::default());
        let mut stream_idf = Vec::new();
        let mut stream_remaining_upper = Vec::new();
        let mut active_stream_count = 0usize;
        let mut candidate_postings = 0u64;
        for term in query_terms.iter().map(query_term) {
            let df = document_frequency.get(term).copied().unwrap_or(0);
            candidate_postings = candidate_postings.saturating_add(df as u64);
            if df > 0 {
                active_stream_count += 1;
            }
        }
        let prune = prune_blocks
            && collector.has_floor()
            && candidate_postings >= self.config.pruning_min_postings;
        let single_stream = active_stream_count <= 1;
        let shares_single_block = distinct_blocks <= 1;
        // For exhaustive multi-block queries, only allow cache-backed lazy
        // decoding when the cache can hold all distinct blocks concurrently;
        // pruned queries and dynamic evictions are additionally bounded by
        // switching the remaining run to eager decoding on the first reload.
        let allow_cached_lazy = prune
            || allowed_ordinals.is_some()
            || posting_cache
                .is_some_and(|cache| cache.can_hold_distinct_blocks(self, distinct_block_bytes));
        for (term, range) in query_terms.iter().map(query_term).zip(ranges) {
            let df = document_frequency.get(term).copied().unwrap_or(0);
            if df > 0 {
                let term_idf = idf(document_count, df);
                streams.push(
                    TermPostingStream::with_context(
                        self,
                        term,
                        resolved.blocks_in(range.clone()),
                        context,
                        &encoded,
                    )
                    .with_cache(posting_cache)
                    .with_lazy_eligibility(single_stream, shares_single_block, allow_cached_lazy)
                    .with_scoring_upper_bound(term_idf, average_document_len),
                );
                stream_idf.push(term_idf);
                stream_remaining_upper.push(bm25_term_upper_bound(
                    term_idf,
                    u32::MAX,
                    average_document_len,
                ));
            }
        }
        let mut documents = DocumentLookup::new(self, context.map(|context| context.task));
        let mut group: Vec<(usize, QueryPosting)> = Vec::new();
        let mut blocks_skipped = 0u64;
        let mut frontier = (!prune && allowed_ordinals.is_none() && streams.len() >= 8)
            .then(|| posting_merge::OrdinalFrontier::new(streams.len()));
        let mut order: Vec<(u64, usize)> = Vec::with_capacity(if prune && streams.len() > 1 {
            streams.len()
        } else {
            0
        });
        let mut allowed_cursor = 0usize;
        if let Some(allowed_ords) = allowed_ordinals {
            if allowed_ords.is_empty() {
                for stream in &streams {
                    blocks_skipped = blocks_skipped.saturating_add(stream.unread_blocks());
                }
                streams.clear();
            } else {
                let first_target = allowed_ords[0];
                if first_target > 0 {
                    for stream in &mut streams {
                        stream.skip_to(first_target)?;
                    }
                }
            }
        }
        if streams.is_empty() {
            // No matching ordinals remain after initial skip.
        } else if streams.len() == 1 {
            let stream = &mut streams[0];
            let term_idf = stream_idf[0];
            let term_max_upper = stream_remaining_upper[0];
            loop {
                query_context::check(context)?;
                let Some(ordinal) = stream.peek_ordinal()? else {
                    break;
                };
                if let Some(allowed_ords) = allowed_ordinals {
                    if allowed_cursor < allowed_ords.len() && allowed_ords[allowed_cursor] < ordinal
                    {
                        allowed_cursor += allowed_ords[allowed_cursor..]
                            .partition_point(|&allowed_ord| allowed_ord < ordinal);
                    }
                    if allowed_cursor >= allowed_ords.len() {
                        blocks_skipped = blocks_skipped.saturating_add(stream.unread_blocks());
                        break;
                    }
                    let target = allowed_ords[allowed_cursor];
                    if target > ordinal {
                        stream.skip_to(target)?;
                        continue;
                    }
                }
                if prune
                    && let Some(floor) = match (collector.floor(), inherited_floor) {
                        (Some(local), Some(global)) => Some(local.max(global)),
                        (local, global) => local.or(global),
                    }
                    && stream.cached_upper_bound < floor
                {
                    if term_max_upper < floor {
                        blocks_skipped = blocks_skipped.saturating_add(stream.unread_blocks());
                        break;
                    }
                    let target = stream
                        .bounds
                        .map(|bounds| bounds.last)
                        .unwrap_or(ordinal)
                        .checked_add(1)
                        .ok_or_else(|| {
                            HawDBError::Storage(
                                "lexical block ordinal boundary overflow".to_string(),
                            )
                        })?;
                    stream.skip_to(target)?;
                    continue;
                }
                let posting = stream.take().expect("peeked lexical posting exists");
                let (document_id, document_len) = documents.get(ordinal)?;
                score_document(
                    document_id,
                    document_len,
                    &[(0, posting)],
                    DocumentScoreContext {
                        stream_idf: &[term_idf],
                        delta,
                        global_statistics,
                        average_document_len,
                        reuse_filter,
                    },
                    &mut allowed,
                    &mut collector,
                )?;
            }
        } else {
            loop {
                query_context::check(context)?;
                let floor = if prune {
                    match (collector.floor(), inherited_floor) {
                        (Some(local), Some(global)) => Some(local.max(global)),
                        (local, global) => local.or(global),
                    }
                } else {
                    None
                };
                let ordinal = if let Some(frontier) = &mut frontier {
                    frontier.next_group(&mut streams, &mut group)?
                } else {
                    order.clear();
                    let mut next_ordinal: Option<u64> = None;
                    for (index, stream) in streams.iter_mut().enumerate() {
                        if let Some(ordinal) = stream.peek_ordinal()? {
                            if floor.is_some() {
                                order.push((ordinal, index));
                            } else {
                                // Exhaustive scoring and WAND warmup only need the
                                // next ID, without storing or sorting the cursors.
                                next_ordinal =
                                    Some(next_ordinal.map_or(ordinal, |next| next.min(ordinal)));
                            }
                        }
                    }
                    if floor.is_some() {
                        if order.len() <= 16 {
                            for i in 1..order.len() {
                                let item = order[i];
                                let mut j = i;
                                while j > 0 && order[j - 1] > item {
                                    order[j] = order[j - 1];
                                    j -= 1;
                                }
                                order[j] = item;
                            }
                        } else {
                            order.sort_unstable();
                        }
                        order.first().map(|&(ordinal, _)| ordinal)
                    } else {
                        next_ordinal
                    }
                };
                let Some(ordinal) = ordinal else {
                    break;
                };
                if let Some(allowed_ords) = allowed_ordinals {
                    if allowed_cursor < allowed_ords.len() && allowed_ords[allowed_cursor] < ordinal
                    {
                        allowed_cursor += allowed_ords[allowed_cursor..]
                            .partition_point(|&allowed_ord| allowed_ord < ordinal);
                    }
                    if allowed_cursor >= allowed_ords.len() {
                        for stream in &streams {
                            blocks_skipped = blocks_skipped.saturating_add(stream.unread_blocks());
                        }
                        break;
                    }
                    let target = allowed_ords[allowed_cursor];
                    if target > ordinal {
                        for stream in &mut streams {
                            if stream
                                .peek_ordinal()?
                                .is_some_and(|candidate| candidate < target)
                            {
                                stream.skip_to(target)?;
                            }
                        }
                        continue;
                    }
                }
                if let Some(floor) = floor {
                    // Block-Max WAND pivot over per-128-posting-frame upper bounds:
                    // cursors are already sorted in ordinal order, so one O(m)
                    // prefix scan over pre-cached per-frame upper bounds finds the
                    // pivot. If floating-point reassociation lands within m*EPSILON
                    // of `floor`, fall back to exact term-order summation so we can
                    // never falsely prune a boundary tie (#2210).
                    let eps_margin = (order.len() as f64) * f64::EPSILON;
                    let exact_term_order_upper = |candidate: u64| {
                        streams.iter().fold(0.0, |upper, stream| {
                            if stream
                                .peeked
                                .as_ref()
                                .is_some_and(|posting| posting.ordinal <= candidate)
                            {
                                upper + stream.cached_upper_bound
                            } else {
                                upper
                            }
                        })
                    };
                    let mut upper = 0.0_f64;
                    let mut pivot = None;
                    let mut cursor = 0usize;
                    while cursor < order.len() {
                        let candidate = order[cursor].0;
                        while cursor < order.len() && order[cursor].0 == candidate {
                            upper += streams[order[cursor].1].cached_upper_bound;
                            cursor += 1;
                        }
                        if upper >= floor
                            || (upper + upper * eps_margin >= floor
                                && exact_term_order_upper(candidate) >= floor)
                        {
                            pivot = Some(candidate);
                            break;
                        }
                    }
                    // A current-frame bound says nothing about a later frame's
                    // frequency. Only a bound valid for every remaining posting
                    // can terminate the pass rather than advance to a boundary.
                    if pivot.is_none() {
                        let remaining_upper = streams.iter().zip(&stream_remaining_upper).fold(
                            0.0,
                            |upper, (stream, &term_max)| {
                                if stream.peeked.is_some() {
                                    upper + term_max
                                } else {
                                    upper
                                }
                            },
                        );
                        if remaining_upper < floor {
                            for stream in &streams {
                                blocks_skipped =
                                    blocks_skipped.saturating_add(stream.unread_blocks());
                            }
                            break;
                        }
                    }
                    let boundary = order
                        .iter()
                        .filter_map(|&(_, index)| streams[index].bounds.map(|bounds| bounds.last))
                        .min()
                        .unwrap_or(ordinal)
                        .checked_add(1)
                        .ok_or_else(|| {
                            HawDBError::Storage(
                                "lexical block ordinal boundary overflow".to_string(),
                            )
                        })?;
                    let target = pivot.map_or(boundary, |pivot| pivot.min(boundary));
                    if target > ordinal {
                        for &(candidate, index) in &order {
                            if candidate < target {
                                streams[index].skip_to(target)?;
                            }
                        }
                        continue;
                    }
                }
                if frontier.is_none() {
                    group.clear();
                    if floor.is_some() {
                        for &(candidate, index) in &order {
                            if candidate != ordinal {
                                break;
                            }
                            let posting = streams[index]
                                .take()
                                .expect("peeked lexical posting exists");
                            group.push((index, posting));
                        }
                    } else {
                        for (index, stream) in streams.iter_mut().enumerate() {
                            if stream.peek_ordinal()? == Some(ordinal) {
                                let posting = stream.take().expect("peeked lexical posting exists");
                                group.push((index, posting));
                            }
                        }
                    }
                }
                let (document_id, document_len) = documents.get(ordinal)?;
                score_document(
                    document_id,
                    document_len,
                    &group,
                    DocumentScoreContext {
                        stream_idf: &stream_idf,
                        delta,
                        global_statistics,
                        average_document_len,
                        reuse_filter,
                    },
                    &mut allowed,
                    &mut collector,
                )?;
            }
        }
        for stream in &streams {
            postings_visited = postings_visited.saturating_add(stream.postings_visited);
            bytes_read = bytes_read.saturating_add(stream.bytes_read);
            blocks_skipped = blocks_skipped.saturating_add(stream.blocks_skipped);
        }
        if global_statistics.is_none() {
            for (id, document) in &delta.upserts {
                query_context::check(context)?;
                if !query_context::allowed(context, id, &mut allowed)? {
                    continue;
                }
                let mut score = 0.0;
                for term in query_terms.iter().map(query_term) {
                    let Some(frequency) = document.frequencies.get(term) else {
                        continue;
                    };
                    let df = document_frequency.get(term).copied().unwrap_or(0);
                    if df > 0 {
                        score += bm25_term_score(
                            idf(document_count, df),
                            *frequency,
                            document.document_len,
                            average_document_len,
                        );
                    }
                }
                if score > 0.0 {
                    collector.push(id, score)?;
                }
            }
        }
        let matching_document_count = collector.matching_count;
        query_context::check(context)?;
        let (scores, memory) = collector.finish()?;
        query_context::complete(
            context,
            AccountedQueryReport {
                report: LexicalQueryReport {
                    scores,
                    matching_document_count,
                    postings_visited,
                    bytes_read: bytes_read.saturating_add(documents.bytes_read),
                    document_bytes_read: documents.bytes_read,
                    blocks_skipped,
                },
                _memory: memory,
            },
        )
    }

    fn read_block(&self, block: &BlockDescriptor) -> Result<Vec<u8>> {
        self.read_block_with_task(block, None)
    }

    fn read_block_with_task(
        &self,
        block: &BlockDescriptor,
        task: Option<&RuntimeTaskContext>,
    ) -> Result<Vec<u8>> {
        let mut bytes = Vec::new();
        self.read_block_into(block, task, &mut bytes)?;
        Ok(bytes)
    }

    fn read_block_into(
        &self,
        block: &BlockDescriptor,
        task: Option<&RuntimeTaskContext>,
        bytes: &mut Vec<u8>,
    ) -> Result<()> {
        if let Some(task) = task {
            query_context::checkpoint(task)?;
        }
        if block.length > self.config.max_block_bytes.get() {
            return Err(HawDBError::Storage(format!(
                "lexical block {} exceeds the read budget",
                block.block_id
            )));
        }
        let length = usize::try_from(block.length).map_err(|_| {
            HawDBError::Storage(format!(
                "lexical block {} length exceeds the platform address space",
                block.block_id
            ))
        })?;
        bytes.resize(length, 0);
        // File clones can share a cursor. Each read must carry its own offset
        // so concurrent posting streams cannot redirect one another's I/O.
        hawdb_storage::io::read_exact_at(&self.file, bytes, block.offset).map_err(|error| {
            if error.kind() == std::io::ErrorKind::NotFound {
                // A pooled artifact reopened by name after an eviction is gone:
                // the projection is damaged, the canonical store is not.
                HawDBError::SearchProjectionIntegrity {
                    detail: format!("lexical block {} source is missing", block.block_id),
                    artifact: None,
                }
            } else {
                error.into()
            }
        })?;
        if let Some(task) = task {
            query_context::checkpoint(task)?;
        }
        if checksum(bytes) != block.checksum {
            return Err(HawDBError::SearchProjectionIntegrity {
                detail: format!("lexical block {} checksum mismatch", block.block_id),
                artifact: Some(hawdb_core::SearchProjectionArtifact {
                    kind: "lexical_block".into(),
                    path: String::new(),
                }),
            });
        }
        Ok(())
    }
}

fn validate_posting_length(posting: &QueryPosting, document_len: u32) -> Result<()> {
    if posting.tf > document_len {
        return Err(HawDBError::Storage(
            "lexical term frequency exceeds its document length".to_string(),
        ));
    }
    Ok(())
}

#[derive(Default)]
struct PostingReadBuffer {
    block: Option<(u64, u64, u64)>,
    bytes: Vec<u8>,
    dictionary: Option<posting_cache::DictionaryStorage>,
}

/// Own the physical block while exposing only its dictionary to FST. This
/// avoids a self-reference, a dictionary copy, and a second encoded allocation.
struct PostingDictionaryBytes {
    bytes: Vec<u8>,
    dictionary: std::ops::Range<usize>,
    payload_start: usize,
    count: u32,
}

impl AsRef<[u8]> for PostingDictionaryBytes {
    fn as_ref(&self) -> &[u8] {
        &self.bytes[self.dictionary.clone()]
    }
}

impl PostingReadBuffer {
    #[cfg(test)]
    fn read(
        &mut self,
        projection: &LexicalProjectionReader,
        block: &BlockDescriptor,
        task: Option<&RuntimeTaskContext>,
    ) -> Result<(&fst::Map<PostingDictionaryBytes>, u64)> {
        self.read_cached(projection, block, task, None, None)
    }

    fn read_cached(
        &mut self,
        projection: &LexicalProjectionReader,
        block: &BlockDescriptor,
        task: Option<&RuntimeTaskContext>,
        cache: Option<&PostingBlockCache>,
        context: Option<QueryContext<'_>>,
    ) -> Result<(&fst::Map<PostingDictionaryBytes>, u64)> {
        let (dictionary, bytes_read, _) =
            self.read_cached_with_sharing(projection, block, task, cache, context)?;
        Ok((dictionary, bytes_read))
    }

    fn read_cached_with_sharing(
        &mut self,
        projection: &LexicalProjectionReader,
        block: &BlockDescriptor,
        task: Option<&RuntimeTaskContext>,
        cache: Option<&PostingBlockCache>,
        context: Option<QueryContext<'_>>,
    ) -> Result<(&fst::Map<PostingDictionaryBytes>, u64, bool)> {
        if let Some(task) = task {
            query_context::checkpoint(task)?;
        }
        let identity = (block.offset, block.length, block.checksum);
        let mut bytes_read = 0;
        if self.block != Some(identity) {
            // Invalidate before reading or verifying. Recover the allocation
            // only after dropping the dictionary that interpreted its bytes.
            self.block = None;
            if let Some(dictionary) = self.dictionary.take()
                && let Some(bytes) = dictionary.into_bytes()
            {
                self.bytes = bytes;
            }
            if let Some(dictionary) = cache.and_then(|cache| cache.get(projection, block)) {
                self.dictionary = Some(posting_cache::DictionaryStorage::Shared(dictionary));
                self.block = Some(identity);
                return Ok((
                    self.dictionary.as_deref().expect("cached dictionary"),
                    0,
                    true,
                ));
            }
            projection.read_block_into(block, task, &mut self.bytes)?;
            bytes_read = self.bytes.len() as u64;
            let posting_block =
                split_posting_block(&self.bytes, projection.manifest.generation, block)?;
            let payload_start = self.bytes.len() - posting_block.payload.len();
            let dictionary_start = payload_start - posting_block.dictionary.len();
            let count = posting_block.count;
            let bytes = PostingDictionaryBytes {
                bytes: std::mem::take(&mut self.bytes),
                dictionary: dictionary_start..payload_start,
                payload_start,
                count,
            };
            let dictionary = catch_dictionary_panic(|| verified_dictionary(bytes))?;
            self.dictionary = Some(match cache {
                Some(cache) => cache.retain(projection, block, dictionary, context),
                None => posting_cache::DictionaryStorage::Owned(dictionary),
            });
            self.block = Some(identity);
        }
        let storage = self
            .dictionary
            .as_ref()
            .expect("validated block has a dictionary");
        let shared = storage.is_shared();
        Ok((storage, bytes_read, shared))
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct FrameSpan {
    start: usize,
    end: usize,
    bounds: PostingBlockBounds,
}

#[derive(Default)]
enum FrameSpans {
    #[default]
    Empty,
    Single(FrameSpan),
    Multiple(Vec<FrameSpan>),
}

impl FrameSpans {
    fn clear(&mut self) {
        match self {
            Self::Multiple(spans) => spans.clear(),
            _ => *self = Self::Empty,
        }
    }

    fn len(&self) -> usize {
        match self {
            Self::Empty => 0,
            Self::Single(_) => 1,
            Self::Multiple(spans) => spans.len(),
        }
    }

    fn is_empty(&self) -> bool {
        self.len() == 0
    }

    fn get(&self, index: usize) -> Option<FrameSpan> {
        match self {
            Self::Empty => None,
            Self::Single(span) => (index == 0).then_some(*span),
            Self::Multiple(spans) => spans.get(index).copied(),
        }
    }

    fn set_single(&mut self, span: FrameSpan) {
        *self = Self::Single(span);
    }

    fn as_mut_vec(&mut self) -> &mut Vec<FrameSpan> {
        match self {
            Self::Multiple(spans) => {
                spans.clear();
                spans
            }
            _ => {
                *self = Self::Multiple(Vec::new());
                match self {
                    Self::Multiple(spans) => spans,
                    _ => unreachable!(),
                }
            }
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct LazyFrameMeta {
    payload_offset: usize,
    header: posting_codec::FrameHeader,
}

impl LazyFrameMeta {
    #[inline]
    fn bounds(&self) -> PostingBlockBounds {
        PostingBlockBounds {
            last: self.header.last,
            max_tf: self.header.max_tf,
        }
    }
}

fn decode_lazy_meta_into(
    payload: &[u8],
    meta: LazyFrameMeta,
    output: &mut Vec<QueryPosting>,
) -> Result<(usize, usize)> {
    let slice = payload
        .get(meta.payload_offset..)
        .ok_or_else(|| HawDBError::Storage("lexical term offset exceeds payload".to_string()))?;
    let start = output.len();
    #[cfg(test)]
    FRAME_PAYLOAD_DECODES.with(|count| count.set(count.get() + 1));
    let length = posting_codec::decode_with_header_into(slice, meta.header, output)
        .map_err(|error| HawDBError::Storage(format!("invalid lexical posting frame: {error}")))?;
    let end = output.len();
    if length != meta.header.length || end - start != meta.header.count {
        return Err(HawDBError::Storage(
            "invalid lexical posting frame length or count".to_string(),
        ));
    }
    Ok((start, end))
}

struct TermPostingStream<'a> {
    projection: &'a LexicalProjectionReader,
    term: &'a str,
    context: Option<QueryContext<'a>>,
    /// The term's posting blocks, resolved once per query.
    blocks: &'a [BlockDescriptor],
    block_index: usize,
    encoded: &'a RefCell<PostingReadBuffer>,
    current: Vec<QueryPosting>,
    /// Active physical block when decoding one 128-posting `LXP1` frame lazily at a time.
    lazy_block: Option<&'a BlockDescriptor>,
    /// Per-frame byte offsets and parsed 32-byte headers for `lazy_block`.
    lazy_frames: Vec<LazyFrameMeta>,
    /// Eager fallback frame spans used only for single-frame blocks or uncached multi-block multi-stream queries.
    frames: FrameSpans,
    position: usize,
    frame_index: usize,
    current_frame_end: usize,
    block_last: Option<u64>,
    peeked: Option<QueryPosting>,
    /// Frame-header bounds of the active 128-posting `LXP1` frame.
    bounds: Option<PostingBlockBounds>,
    /// Scoring parameters and cached upper bound for the current frame.
    scoring_params: Option<(f64, f64)>,
    cached_upper_bound: f64,
    postings_visited: u64,
    bytes_read: u64,
    blocks_skipped: u64,
    posting_cache: Option<&'a PostingBlockCache>,
    single_stream: bool,
    shares_single_block: bool,
    allow_cached_lazy: bool,
}

impl<'a> TermPostingStream<'a> {
    #[cfg(test)]
    fn new(
        projection: &'a LexicalProjectionReader,
        term: &'a str,
        encoded: &'a RefCell<PostingReadBuffer>,
    ) -> Self {
        let blocks = projection.posting_blocks_in(projection.posting_block_range(term));
        Self::with_context(projection, term, blocks, None, encoded).with_lazy_eligibility(
            true,
            blocks.len() <= 1,
            true,
        )
    }

    fn with_context(
        projection: &'a LexicalProjectionReader,
        term: &'a str,
        blocks: &'a [BlockDescriptor],
        context: Option<QueryContext<'a>>,
        encoded: &'a RefCell<PostingReadBuffer>,
    ) -> Self {
        Self {
            projection,
            term,
            context,
            blocks,
            block_index: 0,
            encoded,
            current: Vec::new(),
            lazy_block: None,
            lazy_frames: Vec::new(),
            frames: FrameSpans::Empty,
            position: 0,
            frame_index: 0,
            current_frame_end: 0,
            block_last: None,
            peeked: None,
            bounds: None,
            scoring_params: None,
            cached_upper_bound: f64::INFINITY,
            postings_visited: 0,
            bytes_read: 0,
            blocks_skipped: 0,
            posting_cache: None,
            single_stream: false,
            shares_single_block: false,
            allow_cached_lazy: false,
        }
    }

    fn with_cache(mut self, cache: Option<&'a PostingBlockCache>) -> Self {
        self.posting_cache = cache;
        self
    }

    fn with_lazy_eligibility(
        mut self,
        single_stream: bool,
        shares_single_block: bool,
        allow_cached_lazy: bool,
    ) -> Self {
        self.single_stream = single_stream;
        self.shares_single_block = shares_single_block;
        self.allow_cached_lazy = allow_cached_lazy;
        self
    }

    fn with_scoring_upper_bound(mut self, idf: f64, average_document_len: f64) -> Self {
        self.scoring_params = Some((idf, average_document_len));
        self.refresh_cached_upper_bound();
        self
    }

    fn set_bounds(&mut self, bounds: Option<PostingBlockBounds>) {
        self.bounds = bounds;
        self.refresh_cached_upper_bound();
    }

    fn refresh_cached_upper_bound(&mut self) {
        self.cached_upper_bound = match (self.bounds, self.scoring_params) {
            (Some(bounds), Some((idf, average_document_len))) => {
                bm25_term_upper_bound(idf, bounds.max_tf, average_document_len)
            }
            _ => f64::INFINITY,
        };
    }

    fn activate_frame(&mut self, index: usize) {
        let span = self.frames.get(index).expect("frame span index in range");
        self.frame_index = index;
        self.current_frame_end = span.end;
        self.postings_visited = self
            .postings_visited
            .saturating_add((span.end - span.start) as u64);
        self.set_bounds(Some(span.bounds));
    }

    fn activate_decoded_lazy_frame(&mut self, index: usize) {
        let meta = self.lazy_frames[index];
        self.frame_index = index;
        self.position = 0;
        self.current_frame_end = self.current.len();
        self.postings_visited = self
            .postings_visited
            .saturating_add(self.current.len() as u64);
        self.set_bounds(Some(meta.bounds()));
    }

    fn decode_lazy_frame_from_payload(&mut self, payload: &[u8], frame_index: usize) -> Result<()> {
        let meta = self.lazy_frames[frame_index];
        self.current.clear();
        self.current.reserve(posting_codec::BLOCK_LEN);
        if let Err(error) = decode_lazy_meta_into(payload, meta, &mut self.current) {
            self.clear_active_block();
            self.set_bounds(None);
            return Err(error);
        }
        self.activate_decoded_lazy_frame(frame_index);
        Ok(())
    }

    fn materialize_remaining_lazy_frames(
        &mut self,
        payload: &[u8],
        start_frame: usize,
    ) -> Result<()> {
        let lazy_frames = std::mem::take(&mut self.lazy_frames);
        self.lazy_block = None;
        self.current.clear();
        let remaining = &lazy_frames[start_frame..];
        let remaining_entries: usize = remaining.iter().map(|meta| meta.header.count).sum();
        self.current.reserve(remaining_entries);
        let decode_result = if remaining.len() == 1 {
            let meta = remaining[0];
            decode_lazy_meta_into(payload, meta, &mut self.current).map(|(start, end)| {
                self.frames.set_single(FrameSpan {
                    start,
                    end,
                    bounds: meta.bounds(),
                });
            })
        } else {
            let spans = self.frames.as_mut_vec();
            spans.reserve(remaining.len());
            remaining.iter().try_for_each(|&meta| {
                let (start, end) = decode_lazy_meta_into(payload, meta, &mut self.current)?;
                spans.push(FrameSpan {
                    start,
                    end,
                    bounds: meta.bounds(),
                });
                Ok(())
            })
        };
        if let Err(error) = decode_result {
            self.clear_active_block();
            self.set_bounds(None);
            return Err(error);
        }
        self.block_last = remaining.last().map(|meta| meta.header.last);
        self.position = 0;
        self.activate_frame(0);
        Ok(())
    }

    fn decode_lazy_frame(&mut self, frame_index: usize) -> Result<()> {
        query_context::check(self.context)?;
        let block = self
            .lazy_block
            .expect("lazy_block must be present when decoding lazy frames");
        let encoded = self.encoded;
        let mut buffer = encoded.borrow_mut();
        let identity = (block.offset, block.length, block.checksum);
        let (dictionary, reloaded) = if buffer.block == Some(identity) {
            (
                buffer
                    .dictionary
                    .as_deref()
                    .expect("validated block has a dictionary"),
                false,
            )
        } else {
            let (dictionary, bytes_read) = buffer.read_cached(
                self.projection,
                block,
                self.context.map(|context| context.task),
                self.posting_cache,
                self.context,
            )?;
            self.bytes_read = self.bytes_read.saturating_add(bytes_read);
            (dictionary, bytes_read > 0)
        };
        let storage = dictionary.as_fst().as_inner();
        let payload = &storage.bytes[storage.payload_start..];
        if reloaded {
            // A cache eviction forced a full physical block re-read and
            // verification. Materialize the remaining frames of this block
            // within the already-admitted workspace so partial cache residency
            // or dynamic reclamation can cause at most one reload per block.
            return self.materialize_remaining_lazy_frames(payload, frame_index);
        }
        self.decode_lazy_frame_from_payload(payload, frame_index)
    }

    fn clear_active_block(&mut self) {
        self.current.clear();
        self.lazy_block = None;
        self.lazy_frames.clear();
        self.frames.clear();
        self.position = 0;
        self.frame_index = 0;
        self.current_frame_end = 0;
        self.block_last = None;
    }

    /// Cooperative cancellation runs where a stream does new work: before
    /// each posting block or lazy frame it reads, skips or decodes. Returning
    /// an already decoded posting needs no checkpoint; the scoring loop still
    /// checks once per document.
    fn peek(&mut self) -> Result<Option<&QueryPosting>> {
        if self.peeked.is_none() {
            self.peeked = self.advance()?;
        }
        Ok(self.peeked.as_ref())
    }

    fn peek_ordinal(&mut self) -> Result<Option<u64>> {
        Ok(self.peek()?.map(|posting| posting.ordinal))
    }

    fn take(&mut self) -> Option<QueryPosting> {
        self.peeked.take()
    }

    #[inline]
    fn next_posting(&mut self) -> Result<Option<QueryPosting>> {
        if self.position < self.current_frame_end {
            let posting = self.current[self.position];
            self.position += 1;
            return Ok(Some(posting));
        }
        self.next_posting_slow()
    }

    #[cold]
    fn next_posting_slow(&mut self) -> Result<Option<QueryPosting>> {
        if self.lazy_block.is_some() {
            let next_frame = self.frame_index.saturating_add(1);
            if next_frame >= self.lazy_frames.len() {
                return Ok(None);
            }
            return self.decode_next_lazy_frame(next_frame);
        }
        if self.position >= self.current.len() {
            return Ok(None);
        }
        self.activate_frame(self.frame_index + 1);
        let posting = self.current[self.position];
        self.position += 1;
        Ok(Some(posting))
    }

    #[cold]
    #[inline(never)]
    fn decode_next_lazy_frame(&mut self, next_frame: usize) -> Result<Option<QueryPosting>> {
        self.decode_lazy_frame(next_frame)?;
        let posting = self.current[self.position];
        self.position += 1;
        Ok(Some(posting))
    }

    /// Drops postings below `target`, skipping 128-posting `LXP1` frames by
    /// header without decoding skipped frame payloads in lazy mode, and
    /// skipping whole subsequent blocks whose header bound cannot reach
    /// `target` without decoding their payloads.
    fn skip_to(&mut self, target: u64) -> Result<()> {
        if self
            .peeked
            .as_ref()
            .is_some_and(|posting| posting.ordinal >= target)
        {
            return Ok(());
        }
        self.peeked = None;
        if self.lazy_block.is_some() {
            if self.block_last.is_some_and(|last| last >= target) {
                if self.position >= self.current_frame_end
                    || self.bounds.is_some_and(|bounds| bounds.last < target)
                {
                    let next_start = self.frame_index.saturating_add(1);
                    if next_start < self.lazy_frames.len() {
                        let skip_offset = self.lazy_frames[next_start..]
                            .partition_point(|meta| meta.header.last < target);
                        self.blocks_skipped = self
                            .blocks_skipped
                            .saturating_add(u64::try_from(skip_offset).unwrap_or(u64::MAX));
                        let target_frame = next_start + skip_offset;
                        if target_frame < self.lazy_frames.len() {
                            self.decode_lazy_frame(target_frame)?;
                        } else {
                            self.position = self.current_frame_end;
                        }
                    } else {
                        self.position = self.current_frame_end;
                    }
                }
                if self.position < self.current_frame_end {
                    let offset = self.current[self.position..self.current_frame_end]
                        .partition_point(|posting| posting.ordinal < target);
                    self.position += offset;
                    if let Some(posting) = self.next_posting()? {
                        self.peeked = Some(posting);
                        return Ok(());
                    }
                }
            }
            let active_len = if self.lazy_block.is_some() {
                self.lazy_frames.len()
            } else {
                self.frames.len()
            };
            let remaining_frames = active_len.saturating_sub(self.frame_index.saturating_add(1));
            self.blocks_skipped = self
                .blocks_skipped
                .saturating_add(u64::try_from(remaining_frames).unwrap_or(u64::MAX));
        } else {
            if self.block_last.is_some_and(|last| last >= target)
                && self.position < self.current.len()
            {
                if self.position >= self.current_frame_end
                    || self.bounds.is_some_and(|bounds| bounds.last < target)
                {
                    self.frame_index += 1;
                    while let Some(span) = self.frames.get(self.frame_index) {
                        if span.bounds.last >= target {
                            break;
                        }
                        self.blocks_skipped = self.blocks_skipped.saturating_add(1);
                        self.frame_index += 1;
                    }
                    if let Some(span) = self.frames.get(self.frame_index) {
                        self.position = span.start;
                        self.activate_frame(self.frame_index);
                    } else {
                        self.position = self.current.len();
                    }
                }
                if self.position < self.current_frame_end {
                    let offset = self.current[self.position..self.current_frame_end]
                        .partition_point(|posting| posting.ordinal < target);
                    self.position += offset;
                    if let Some(posting) = self.next_posting()? {
                        self.peeked = Some(posting);
                        return Ok(());
                    }
                }
            }
            if !self.frames.is_empty() {
                let remaining_frames = self
                    .frames
                    .len()
                    .saturating_sub(self.frame_index.saturating_add(1));
                self.blocks_skipped = self
                    .blocks_skipped
                    .saturating_add(u64::try_from(remaining_frames).unwrap_or(u64::MAX));
            }
        }
        self.clear_active_block();
        loop {
            if !self.load_next_block_above(target)? {
                self.set_bounds(None);
                return Ok(());
            }
            let offset = self.current[self.position..self.current_frame_end]
                .partition_point(|posting| posting.ordinal < target);
            self.position += offset;
            if let Some(posting) = self.next_posting()? {
                self.peeked = Some(posting);
                return Ok(());
            }
        }
    }

    /// Blocks and unvisited frames pruning left unread because the query stopped early.
    fn unread_blocks(&self) -> u64 {
        let unread_whole_blocks = self.blocks.len().saturating_sub(self.block_index);
        let active_frame_count = if self.lazy_block.is_some() {
            self.lazy_frames.len()
        } else {
            self.frames.len()
        };
        let unread_frames = active_frame_count.saturating_sub(self.frame_index.saturating_add(1));
        u64::try_from(unread_whole_blocks.saturating_add(unread_frames)).unwrap_or(u64::MAX)
    }

    fn advance(&mut self) -> Result<Option<QueryPosting>> {
        loop {
            if let Some(posting) = self.next_posting()? {
                return Ok(Some(posting));
            }
            if self.block_index >= self.blocks.len() {
                query_context::check(self.context)?;
                self.set_bounds(None);
                return Ok(None);
            }
            if !self.load_next_block_above(0)? {
                self.set_bounds(None);
                return Ok(None);
            }
        }
    }

    /// Loads the next block that can serve a posting at or above `target`.
    ///
    /// For multi-frame `LXP1` runs eligible for lazy decoding (single stream,
    /// single shared block, or retained in `PostingBlockCache`), this keeps
    /// only the active 128-posting frame decoded in `self.current` (`<= 2 KiB`)
    /// and indexes frame headers in `self.lazy_frames`. On the first load of a
    /// `(block_offset, block_length, block_checksum, term_offset, df)` tuple
    /// under this reader, every frame payload is structurally validated on the
    /// stack (zero `Vec<QueryPosting>` allocation, failing closed on any
    /// corrupt frame) and recorded in `self.projection.verified_term_runs`;
    /// subsequent loads of the exact same verified checksum skip payload
    /// decoding for all pruned or skipped frames.
    fn load_next_block_above(&mut self, target: u64) -> Result<bool> {
        let encoded = self.encoded;
        loop {
            query_context::check(self.context)?;
            let Some(block) = self.blocks.get(self.block_index) else {
                return Ok(false);
            };
            self.block_index = self.block_index.saturating_add(1);
            let mut buffer = encoded.borrow_mut();
            let (dictionary, bytes_read, is_shared_cached) = buffer.read_cached_with_sharing(
                self.projection,
                block,
                self.context.map(|context| context.task),
                self.posting_cache,
                self.context,
            )?;
            self.bytes_read = self.bytes_read.saturating_add(bytes_read);
            let storage = dictionary.as_fst().as_inner();
            let Some(frames) = catch_dictionary_panic(|| {
                term_frames_from_value(
                    &storage.bytes[storage.payload_start..],
                    storage.count,
                    dictionary.get(self.term),
                )
            })?
            else {
                continue;
            };
            let first_slice = frames.payload.get(frames.offset..).ok_or_else(|| {
                HawDBError::Storage("lexical term offset exceeds payload".to_string())
            })?;
            let first_header = posting_codec::parse_header(first_slice).map_err(|error| {
                HawDBError::Storage(format!("invalid lexical posting frame: {error}"))
            })?;
            let first_count = u32::try_from(first_header.count).map_err(|_| {
                HawDBError::Storage("lexical posting frame count exceeds u32".to_string())
            })?;
            if first_count > frames.document_frequency {
                return Err(HawDBError::Storage(
                    "lexical posting frames exceed the term document frequency".to_string(),
                ));
            }
            if first_count == frames.document_frequency {
                // Single-frame fast path: header is parsed once and span
                // storage needs zero heap allocation.
                if first_header.last < target {
                    self.blocks_skipped = self.blocks_skipped.saturating_add(1);
                    continue;
                }
                self.lazy_block = None;
                self.lazy_frames.clear();
                self.current.clear();
                #[cfg(test)]
                FRAME_PAYLOAD_DECODES.with(|count| count.set(count.get() + 1));
                let length = posting_codec::decode_with_header_into(
                    first_slice,
                    first_header,
                    &mut self.current,
                )
                .map_err(|error| {
                    self.clear_active_block();
                    self.set_bounds(None);
                    HawDBError::Storage(format!("invalid lexical posting frame: {error}"))
                })?;
                if length != first_header.length || self.current.len() != first_header.count {
                    self.clear_active_block();
                    self.set_bounds(None);
                    return Err(HawDBError::Storage(
                        "invalid lexical posting frame length or count".to_string(),
                    ));
                }
                if first_header.last >= self.projection.manifest.document_count {
                    self.clear_active_block();
                    self.set_bounds(None);
                    return Err(HawDBError::Storage(
                        "lexical posting ordinal exceeds its generation".to_string(),
                    ));
                }
                let span = FrameSpan {
                    start: 0,
                    end: self.current.len(),
                    bounds: PostingBlockBounds {
                        last: first_header.last,
                        max_tf: first_header.max_tf,
                    },
                };
                self.frames.set_single(span);
                self.block_last = Some(first_header.last);
                self.position = 0;
                self.activate_frame(0);
                return Ok(true);
            }
            if target > 0 && first_header.last < target {
                let block_bounds = frames.bounds()?;
                if block_bounds.last < target {
                    self.blocks_skipped = self.blocks_skipped.saturating_add(1);
                    continue;
                }
            }
            let can_lazy = self.single_stream
                || self.shares_single_block
                || (self.allow_cached_lazy && is_shared_cached);
            if can_lazy {
                self.frames.clear();
                let run_key =
                    VerifiedTermRunKey::new(block, frames.offset, frames.document_frequency);
                let already_verified =
                    run_key.is_some_and(|key| self.projection.verified_term_runs.contains(key));
                if already_verified {
                    if let Err(error) = collect_verified_term_frame_headers(
                        frames.payload,
                        frames.offset,
                        frames.document_frequency,
                        self.projection.manifest.document_count,
                        &mut self.lazy_frames,
                    ) {
                        self.clear_active_block();
                        self.set_bounds(None);
                        return Err(error);
                    }
                    let frame_index = self
                        .lazy_frames
                        .partition_point(|meta| meta.header.last < target);
                    self.blocks_skipped = self
                        .blocks_skipped
                        .saturating_add(u64::try_from(frame_index).unwrap_or(u64::MAX));
                    if frame_index >= self.lazy_frames.len() {
                        self.clear_active_block();
                        continue;
                    }
                    self.lazy_block = Some(block);
                    self.block_last = self.lazy_frames.last().map(|meta| meta.header.last);
                    self.decode_lazy_frame_from_payload(frames.payload, frame_index)?;
                    return Ok(true);
                }
                let selected = match collect_and_validate_term_frames(
                    frames.payload,
                    frames.offset,
                    frames.document_frequency,
                    self.projection.manifest.document_count,
                    target,
                    &mut self.current,
                    &mut self.lazy_frames,
                ) {
                    Ok(selected) => selected,
                    Err(error) => {
                        self.clear_active_block();
                        self.set_bounds(None);
                        return Err(error);
                    }
                };
                if let Some(key) = run_key {
                    self.projection.verified_term_runs.insert(key);
                }
                let Some(frame_index) = selected else {
                    self.blocks_skipped = self
                        .blocks_skipped
                        .saturating_add(u64::try_from(self.lazy_frames.len()).unwrap_or(u64::MAX));
                    self.clear_active_block();
                    continue;
                };
                self.blocks_skipped = self
                    .blocks_skipped
                    .saturating_add(u64::try_from(frame_index).unwrap_or(u64::MAX));
                self.lazy_block = Some(block);
                self.block_last = self.lazy_frames.last().map(|meta| meta.header.last);
                self.activate_decoded_lazy_frame(frame_index);
                return Ok(true);
            }
            self.lazy_block = None;
            self.lazy_frames.clear();
            let spans = self.frames.as_mut_vec();
            if let Err(error) = decode_term_frames_with_spans(
                frames.payload,
                frames.offset,
                frames.document_frequency,
                self.projection.manifest.document_count,
                &mut self.current,
                spans,
            ) {
                self.clear_active_block();
                self.set_bounds(None);
                return Err(error);
            }
            self.block_last = self
                .frames
                .get(self.frames.len().saturating_sub(1))
                .map(|span| span.bounds.last);
            let mut frame_index = 0usize;
            while let Some(span) = self.frames.get(frame_index) {
                if span.bounds.last >= target {
                    break;
                }
                self.blocks_skipped = self.blocks_skipped.saturating_add(1);
                frame_index += 1;
            }
            let Some(span) = self.frames.get(frame_index) else {
                self.clear_active_block();
                continue;
            };
            self.position = span.start;
            self.activate_frame(frame_index);
            return Ok(true);
        }
    }
}

#[derive(Debug, Clone)]
struct ScoredDocument {
    id: String,
    score: f64,
}

impl PartialEq for ScoredDocument {
    fn eq(&self, other: &Self) -> bool {
        self.id == other.id && self.score.to_bits() == other.score.to_bits()
    }
}

impl Eq for ScoredDocument {}

impl PartialOrd for ScoredDocument {
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for ScoredDocument {
    fn cmp(&self, other: &Self) -> std::cmp::Ordering {
        self.score
            .total_cmp(&other.score)
            .then_with(|| other.id.cmp(&self.id))
    }
}

enum ScoreStorage {
    Full(BTreeMap<String, f64>),
    TopK {
        limit: usize,
        heap: BinaryHeap<Reverse<ScoredDocument>>,
    },
}

pub(super) struct ScoreCollector<'a> {
    storage: ScoreStorage,
    matching_count: usize,
    max_entries: usize,
    complete_candidate_limit: Option<usize>,
    context: Option<QueryContext<'a>>,
    memory: Option<QueryMemoryLease>,
    posting_cache: Option<&'a PostingBlockCache>,
}

impl<'a> ScoreCollector<'a> {
    pub(super) fn new(
        retained_limit: Option<usize>,
        max_entries: usize,
        context: Option<QueryContext<'a>>,
    ) -> Result<Self> {
        if retained_limit.is_some_and(|limit| limit > max_entries) {
            return Err(HawDBError::Storage(format!(
                "lexical rank window exceeds the admitted {max_entries} score entries"
            )));
        }
        let heap_capacity = retained_limit
            .map(|limit| {
                limit.checked_add(1).ok_or_else(|| {
                    HawDBError::Execution("lexical score heap capacity overflow".into())
                })
            })
            .transpose()?;
        let memory = context
            .map(|context| {
                context.checkpoint()?;
                let bytes = heap_capacity
                    .unwrap_or_default()
                    .checked_mul(std::mem::size_of::<ScoredDocument>())
                    .and_then(|bytes| bytes.checked_add(SCORE_MAP_ROOT_BYTES))
                    .ok_or_else(|| {
                        HawDBError::Execution("lexical score heap capacity overflow".into())
                    })?;
                context.memory.reserve(bytes)
            })
            .transpose()?;
        Ok(Self {
            storage: match retained_limit {
                Some(limit) => ScoreStorage::TopK {
                    limit,
                    heap: BinaryHeap::with_capacity(heap_capacity.expect("heap limit is present")),
                },
                None => ScoreStorage::Full(BTreeMap::new()),
            },
            matching_count: 0,
            max_entries,
            complete_candidate_limit: None,
            context,
            memory,
            posting_cache: None,
        })
    }

    fn with_posting_cache(mut self, cache: Option<&'a PostingBlockCache>) -> Self {
        self.posting_cache = cache;
        self
    }

    fn with_complete_candidate_limit(mut self, limit: Option<usize>) -> Self {
        self.complete_candidate_limit = limit;
        self
    }

    pub(super) fn push(&mut self, id: &str, score: f64) -> Result<()> {
        query_context::check(self.context)?;
        self.matching_count = self.matching_count.saturating_add(1);
        let memory = &mut self.memory;
        match &mut self.storage {
            ScoreStorage::Full(scores) => {
                if let Some(value) = scores.get_mut(id) {
                    *value = score;
                    return Ok(());
                }
                if self
                    .complete_candidate_limit
                    .is_some_and(|limit| scores.len() >= limit)
                {
                    return Err(crate::resident_text_seed::complete_candidate_budget_error(
                        self.complete_candidate_limit
                            .expect("complete ceiling was checked"),
                        scores.len().saturating_add(1),
                    ));
                }
                if scores.len() >= self.max_entries {
                    return Err(hawdb_core::ResourceBudgetError {
                        resource: hawdb_core::ResourceBudgetKind::MetadataEntries,
                        scope: hawdb_core::ResourceBudgetScope::Operator,
                        owner: "lexical score entries".into(),
                        memory_class: None,
                        requested: 1,
                        used: scores.len() as u64,
                        budget: self.max_entries as u64,
                        budget_option: hawdb_core::ResourceBudgetOption::LexicalProjectionConfigMaxQueryScoreEntries,
                        message: "exhaustive lexical scores exceed their entry budget".into(),
                        retryable: false,
                    }
                    .into());
                }
                if let Some(memory) = memory {
                    PostingBlockCache::reclaim_on_refusal(self.posting_cache, || {
                        memory.grow(checked_add(id.len(), SCORE_MAP_ENTRY_BYTES)?)
                    })?;
                }
                scores.insert(id.to_owned(), score);
            }
            ScoreStorage::TopK { limit, heap } => {
                if *limit == 0 {
                    return Ok(());
                }
                let full = heap.len() == *limit;
                if full
                    && heap.peek().is_some_and(|Reverse(worst)| {
                        !score
                            .total_cmp(&worst.score)
                            .then_with(|| worst.id.as_str().cmp(id))
                            .is_gt()
                    })
                {
                    return Ok(());
                }
                if let Some(memory) = memory {
                    PostingBlockCache::reclaim_on_refusal(self.posting_cache, || {
                        memory.grow(checked_add(id.len(), SCORE_MAP_ENTRY_BYTES)?)
                    })?;
                }
                // Admission covers both IDs until the evicted owner drops.
                let candidate = ScoredDocument {
                    id: id.to_owned(),
                    score,
                };
                if full {
                    let Reverse(evicted) = heap.pop().expect("retained heap is full");
                    let released = checked_add(evicted.id.capacity(), SCORE_MAP_ENTRY_BYTES)?;
                    drop(evicted);
                    if let Some(memory) = memory {
                        memory.shrink(released);
                    }
                }
                heap.push(Reverse(candidate));
            }
        }
        Ok(())
    }

    pub(super) fn finish(self) -> Result<(BTreeMap<String, f64>, Option<QueryMemoryLease>)> {
        query_context::check(self.context)?;
        let scores = match self.storage {
            ScoreStorage::Full(scores) => scores,
            ScoreStorage::TopK { heap, .. } => {
                let mut scores = BTreeMap::new();
                for Reverse(candidate) in heap {
                    query_context::check(self.context)?;
                    scores.insert(candidate.id, candidate.score);
                }
                scores
            }
        };
        Ok((scores, self.memory))
    }

    /// Whether the retained set can bound a query at all.
    fn has_floor(&self) -> bool {
        matches!(&self.storage, ScoreStorage::TopK { limit, .. } if *limit > 0)
    }

    /// Lowest retained score once the rank window is full. Scores strictly below
    /// it cannot enter the set; equal scores remain eligible for ID tie-breaking.
    fn floor(&self) -> Option<f64> {
        let ScoreStorage::TopK { limit, heap } = &self.storage else {
            return None;
        };
        if *limit == 0 || heap.len() < *limit {
            return None;
        }
        heap.peek().map(|Reverse(worst)| worst.score)
    }
}

fn query_term<T: Borrow<str>>(term: &T) -> &str {
    term.borrow()
}

/// The scorer shared with the SQL search index access path
/// (`hawdb_executor::bm25`): the same operations in the same order.
pub(crate) fn idf(document_count: usize, document_frequency: usize) -> f64 {
    hawdb_executor::bm25::idf(document_count as u64, document_frequency as u64)
}

pub(crate) fn bm25_term_score(
    idf: f64,
    frequency: u32,
    document_len: u32,
    average_len: f64,
) -> f64 {
    hawdb_executor::bm25::term_score(
        idf,
        f64::from(frequency),
        f64::from(document_len),
        average_len,
    )
}

/// Candidate postings below this bound fall back to exhaustive scoring: block
/// bounds cost more than the blocks they can skip on short doclists.
const BLOCK_MAX_PRUNING_MIN_POSTINGS: u64 = 4_096;

/// Largest contribution one posting block can add to a document. BM25 falls with
/// document length, so the shortest possible document bounds the block's maximum
/// term frequency from above. The shared bound carries a rounding margin.
fn bm25_term_upper_bound(idf: f64, max_frequency: u32, average_len: f64) -> f64 {
    hawdb_executor::bm25::term_upper_bound(idf, u64::from(max_frequency), 0, average_len)
}

/// Scores one document from the postings every stream holds for it.
#[inline]
fn score_document(
    document_id: &str,
    document_len: u32,
    postings: &[(usize, QueryPosting)],
    context: DocumentScoreContext<'_>,
    allowed: &mut impl FnMut(&str) -> Result<bool>,
    collector: &mut ScoreCollector<'_>,
) -> Result<()> {
    let mut score = 0.0;
    let overridden = context.global_statistics.is_none() && context.delta.overrides(document_id);
    let mut eligibility = None;
    for (index, posting) in postings {
        validate_posting_length(posting, document_len)?;
        if overridden {
            continue;
        }
        let allowed = match eligibility {
            Some(value) => {
                query_context::check(collector.context)?;
                value
            }
            None => {
                let value = query_context::allowed(collector.context, document_id, allowed)?;
                if context.reuse_filter {
                    eligibility = Some(value);
                }
                value
            }
        };
        if allowed {
            score += bm25_term_score(
                context.stream_idf[*index],
                posting.tf,
                document_len,
                context.average_document_len,
            );
        }
    }
    if score > 0.0 {
        collector.push(document_id, score)?;
    }
    Ok(())
}

/// Frame-header bounds of one term inside one posting block.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct PostingBlockBounds {
    last: u64,
    max_tf: u32,
}

/// Reads the term's frame headers inside one posting block without decoding any
/// posting payload. Returns `None` when the block does not cover the term.
#[cfg(test)]
fn term_block_bounds(
    bytes: &[u8],
    generation: u64,
    descriptor: &BlockDescriptor,
    term: &str,
) -> Result<Option<PostingBlockBounds>> {
    term_frames(bytes, generation, descriptor, term)?
        .map(|frames| frames.bounds())
        .transpose()
}

struct TermFrames<'a> {
    payload: &'a [u8],
    offset: usize,
    document_frequency: u32,
}

#[cfg(test)]
fn term_frames<'a>(
    bytes: &'a [u8],
    generation: u64,
    descriptor: &BlockDescriptor,
    term: &str,
) -> Result<Option<TermFrames<'a>>> {
    let block = split_posting_block(bytes, generation, descriptor)?;
    if term < descriptor.min_key.as_str() || term > descriptor.max_key.as_str() {
        return Err(HawDBError::Storage(
            "lexical posting block does not cover the requested term".to_string(),
        ));
    }
    dictionary_map(block.dictionary, |dictionary| {
        term_frames_from_value(block.payload, block.count, dictionary.get(term))
    })
}

fn term_frames_from_value(
    payload: &[u8],
    count: u32,
    value: Option<u64>,
) -> Result<Option<TermFrames<'_>>> {
    let Some(value) = value else {
        return Ok(None);
    };
    let (offset, document_frequency) = unpack_dictionary_value(value)?;
    if document_frequency > count {
        return Err(HawDBError::Storage(
            "lexical term dictionary count exceeds its block".to_string(),
        ));
    }
    Ok(Some(TermFrames {
        payload,
        offset,
        document_frequency,
    }))
}

impl TermFrames<'_> {
    fn bounds(&self) -> Result<PostingBlockBounds> {
        let mut position = self.offset;
        let mut decoded = 0u32;
        let mut bounds: Option<PostingBlockBounds> = None;
        while decoded < self.document_frequency {
            let frame =
                posting_codec::parse_header(self.payload.get(position..).ok_or_else(|| {
                    HawDBError::Storage("lexical term offset exceeds payload".to_string())
                })?)
                .map_err(|error| {
                    HawDBError::Storage(format!("invalid lexical posting frame: {error}"))
                })?;
            let frame_count = u32::try_from(frame.count).map_err(|_| {
                HawDBError::Storage("lexical posting frame count exceeds u32".to_string())
            })?;
            if frame_count > self.document_frequency - decoded {
                return Err(HawDBError::Storage(
                    "lexical posting frames exceed the term document frequency".to_string(),
                ));
            }
            bounds = Some(match bounds {
                None => PostingBlockBounds {
                    last: frame.last,
                    max_tf: frame.max_tf,
                },
                Some(current) => PostingBlockBounds {
                    last: current.last.max(frame.last),
                    max_tf: current.max_tf.max(frame.max_tf),
                },
            });
            position = position.checked_add(frame.length).ok_or_else(|| {
                HawDBError::Storage("lexical posting frame offset overflows".to_string())
            })?;
            decoded = decoded.saturating_add(frame_count);
        }
        Ok(bounds.expect("term dictionary frequencies are nonzero"))
    }
}

pub(super) struct LexicalProjectionWriter<'workspace> {
    config: LexicalProjectionConfig,
    build_context: Option<(BuildMemory, RuntimeTaskContext)>,
    analyzer_workspace: Option<&'workspace crate::analyzer_workspace::Workspace>,
    generation_manifest: bool,
    sync_parent_dir: bool,
}

impl<'workspace> LexicalProjectionWriter<'workspace> {
    pub(super) const fn new(config: LexicalProjectionConfig) -> Self {
        Self {
            config,
            build_context: None,
            analyzer_workspace: None,
            generation_manifest: false,
            sync_parent_dir: true,
        }
    }

    /// Omit the per-file parent directory fsync when writing into a private
    /// staging directory whose files will later be installed into the live root
    /// before a batched directory sync and atomic selector commit.
    pub(super) const fn without_parent_dir_sync(mut self) -> Self {
        self.sync_parent_dir = false;
        self
    }

    /// Write only the generation-named manifest. The unsuffixed current
    /// manifest is then an alias its publisher installs after the selector.
    pub(super) const fn with_generation_manifest(mut self) -> Self {
        self.generation_manifest = true;
        self
    }

    pub(super) fn with_context(mut self, memory: BuildMemory, task: RuntimeTaskContext) -> Self {
        self.build_context = Some((memory, task));
        self
    }

    pub(super) fn with_analyzer_workspace(
        mut self,
        workspace: Option<&'workspace crate::analyzer_workspace::Workspace>,
    ) -> Self {
        self.analyzer_workspace = workspace;
        self
    }

    fn context(&self) -> Result<(BuildMemory, RuntimeTaskContext)> {
        match &self.build_context {
            Some((memory, task)) => Ok((memory.clone(), task.clone())),
            None => {
                let task = RuntimeTaskContext::default();
                Ok((BuildMemory::new(&task)?, task))
            }
        }
    }

    fn needs_analyzer_workspace<'a>(
        &self,
        documents: impl Iterator<Item = &'a SearchDocument>,
    ) -> Result<bool> {
        for document in documents {
            if let Some((_, task)) = &self.build_context {
                checkpoint(task)?;
            }
            admit_document_source(document, self.config)?;
            if crate::analyzer_workspace::document_needs_workspace(document) {
                return Ok(true);
            }
        }
        Ok(false)
    }

    #[allow(clippy::too_many_arguments)]
    pub(super) fn write<'a>(
        &self,
        root: &Path,
        generation: u64,
        source_graph_commit_epoch: Option<u64>,
        analyzer_digest: u64,
        documents_digest: u64,
        documents: impl Iterator<Item = &'a SearchDocument> + Clone + Send,
        analyzer: &SearchAnalyzerLexicon,
    ) -> Result<Arc<LexicalProjectionReader>> {
        if let Some((_, task)) = &self.build_context {
            checkpoint(task)?;
        }
        if self.analyzer_workspace.is_none() && self.needs_analyzer_workspace(documents.clone())? {
            let (memory, task) = self.context()?;
            let config = self.config;
            let generation_manifest = self.generation_manifest;
            let sync_parent_dir = self.sync_parent_dir;
            return crate::analyzer_workspace::run(&memory, &task, |workspace| {
                LexicalProjectionWriter {
                    generation_manifest,
                    sync_parent_dir,
                    ..LexicalProjectionWriter::new(config)
                }
                .with_context(memory.clone(), task.clone())
                .with_analyzer_workspace(Some(workspace))
                .write(
                    root,
                    generation,
                    source_graph_commit_epoch,
                    analyzer_digest,
                    documents_digest,
                    documents,
                    analyzer,
                )
            });
        }
        self.write_scanned(
            root,
            LexicalProjectionIdentity {
                generation,
                source_graph_commit_epoch,
                analyzer_digest,
                documents_digest,
            },
            |consumer| {
                for (ordinal, document) in documents.enumerate() {
                    let ordinal = u64::try_from(ordinal).map_err(|_| {
                        HawDBError::Storage("lexical document ordinal exceeds u64".to_string())
                    })?;
                    consumer(ordinal, document)?;
                }
                Ok(())
            },
            analyzer,
        )
    }

    pub(super) fn write_scanned<D: DocumentSource>(
        &self,
        root: &Path,
        identity: LexicalProjectionIdentity,
        scan: impl FnOnce(&mut dyn FnMut(u64, &D) -> Result<()>) -> Result<()>,
        analyzer: &SearchAnalyzerLexicon,
    ) -> Result<Arc<LexicalProjectionReader>> {
        let generation = identity.generation;
        let (memory, task) = self.context()?;
        checkpoint(&task)?;
        let manifest_name = if self.generation_manifest {
            generation_manifest_file(generation)
        } else {
            MANIFEST_FILE.to_owned()
        };
        let mut paths =
            build_manifest::Paths::new(root, generation, &manifest_name, &memory, &task)?;
        let mut artifact_guard =
            crate::build_control::temporary::RemoveOnDrop::new(&paths.artifact_tmp);
        let mut artifact = ArtifactBuilder::new_with_context(
            &paths.artifact_tmp,
            generation,
            self.config,
            memory.clone(),
            task.clone(),
        )?;
        let mut runs =
            SpillRuns::with_context(root, generation, self.config, memory.clone(), task.clone())?;
        let mut chunk = PendingPostings::new(Some(&memory))?;
        let mut document_count = 0u64;
        let mut total_document_len = 0u64;
        let mut previous_document_id = None::<String>;
        let mut consume = |ordinal: u64, document: &D| -> Result<()> {
            crate::build_control::yield_checkpoint(&task)?;
            let document_id = document.id();
            if ordinal != document_count {
                return Err(HawDBError::Storage(format!(
                    "lexical document ordinal {ordinal} does not follow {document_count}"
                )));
            }
            let next_document_count = document_count.checked_add(1).ok_or_else(|| {
                HawDBError::Storage("lexical document ordinal overflow".to_string())
            })?;
            if previous_document_id
                .as_ref()
                .is_some_and(|previous| previous.as_str() >= document_id)
            {
                return Err(HawDBError::Storage(
                    "lexical documents must have strictly increasing IDs".to_string(),
                ));
            }
            let analyzed = document_frequency::analyze_with_control(
                document,
                analyzer,
                &mut runs,
                &mut chunk,
                crate::analyzer_stream::Control {
                    memory: Some(crate::analyzer_memory::Memory::Build(&memory)),
                    task: Some(&task),
                    workspace: self.analyzer_workspace,
                    query: false,
                    checkpoint_throttle: None,
                    skip_term_bytes_above: self.config.skip_term_bytes_above(),
                },
            )?;
            let document_len = analyzed.document_len();
            document_count = next_document_count;
            previous_document_id = Some(document_id.to_string());
            total_document_len = total_document_len
                .checked_add(u64::from(document_len))
                .ok_or_else(|| HawDBError::Storage("lexical corpus length overflow".into()))?;
            artifact.push_document(ordinal, document_id, document_len)?;
            if let document_frequency::AnalyzedDocument::Spilled { run, .. } = analyzed {
                chunk.flush(&mut runs)?;
                document_frequency::spill_postings(*run, ordinal, &mut runs)?;
            } else {
                analyzed.visit(self.config, |term, term_frequency, retained| {
                    runs.prepare(term.len(), document_id.len())?;
                    let bytes = Posting::resident_bytes(&term);
                    let posting_limit = self
                        .config
                        .build_memory_bytes
                        .get()
                        .saturating_sub(retained);
                    if bytes > posting_limit {
                        return Err(HawDBError::Storage(
                            "one lexical posting exceeds the build memory budget".into(),
                        ));
                    }
                    if !chunk.values.is_empty() && chunk.bytes.saturating_add(bytes) > posting_limit
                    {
                        chunk.flush(&mut runs)?;
                    }
                    chunk.push(term, ordinal, term_frequency)
                })?;
            }
            Ok(())
        };
        scan(&mut consume)?;
        artifact.finish_documents()?;
        chunk.flush(&mut runs)?;
        runs.compact()?;
        artifact.merge_postings_with_control(&runs.paths, self.config, &runs.control)?;
        let artifact = artifact.finish()?;
        let _format_memory = memory
            .retained
            .reserve("HAWDB_LEXICAL_MANIFEST_V2HAWDB_LEXICAL_ORDINAL_FST_V1".len())?;
        let manifest = ManifestBody {
            format: "HAWDB_LEXICAL_MANIFEST_V2".to_string(),
            layout: "HAWDB_LEXICAL_ORDINAL_FST_V1".to_string(),
            generation: identity.generation,
            source_graph_commit_epoch: identity.source_graph_commit_epoch,
            analyzer_digest: identity.analyzer_digest,
            documents_digest: identity.documents_digest,
            artifact_file: std::mem::take(&mut paths.artifact_name),
            artifact_len: artifact.len,
            artifact_checksum: artifact.checksum,
            document_count,
            total_document_len,
            posting_count: artifact.posting_count,
            legacy_posting_bytes: artifact.legacy_posting_bytes,
            posting_bytes: artifact.posting_bytes,
            max_term_bytes: artifact.max_term_bytes,
            blocks: artifact.blocks,
        };
        let reader = build_manifest::finish(
            manifest,
            artifact.memory,
            build_manifest::FinishContext {
                paths: &paths,
                artifact_reference: artifact.object,
                config: self.config,
                sync_parent_dir: self.sync_parent_dir,
                memory: &memory,
                task: &task,
            },
        )?;
        artifact_guard.disarm();
        Ok(reader)
    }
}

struct RemoveOnDrop {
    path: PathBuf,
    armed: bool,
    control: Option<SpillControl>,
    _memory: Option<crate::build_memory::reserved::Grant>,
}

impl RemoveOnDrop {
    fn disarm(&mut self) {
        self.armed = false;
    }

    fn remove(&mut self) -> Result<()> {
        if let Some(control) = &self.control {
            control.with_path(&self.path, || control.remove(&self.path))?;
            self.disarm();
            return Ok(());
        }
        native_path::with_scratch(
            self._memory.as_ref().map(Grant::reservation),
            &self.path,
            || Ok(fs::remove_file(&self.path)?),
        )?;
        self.disarm();
        Ok(())
    }
}

impl Drop for RemoveOnDrop {
    fn drop(&mut self) {
        if self.armed {
            let _ = self.remove();
        }
    }
}

struct SpillRuns {
    root: PathBuf,
    generation: u64,
    config: LexicalProjectionConfig,
    paths: Vec<RemoveOnDrop>,
    bytes: u64,
    sequence: usize,
    max_posting_bytes: u64,
    control: SpillControl,
    max_term_bytes: usize,
    max_id_bytes: usize,
    prepared_paths: Option<usize>,
    path_slots: Option<crate::build_memory::reserved::Grant>,
    _root_memory: Option<QueryMemoryLease>,
}

trait SpillIo {
    type Writer: Write;

    fn create(&mut self, path: &Path) -> Result<Self::Writer>;
    fn remove(&mut self, path: &Path) -> Result<()>;
    fn create_in(&mut self, path: &Path, control: &SpillControl) -> Result<Self::Writer> {
        if control.captured() {
            return Err(HawDBError::Execution(
                "spill I/O backend does not support captured creation".into(),
            ));
        }
        self.create(path)
    }
    fn remove_in(&mut self, path: &Path, control: &SpillControl) -> Result<()> {
        if control.captured() {
            return Err(HawDBError::Execution(
                "spill I/O backend does not support captured removal".into(),
            ));
        }
        self.remove(path)
    }
}

struct FileSpillIo;

impl SpillIo for FileSpillIo {
    type Writer = BufWriter<crate::out_of_core::SpillFile>;

    fn create(&mut self, path: &Path) -> Result<Self::Writer> {
        Ok(BufWriter::with_capacity(
            SPILL_IO_BUFFER_BYTES,
            crate::out_of_core::SpillFile::Legacy(File::create(path)?),
        ))
    }

    fn remove(&mut self, path: &Path) -> Result<()> {
        Ok(fs::remove_file(path)?)
    }
    fn create_in(&mut self, path: &Path, control: &SpillControl) -> Result<Self::Writer> {
        Ok(BufWriter::with_capacity(
            SPILL_IO_BUFFER_BYTES,
            control.create(path)?,
        ))
    }
    fn remove_in(&mut self, path: &Path, control: &SpillControl) -> Result<()> {
        control.remove(path)
    }
}

fn checked_spill_bytes(current: u64, additional: u64, limit: NonZeroU64) -> Result<u64> {
    let required = current
        .checked_add(additional)
        .ok_or_else(|| HawDBError::Storage("lexical spill bytes overflow".to_string()))?;
    if required > limit.get() {
        return Err(crate::build_control::ConfiguredBudgetRefusal {
            resource: hawdb_core::ResourceBudgetKind::SpillBytes,
            scope: hawdb_core::ResourceBudgetScope::Operator,
            owner: "lexical build spill",
            requested: additional,
            used: current,
            budget: limit.get(),
            budget_option: hawdb_core::ResourceBudgetOption::LexicalProjectionConfigMaxSpillBytes,
            message: format!("lexical build requires {required} spill bytes, exceeding {limit}"),
        }
        .into_error());
    }
    Ok(required)
}

struct SpillRunWriter<W> {
    writer: W,
    total_bytes: u64,
    limit: NonZeroU64,
    _buffer_memory: Option<crate::build_memory::reserved::Grant>,
    control: SpillControl,
}

impl<W: Write> SpillRunWriter<W> {
    fn create(
        path: &Path,
        previous_bytes: u64,
        limit: NonZeroU64,
        io: &mut impl SpillIo<Writer = W>,
        control: &SpillControl,
    ) -> Result<Self> {
        control.check()?;
        let total_bytes = checked_spill_bytes(previous_bytes, RUN_HEADER.len() as u64, limit)?;
        let buffer_memory = control.reserve(SPILL_IO_BUFFER_BYTES)?;
        let mut writer = control.with_path(path, || io.create_in(path, control))?;
        writer.write_all(RUN_HEADER)?;
        Ok(Self {
            writer,
            total_bytes,
            limit,
            _buffer_memory: buffer_memory,
            control: control.clone(),
        })
    }

    fn push(&mut self, posting: &Posting) -> Result<()> {
        self.push_parts(&posting.term, posting.ordinal, posting.term_frequency)
    }

    fn push_parts(&mut self, term: &str, ordinal: u64, frequency: u32) -> Result<()> {
        let bytes = Posting::encoded_parts_len(term.len());
        let total_bytes = checked_spill_bytes(self.total_bytes, bytes, self.limit)?;
        let mut writer = spill_control::RecordWriter::new(&mut self.writer, &self.control)?;
        write_string(&mut writer, term)?;
        writer.write_all(&ordinal.to_le_bytes())?;
        writer.write_all(&frequency.to_le_bytes())?;
        self.total_bytes = total_bytes;
        Ok(())
    }

    fn finish(mut self) -> Result<u64> {
        crate::build_control::CheckedWriter::new(&mut self.writer, self.control.task()).flush()?;
        Ok(self.total_bytes)
    }
}

impl SpillRuns {
    #[cfg(test)]
    fn new(root: &Path, generation: u64, config: LexicalProjectionConfig) -> Self {
        Self::new_with_control(root, generation, config, SpillControl::fixture(None, None))
    }

    fn new_with_control(
        root: &Path,
        generation: u64,
        config: LexicalProjectionConfig,
        control: SpillControl,
    ) -> Self {
        Self {
            root: root.to_path_buf(),
            generation,
            config,
            paths: Vec::new(),
            bytes: 0,
            sequence: 0,
            max_posting_bytes: 0,
            control,
            max_term_bytes: 0,
            max_id_bytes: 0,
            prepared_paths: None,
            path_slots: None,
            _root_memory: None,
        }
    }

    fn spill(&mut self, postings: &mut Vec<Posting>) -> Result<()> {
        self.spill_with_io(postings, &mut FileSpillIo)
    }

    fn spill_with_io(&mut self, postings: &mut Vec<Posting>, io: &mut impl SpillIo) -> Result<()> {
        postings.sort_unstable();
        postings.dedup();
        let limit = self.config.max_spill_bytes;
        // Unlike a merge, this run is already materialized: reject the entire
        // output before creating a file or consuming a run sequence number.
        postings.iter().try_fold(
            checked_spill_bytes(self.bytes, RUN_HEADER.len() as u64, limit)?,
            |bytes, posting| checked_spill_bytes(bytes, posting.encoded_len(), limit),
        )?;
        for posting in postings.iter() {
            self.prepare(posting.term.len(), 0)?;
        }
        let guard = self.next_guard()?;
        let mut writer = SpillRunWriter::create(&guard.path, self.bytes, limit, io, &self.control)?;
        for posting in postings.iter() {
            writer.push(posting)?;
        }
        self.bytes = writer.finish()?;
        self.max_posting_bytes = self.max_posting_bytes.max(
            postings
                .iter()
                .map(|posting| Posting::resident_bytes(&posting.term))
                .max()
                .unwrap_or(0),
        );
        self.register(guard)?;
        postings.clear();
        Ok(())
    }

    fn compact(&mut self) -> Result<()> {
        self.compact_with_io(&mut FileSpillIo)
    }

    fn compact_with_io(&mut self, io: &mut impl SpillIo) -> Result<()> {
        let configured_fan_in = self.config.max_merge_fan_in.get();
        if configured_fan_in < 2 {
            return Err(HawDBError::Storage(
                "lexical merge fan-in must be at least two".to_string(),
            ));
        }
        // The configured fan-in is a ceiling, not a mandate to retain that many
        // heads. Reserve a deduplication head too, using actual spilled records
        // rather than the caller's potentially generous term-length policy.
        let memory_fan_in = self
            .config
            .build_memory_bytes
            .get()
            .checked_div(self.max_posting_bytes)
            .unwrap_or(u64::MAX)
            .saturating_sub(1);
        let fan_in =
            configured_fan_in.min(usize::try_from(memory_fan_in).unwrap_or(usize::MAX).max(2));
        while self.paths.len() > fan_in {
            // Keep sources and completed destinations owned until the entire
            // level succeeds, including if a source unlink fails or unwinds.
            let old_len = self.paths.len();
            for start in (0..old_len).step_by(fan_in) {
                let end = start.saturating_add(fan_in).min(old_len);
                let guard = self.next_guard()?;
                self.bytes = merge_runs(
                    &self.paths[start..end],
                    &guard.path,
                    self.config,
                    self.bytes,
                    io,
                    &self.control,
                )?;
                self.register(guard)?;
                for source in &mut self.paths[start..end] {
                    native_path::with_scratch(
                        source._memory.as_ref().map(Grant::reservation),
                        &source.path,
                        || io.remove_in(&source.path, &self.control),
                    )?;
                    source.disarm();
                }
            }
            self.paths.drain(..old_len);
        }
        Ok(())
    }

    fn next_path(&mut self) -> Result<PathBuf> {
        let required = self.sequence.checked_add(1).ok_or_else(|| {
            HawDBError::Storage("lexical spill run sequence overflow".to_string())
        })?;
        if required > self.config.max_spill_runs.get() {
            return Err(crate::build_control::ConfiguredBudgetRefusal {
                resource: hawdb_core::ResourceBudgetKind::SpillRuns,
                scope: hawdb_core::ResourceBudgetScope::Operator,
                owner: "lexical build spill runs",
                requested: 1,
                used: self.sequence as u64,
                budget: self.config.max_spill_runs.get() as u64,
                budget_option:
                    hawdb_core::ResourceBudgetOption::LexicalProjectionConfigMaxSpillRuns,
                message: format!(
                    "lexical build requires {required} spill runs, exceeding {}",
                    self.config.max_spill_runs
                ),
            }
            .into_error());
        }
        let path = self.root.join(format!(
            ".search-lexical.{}.{}.tmp",
            self.generation, self.sequence
        ));
        self.sequence = required;
        Ok(path)
    }
}

struct RunReader {
    reader: BufReader<crate::out_of_core::SpillFile>,
    config: LexicalProjectionConfig,
    control: SpillControl,
    _buffer_memory: Option<crate::build_memory::reserved::Grant>,
}

impl RunReader {
    #[cfg(test)]
    fn open(path: &Path, config: LexicalProjectionConfig) -> Result<Self> {
        Self::open_with_control(path, config, &SpillControl::fixture(None, None))
    }

    fn open_with_control(
        path: &Path,
        config: LexicalProjectionConfig,
        control: &SpillControl,
    ) -> Result<Self> {
        control.check()?;
        let memory = control.reserve(SPILL_IO_BUFFER_BYTES)?;
        let file = control.with_path(path, || control.open(path))?;
        let mut reader = BufReader::with_capacity(SPILL_IO_BUFFER_BYTES, file);
        let mut header = [0u8; 8];
        reader.read_exact(&mut header)?;
        if &header != RUN_HEADER {
            return Err(HawDBError::Storage(
                "lexical spill run header mismatch".into(),
            ));
        }
        Ok(Self {
            reader,
            config,
            control: control.clone(),
            _buffer_memory: memory,
        })
    }

    fn next(&mut self, available_bytes: u64) -> Result<Option<RunPosting>> {
        self.control.check()?;
        let available_strings = available_bytes.saturating_sub(32);
        let Some(length) = read_optional_length(
            &mut self.reader,
            self.config.max_term_bytes.get().min(available_strings),
        )?
        else {
            return Ok(None);
        };
        if available_bytes < 32 {
            return Err(HawDBError::Storage(
                "lexical merge head exceeds the build memory budget".into(),
            ));
        }
        let term = self.control.build_term(length, || {
            spill_memory::read_text(&mut self.reader, length, &self.control)
        })?;
        let mut ordinal = [0u8; 8];
        self.reader.read_exact(&mut ordinal)?;
        let term_frequency = read_u32(&mut self.reader)?;
        if term_frequency == 0 {
            return Err(HawDBError::Storage("invalid lexical spill posting".into()));
        }
        Ok(Some(RunPosting {
            posting: Posting {
                term,
                ordinal: u64::from_le_bytes(ordinal),
                term_frequency,
            },
        }))
    }
}

fn merge_runs(
    paths: &[impl AsRef<Path>],
    destination: &Path,
    config: LexicalProjectionConfig,
    previous_bytes: u64,
    io: &mut impl SpillIo,
    control: &SpillControl,
) -> Result<u64> {
    let mut writer = SpillRunWriter::create(
        destination,
        previous_bytes,
        config.max_spill_bytes,
        io,
        control,
    )?;
    visit_merged_postings_with_control(paths, config, control, |posting| writer.push(posting))?;
    writer.finish()
}

#[cfg(test)]
fn visit_merged_postings(
    paths: &[impl AsRef<Path>],
    config: LexicalProjectionConfig,
    consume: impl FnMut(&Posting) -> Result<()>,
) -> Result<()> {
    visit_merged_postings_with_control(paths, config, &SpillControl::fixture(None, None), consume)
}

fn visit_merged_postings_with_control(
    paths: &[impl AsRef<Path>],
    config: LexicalProjectionConfig,
    control: &SpillControl,
    mut consume: impl FnMut(&Posting) -> Result<()>,
) -> Result<()> {
    control.check()?;
    // Admit the complete registry before opening readers or growing the heap.
    let _reader_slots = control.reserve(crate::build_memory::checked_mul(
        paths.len(),
        std::mem::size_of::<RunReader>(),
    )?)?;
    let mut readers = Vec::with_capacity(paths.len());
    for path in paths {
        readers.push(RunReader::open_with_control(
            path.as_ref(),
            config,
            control,
        )?);
    }
    let _heap_slots = control.reserve(crate::build_memory::checked_mul(
        paths.len(),
        std::mem::size_of::<Reverse<(RunPosting, usize)>>(),
    )?)?;
    let mut heap = BinaryHeap::with_capacity(paths.len());
    let mut resident_bytes = 0u64;
    for (index, reader) in readers.iter_mut().enumerate() {
        if let Some(posting) = reader.next(
            config
                .build_memory_bytes
                .get()
                .saturating_sub(resident_bytes),
        )? {
            resident_bytes += Posting::resident_bytes(&posting.term);
            heap.push(Reverse((posting, index)));
        }
    }
    let mut previous: Option<RunPosting> = None;
    while let Some(Reverse((posting, index))) = heap.pop() {
        control.check()?;
        if previous.as_ref() != Some(&posting) {
            consume(&posting)?;
            if let Some(previous) = previous.take() {
                resident_bytes -= Posting::resident_bytes(&previous.term);
            }
            previous = Some(posting);
        } else {
            resident_bytes -= Posting::resident_bytes(&posting.term);
        }
        if let Some(next) = readers[index].next(
            config
                .build_memory_bytes
                .get()
                .saturating_sub(resident_bytes),
        )? {
            resident_bytes += Posting::resident_bytes(&next.term);
            heap.push(Reverse((next, index)));
        }
    }
    Ok(())
}

fn encode_block_header(
    output: &mut impl Write,
    generation: u64,
    block_id: u64,
    kind: BlockKind,
    count: usize,
) -> Result<()> {
    let count = u32::try_from(count)
        .map_err(|_| HawDBError::Storage("lexical block count exceeds u32".to_string()))?;
    output.write_all(BLOCK_HEADER)?;
    output.write_all(&generation.to_le_bytes())?;
    output.write_all(&block_id.to_le_bytes())?;
    output.write_all(&[match kind {
        BlockKind::Documents => 1,
        BlockKind::Postings => 2,
    }])?;
    output.write_all(&count.to_le_bytes())?;
    Ok(())
}

#[cfg(test)]
fn encode_posting(mut writer: impl Write, posting: &Posting) -> Result<()> {
    write_string(&mut writer, &posting.term)?;
    writer.write_all(&posting.ordinal.to_le_bytes())?;
    writer.write_all(&posting.term_frequency.to_le_bytes())?;
    Ok(())
}

#[cfg(test)]
fn decode_posting_block(
    bytes: &[u8],
    generation: u64,
    descriptor: &BlockDescriptor,
    max_term_bytes: u64,
    mut consumer: impl FnMut(Posting) -> Result<()>,
) -> Result<()> {
    let block = split_posting_block(bytes, generation, descriptor)?;
    dictionary_map(block.dictionary, |dictionary| {
        use fst::Streamer;

        let mut stream = dictionary.stream();
        let mut expected_offset = 0usize;
        let mut decoded_count = 0u32;
        let mut first = None;
        let mut previous = None;
        while let Some((term_bytes, value)) = stream.next() {
            let term = std::str::from_utf8(term_bytes).map_err(|error| {
                HawDBError::or_stop(&error, || {
                    HawDBError::Storage(format!(
                        "lexical term dictionary has invalid UTF-8: {error}"
                    ))
                })
            })?;
            admit_term_bytes(
                term.len() as u64,
                NonZeroU64::new(max_term_bytes).ok_or_else(|| {
                    HawDBError::Storage("lexical term dictionary has a zero term bound".to_string())
                })?,
            )?;
            let (offset, document_frequency) = unpack_dictionary_value(value)?;
            if offset != expected_offset || document_frequency > block.count - decoded_count {
                return Err(HawDBError::Storage(
                    "lexical term dictionary offsets are invalid".to_string(),
                ));
            }
            let next_offset = decode_term_frames(
                block.payload,
                offset,
                document_frequency,
                &mut Vec::new(),
                |entry| {
                    let posting = Posting {
                        term: Term::untracked(term.to_owned()),
                        ordinal: entry.ordinal,
                        term_frequency: entry.tf,
                    };
                    if previous.as_ref().is_some_and(|previous: &Posting| {
                        (&previous.term, previous.ordinal) >= (&posting.term, posting.ordinal)
                    }) {
                        return Err(HawDBError::Storage(
                            "lexical posting block is invalid or unordered".to_string(),
                        ));
                    }
                    if first.is_none() {
                        first = Some(posting.term.as_str().to_owned());
                    }
                    consumer(posting.clone())?;
                    previous = Some(posting);
                    Ok(())
                },
            )?;
            expected_offset = next_offset;
            decoded_count = decoded_count.saturating_add(document_frequency);
        }
        let previous_term = previous
            .map(|posting| posting.term.into_untracked())
            .transpose()?;
        if decoded_count != block.count || expected_offset != block.payload.len() {
            return Err(HawDBError::Storage(
                "lexical term dictionary counts are inconsistent".to_string(),
            ));
        }
        validate_block_tail(SliceCursor::new(&[]), descriptor, first, previous_term)
    })
}

#[cfg(test)]
fn decode_posting_block_for_term(
    bytes: &[u8],
    generation: u64,
    descriptor: &BlockDescriptor,
    term: &str,
    consumer: impl FnMut(posting_codec::Posting) -> Result<()>,
) -> Result<()> {
    let block = split_posting_block(bytes, generation, descriptor)?;
    if term < descriptor.min_key.as_str() || term > descriptor.max_key.as_str() {
        return Err(HawDBError::Storage(
            "lexical posting block does not cover the requested term".to_string(),
        ));
    }
    dictionary_map(block.dictionary, |dictionary| {
        let Some(value) = dictionary.get(term) else {
            return Ok(());
        };
        let (offset, document_frequency) = unpack_dictionary_value(value)?;
        if document_frequency > block.count {
            return Err(HawDBError::Storage(
                "lexical term dictionary count exceeds its block".to_string(),
            ));
        }
        decode_term_frames(
            block.payload,
            offset,
            document_frequency,
            &mut Vec::new(),
            consumer,
        )?;
        Ok(())
    })
}

struct PostingBlock<'a> {
    count: u32,
    dictionary: &'a [u8],
    payload: &'a [u8],
}

fn split_posting_block<'a>(
    bytes: &'a [u8],
    generation: u64,
    descriptor: &BlockDescriptor,
) -> Result<PostingBlock<'a>> {
    let mut cursor = SliceCursor::new(bytes);
    let count = decode_block_header(&mut cursor, generation, descriptor, BlockKind::Postings)?;
    let dictionary_len = cursor.u32()? as usize;
    let dictionary = cursor.bytes(dictionary_len)?;
    let payload = cursor.remaining();
    if dictionary.is_empty() || payload.is_empty() {
        return Err(HawDBError::Storage(
            "lexical posting block has an empty dictionary or payload".to_string(),
        ));
    }
    Ok(PostingBlock {
        count,
        dictionary,
        payload,
    })
}

#[cfg(test)]
fn dictionary_map<T>(
    bytes: &[u8],
    consume: impl FnOnce(&fst::Map<&[u8]>) -> Result<T>,
) -> Result<T> {
    catch_dictionary_panic(|| {
        let dictionary = verified_dictionary(bytes)?;
        consume(&dictionary)
    })
}

#[cfg(test)]
thread_local! {
    static DICTIONARY_VERIFICATIONS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
    static FRAME_PAYLOAD_DECODES: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
    static FRAME_PAYLOAD_VALIDATIONS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

fn verified_dictionary<D: AsRef<[u8]>>(bytes: D) -> Result<fst::Map<D>> {
    let dictionary = fst::Map::new(bytes).map_err(|error| {
        HawDBError::or_stop(&error, || {
            HawDBError::Storage(format!("invalid lexical term dictionary: {error}"))
        })
    })?;
    #[cfg(test)]
    DICTIONARY_VERIFICATIONS.with(|count| count.set(count.get() + 1));
    dictionary.as_fst().verify().map_err(|error| {
        HawDBError::or_stop(&error, || {
            HawDBError::Storage(format!("invalid lexical term dictionary checksum: {error}"))
        })
    })?;
    Ok(dictionary)
}

fn catch_dictionary_panic<T>(consume: impl FnOnce() -> Result<T>) -> Result<T> {
    std::panic::catch_unwind(std::panic::AssertUnwindSafe(consume)).map_err(|_| {
        HawDBError::Storage("lexical term dictionary panicked during decoding".to_string())
    })?
}

fn unpack_dictionary_value(value: u64) -> Result<(usize, u32)> {
    let offset = usize::try_from(value >> 32).map_err(|_| {
        HawDBError::Storage("lexical term dictionary offset exceeds usize".to_string())
    })?;
    let document_frequency = value as u32;
    if document_frequency == 0 {
        return Err(HawDBError::Storage(
            "lexical term dictionary has a zero document frequency".to_string(),
        ));
    }
    Ok((offset, document_frequency))
}

/// Structurally validate all `LXP1` frames of one term in a loaded posting
/// block without retaining decoded postings for skipped/later frames, decoding
/// only the first frame whose `last >= target` into `target_frame_out` (`<= 128`
/// entries) while recording per-frame `(payload_offset, header)` metadata.
fn collect_and_validate_term_frames(
    payload: &[u8],
    offset: usize,
    document_frequency: u32,
    document_count: u64,
    target: u64,
    target_frame_out: &mut Vec<QueryPosting>,
    frames_out: &mut Vec<LazyFrameMeta>,
) -> Result<Option<usize>> {
    target_frame_out.clear();
    frames_out.clear();
    let max_possible = payload.len().saturating_sub(offset).saturating_mul(3);
    let reserve_entries = usize::try_from(document_frequency)
        .unwrap_or(usize::MAX)
        .min(max_possible);
    frames_out.reserve(reserve_entries.div_ceil(posting_codec::BLOCK_LEN));
    let mut position = offset;
    let mut decoded_count = 0u32;
    let mut previous: Option<u64> = None;
    let mut selected: Option<usize> = None;
    while decoded_count < document_frequency {
        let slice = payload.get(position..).ok_or_else(|| {
            HawDBError::Storage("lexical term offset exceeds payload".to_string())
        })?;
        let header = posting_codec::parse_header(slice).map_err(|error| {
            HawDBError::Storage(format!("invalid lexical posting frame: {error}"))
        })?;
        let frame_count = u32::try_from(header.count).map_err(|_| {
            HawDBError::Storage("lexical posting frame count exceeds u32".to_string())
        })?;
        if frame_count > document_frequency - decoded_count {
            return Err(HawDBError::Storage(
                "lexical posting frames exceed the term document frequency".to_string(),
            ));
        }
        if previous.is_some_and(|prev| prev >= header.base) {
            return Err(HawDBError::Storage(
                "lexical posting frame is invalid or unordered".to_string(),
            ));
        }
        if header.last >= document_count {
            return Err(HawDBError::Storage(
                "lexical posting ordinal exceeds its generation".to_string(),
            ));
        }
        let length = if selected.is_none() && header.last >= target {
            target_frame_out.reserve(posting_codec::BLOCK_LEN);
            #[cfg(test)]
            FRAME_PAYLOAD_DECODES.with(|count| count.set(count.get() + 1));
            let length = posting_codec::decode_with_header_into(slice, header, target_frame_out)
                .map_err(|error| {
                    HawDBError::Storage(format!("invalid lexical posting frame: {error}"))
                })?;
            if target_frame_out.len() != header.count {
                return Err(HawDBError::Storage(
                    "invalid lexical posting frame length or count".to_string(),
                ));
            }
            selected = Some(frames_out.len());
            length
        } else {
            #[cfg(test)]
            FRAME_PAYLOAD_VALIDATIONS.with(|count| count.set(count.get() + 1));
            posting_codec::validate_with_header(slice, header).map_err(|error| {
                HawDBError::Storage(format!("invalid lexical posting frame: {error}"))
            })?
        };
        if length != header.length {
            return Err(HawDBError::Storage(
                "invalid lexical posting frame length or count".to_string(),
            ));
        }
        frames_out.push(LazyFrameMeta {
            payload_offset: position,
            header,
        });
        previous = Some(header.last);
        position = position.checked_add(length).ok_or_else(|| {
            HawDBError::Storage("lexical posting frame offset overflows".to_string())
        })?;
        decoded_count = decoded_count.saturating_add(frame_count);
    }
    Ok(selected)
}

/// Header-only scan for a multi-frame term run whose exact physical
/// `(block_offset, block_length, block_checksum, term_offset, df)` has already
/// passed full structural payload validation under this reader.
fn collect_verified_term_frame_headers(
    payload: &[u8],
    offset: usize,
    document_frequency: u32,
    document_count: u64,
    frames_out: &mut Vec<LazyFrameMeta>,
) -> Result<()> {
    frames_out.clear();
    let max_possible = payload.len().saturating_sub(offset).saturating_mul(3);
    let reserve_entries = usize::try_from(document_frequency)
        .unwrap_or(usize::MAX)
        .min(max_possible);
    frames_out.reserve(reserve_entries.div_ceil(posting_codec::BLOCK_LEN));
    let mut position = offset;
    let mut decoded_count = 0u32;
    let mut previous: Option<u64> = None;
    while decoded_count < document_frequency {
        let slice = payload.get(position..).ok_or_else(|| {
            HawDBError::Storage("lexical term offset exceeds payload".to_string())
        })?;
        let header = posting_codec::parse_header(slice).map_err(|error| {
            HawDBError::Storage(format!("invalid lexical posting frame: {error}"))
        })?;
        let frame_count = u32::try_from(header.count).map_err(|_| {
            HawDBError::Storage("lexical posting frame count exceeds u32".to_string())
        })?;
        if frame_count > document_frequency - decoded_count {
            return Err(HawDBError::Storage(
                "lexical posting frames exceed the term document frequency".to_string(),
            ));
        }
        if previous.is_some_and(|prev| prev >= header.base) {
            return Err(HawDBError::Storage(
                "lexical posting frame is invalid or unordered".to_string(),
            ));
        }
        if header.last >= document_count {
            return Err(HawDBError::Storage(
                "lexical posting ordinal exceeds its generation".to_string(),
            ));
        }
        frames_out.push(LazyFrameMeta {
            payload_offset: position,
            header,
        });
        previous = Some(header.last);
        position = position.checked_add(header.length).ok_or_else(|| {
            HawDBError::Storage("lexical posting frame offset overflows".to_string())
        })?;
        decoded_count = decoded_count.saturating_add(frame_count);
    }
    Ok(())
}

/// Decode and structurally validate all `LXP1` frames of one term in a loaded
/// posting block, recording per-128-posting-frame spans so intra-block WAND
/// pruning uses tight frame upper bounds without deferring corruption checks.
fn decode_term_frames_with_spans(
    payload: &[u8],
    offset: usize,
    document_frequency: u32,
    document_count: u64,
    output: &mut Vec<QueryPosting>,
    frames_out: &mut Vec<FrameSpan>,
) -> Result<usize> {
    output.clear();
    frames_out.clear();
    let max_possible = payload.len().saturating_sub(offset).saturating_mul(3);
    let reserve_entries = usize::try_from(document_frequency)
        .unwrap_or(usize::MAX)
        .min(max_possible);
    output.reserve(reserve_entries);
    frames_out.reserve(reserve_entries.div_ceil(posting_codec::BLOCK_LEN));
    let mut position = offset;
    let mut decoded_count = 0u32;
    let mut previous: Option<u64> = None;
    while decoded_count < document_frequency {
        let slice = payload.get(position..).ok_or_else(|| {
            HawDBError::Storage("lexical term offset exceeds payload".to_string())
        })?;
        let header = posting_codec::parse_header(slice).map_err(|error| {
            HawDBError::Storage(format!("invalid lexical posting frame: {error}"))
        })?;
        let frame_count = u32::try_from(header.count).map_err(|_| {
            HawDBError::Storage("lexical posting frame count exceeds u32".to_string())
        })?;
        if frame_count > document_frequency - decoded_count {
            return Err(HawDBError::Storage(
                "lexical posting frames exceed the term document frequency".to_string(),
            ));
        }
        if previous.is_some_and(|prev| prev >= header.base) {
            return Err(HawDBError::Storage(
                "lexical posting frame is invalid or unordered".to_string(),
            ));
        }
        let start = output.len();
        #[cfg(test)]
        FRAME_PAYLOAD_DECODES.with(|count| count.set(count.get() + 1));
        let length =
            posting_codec::decode_with_header_into(slice, header, output).map_err(|error| {
                HawDBError::Storage(format!("invalid lexical posting frame: {error}"))
            })?;
        if length != header.length || output.len().saturating_sub(start) != header.count {
            return Err(HawDBError::Storage(
                "invalid lexical posting frame length or count".to_string(),
            ));
        }
        // `decode_with_header_into` verifies strict monotonicity from `header.base`
        // to `header.last`, so checking `previous < header.base` and
        // `header.last < document_count` covers every entry in the frame.
        if header.last >= document_count {
            return Err(HawDBError::Storage(
                "lexical posting ordinal exceeds its generation".to_string(),
            ));
        }
        frames_out.push(FrameSpan {
            start,
            end: output.len(),
            bounds: PostingBlockBounds {
                last: header.last,
                max_tf: header.max_tf,
            },
        });
        previous = Some(header.last);
        position = position.checked_add(length).ok_or_else(|| {
            HawDBError::Storage("lexical posting frame offset overflows".to_string())
        })?;
        decoded_count = decoded_count.saturating_add(frame_count);
    }
    Ok(position)
}

#[cfg(test)]
fn decode_term_frames(
    payload: &[u8],
    offset: usize,
    document_frequency: u32,
    output: &mut Vec<QueryPosting>,
    mut consumer: impl FnMut(posting_codec::Posting) -> Result<()>,
) -> Result<usize> {
    output.clear();
    let mut position = offset;
    let mut decoded_count = 0u32;
    let mut previous = None;
    while decoded_count < document_frequency {
        let start = output.len();
        let length = posting_codec::decode_prefix_into(
            payload.get(position..).ok_or_else(|| {
                HawDBError::Storage("lexical term offset exceeds payload".to_string())
            })?,
            output,
        )
        .map_err(|error| HawDBError::Storage(format!("invalid lexical posting frame: {error}")))?;
        let frame = &output[start..];
        let frame_count = u32::try_from(frame.len()).map_err(|_| {
            HawDBError::Storage("lexical posting frame count exceeds u32".to_string())
        })?;
        if frame_count > document_frequency - decoded_count {
            return Err(HawDBError::Storage(
                "lexical posting frames exceed the term document frequency".to_string(),
            ));
        }
        for &entry in frame {
            if previous.is_some_and(|previous| previous >= entry.ordinal) {
                return Err(HawDBError::Storage(
                    "lexical posting frame is invalid or unordered".to_string(),
                ));
            }
            consumer(entry)?;
            previous = Some(entry.ordinal);
        }
        position = position.checked_add(length).ok_or_else(|| {
            HawDBError::Storage("lexical posting frame offset overflows".to_string())
        })?;
        decoded_count = decoded_count.saturating_add(frame_count);
    }
    Ok(position)
}

fn decode_block_header(
    cursor: &mut SliceCursor<'_>,
    generation: u64,
    descriptor: &BlockDescriptor,
    kind: BlockKind,
) -> Result<u32> {
    if cursor.bytes(8)? != BLOCK_HEADER
        || cursor.u64()? != generation
        || cursor.u64()? != descriptor.block_id
        || cursor.u8()?
            != match kind {
                BlockKind::Documents => 1,
                BlockKind::Postings => 2,
            }
    {
        return Err(HawDBError::Storage(
            "lexical block header does not match its manifest".to_string(),
        ));
    }
    let count = cursor.u32()?;
    if count != descriptor.entry_count {
        return Err(HawDBError::Storage(
            "lexical block count does not match its manifest".to_string(),
        ));
    }
    Ok(count)
}

#[cfg(test)]
fn validate_block_tail(
    cursor: SliceCursor<'_>,
    descriptor: &BlockDescriptor,
    first: Option<String>,
    last: Option<String>,
) -> Result<()> {
    if !cursor.is_empty()
        || first.as_deref() != Some(descriptor.min_key.as_str())
        || last.as_deref() != Some(descriptor.max_key.as_str())
    {
        return Err(HawDBError::Storage(
            "lexical block payload bounds do not match its manifest".to_string(),
        ));
    }
    Ok(())
}

struct SliceCursor<'a> {
    bytes: &'a [u8],
    offset: usize,
}

impl<'a> SliceCursor<'a> {
    const fn new(bytes: &'a [u8]) -> Self {
        Self { bytes, offset: 0 }
    }

    fn bytes(&mut self, length: usize) -> Result<&'a [u8]> {
        let end = self
            .offset
            .checked_add(length)
            .ok_or_else(|| HawDBError::Storage("lexical block cursor overflow".to_string()))?;
        let bytes = self
            .bytes
            .get(self.offset..end)
            .ok_or_else(|| HawDBError::Storage("lexical block is truncated".to_string()))?;
        self.offset = end;
        Ok(bytes)
    }

    fn u8(&mut self) -> Result<u8> {
        Ok(self.bytes(1)?[0])
    }

    fn u32(&mut self) -> Result<u32> {
        Ok(u32::from_le_bytes(self.bytes(4)?.try_into().unwrap()))
    }

    fn u64(&mut self) -> Result<u64> {
        Ok(u64::from_le_bytes(self.bytes(8)?.try_into().unwrap()))
    }

    fn remaining(&self) -> &'a [u8] {
        &self.bytes[self.offset..]
    }

    /// Advances past one length-prefixed string without decoding it.
    fn skip_string(&mut self, max: u64) -> Result<()> {
        let length = self.u32()? as usize;
        if length as u64 > max {
            return Err(HawDBError::Storage(format!(
                "lexical string uses {length} bytes, exceeding {max}"
            )));
        }
        self.bytes(length)?;
        Ok(())
    }

    fn borrowed_string(&mut self, max: u64) -> Result<&'a str> {
        let length = self.u32()? as usize;
        if length as u64 > max {
            return Err(HawDBError::Storage(format!(
                "lexical string uses {length} bytes, exceeding {max}"
            )));
        }
        std::str::from_utf8(self.bytes(length)?).map_err(|error| {
            HawDBError::or_stop(&error, || {
                HawDBError::Storage(format!("invalid lexical UTF-8: {error}"))
            })
        })
    }

    fn is_empty(&self) -> bool {
        self.offset == self.bytes.len()
    }
}

fn write_string(writer: &mut impl Write, value: &str) -> Result<()> {
    let length = u32::try_from(value.len())
        .map_err(|_| HawDBError::Storage("lexical string exceeds u32".to_string()))?;
    writer.write_all(&length.to_le_bytes())?;
    writer.write_all(value.as_bytes())?;
    Ok(())
}

fn read_optional_length(reader: &mut impl Read, max: u64) -> Result<Option<usize>> {
    let mut length = [0u8; 4];
    match reader.read(&mut length)? {
        0 => return Ok(None),
        4 => {}
        count => {
            reader.read_exact(&mut length[count..])?;
        }
    }
    let length = u32::from_le_bytes(length) as usize;
    if length as u64 > max {
        return Err(HawDBError::Storage(
            "lexical spill string exceeds its admitted length".to_string(),
        ));
    }
    Ok(Some(length))
}

fn read_u32(reader: &mut impl Read) -> Result<u32> {
    let mut bytes = [0u8; 4];
    reader.read_exact(&mut bytes)?;
    Ok(u32::from_le_bytes(bytes))
}

fn file_digest(file: &File) -> Result<(u64, u64)> {
    let mut file = file.try_clone()?;
    file.seek(SeekFrom::Start(0))?;
    let mut digest = Digest::new();
    let mut total = 0u64;
    let mut buffer = vec![0u8; 1024 * 1024];
    loop {
        let read = file.read(&mut buffer)?;
        if read == 0 {
            break;
        }
        digest.update(&buffer[..read]);
        total = total.saturating_add(read as u64);
    }
    Ok((total, digest.finish()))
}

fn checksum(bytes: &[u8]) -> u64 {
    let mut digest = Digest::new();
    digest.update(bytes);
    digest.finish()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn complete_score_ceiling_counts_distinct_entries_before_allocation() {
        let mut scores = ScoreCollector::new(None, 1, None)
            .unwrap()
            .with_complete_candidate_limit(Some(1));
        scores.push("a", 1.0).unwrap();
        scores.push("a", 2.0).unwrap();
        assert!(matches!(scores.push("b", 3.0),
            Err(HawDBError::ResourceBudgetExceeded(cause)) if cause.budget_option == hawdb_core::ResourceBudgetOption::TextSearchMaxCandidates));
        let ScoreStorage::Full(values) = &scores.storage else {
            panic!()
        };
        assert_eq!(values.len(), 1);
        assert_eq!(values["a"], 2.0);
    }

    #[test]
    fn corpus_retractions_match_rebuilding_every_subset() {
        let documents = [
            (5, vec!["graph".to_string()]),
            (0, vec![]),
            (7, vec!["graph".to_string(), "memory".to_string()]),
        ];
        for mask in 0u8..8 {
            for reverse in [false, true] {
                let mut statistics = LexicalCorpusStatistics {
                    document_count: 3,
                    total_document_len: 12,
                    document_frequencies: BTreeMap::from([
                        ("graph".into(), 2),
                        ("memory".into(), 1),
                    ]),
                    bytes_read: 17,
                };
                let mut removed = Vec::new();
                let mut expected = LexicalCorpusStatistics {
                    bytes_read: 17,
                    document_frequencies: BTreeMap::from([
                        ("graph".into(), 0),
                        ("memory".into(), 0),
                    ]),
                    ..Default::default()
                };
                for (index, (length, terms)) in documents.iter().enumerate() {
                    if mask & (1 << index) != 0 {
                        removed.push((*length, terms.as_slice()));
                    } else {
                        expected.document_count += 1;
                        expected.total_document_len += length;
                        for term in terms {
                            *expected.document_frequencies.get_mut(term).unwrap() += 1;
                        }
                    }
                }
                if reverse {
                    removed.reverse();
                }
                statistics.retract_documents(removed).unwrap();
                assert_eq!(statistics, expected, "mask={mask}, reverse={reverse}");
            }
        }
    }

    #[test]
    fn corpus_retractions_are_exact_and_atomic() {
        let original = LexicalCorpusStatistics {
            document_count: 3,
            total_document_len: 12,
            document_frequencies: BTreeMap::from([("graph".into(), 2), ("memory".into(), 1)]),
            bytes_read: 17,
        };
        let graph = vec!["graph".to_string()];
        let memory = vec!["memory".to_string()];
        let mut actual = original.clone();
        actual
            .retract_documents([(4, graph.as_slice()), (3, memory.as_slice())])
            .unwrap();
        assert_eq!(
            actual,
            LexicalCorpusStatistics {
                document_count: 1,
                total_document_len: 5,
                document_frequencies: BTreeMap::from([("graph".into(), 1), ("memory".into(), 0)]),
                bytes_read: 17,
            }
        );
        actual.retract_documents([(5, graph.as_slice())]).unwrap();
        assert_eq!(actual.document_count, 0);
        assert_eq!(actual.total_document_len, 0);
        assert!(actual.document_frequencies.values().all(|df| *df == 0));

        let cases = [
            vec![(4, graph.clone()), (9, memory.clone())], // length underflow after a valid prefix
            vec![(3, memory.clone()), (3, memory.clone())], // DF underflow
            vec![(4, graph.clone()), (3, memory.clone()), (4, graph.clone())], // nonzero empty length
            vec![
                (4, graph.clone()),
                (3, memory.clone()),
                (5, graph.clone()),
                (0, vec![]),
            ], // count underflow
            vec![(4, vec![]), (3, vec![])], // remaining DF exceeds remaining documents
            vec![(4, vec!["graph".into(), "graph".into()])],
            vec![(4, vec!["memory".into(), "graph".into()])],
            vec![(4, vec![String::new()])],
        ];
        for retractions in cases {
            let mut actual = original.clone();
            assert!(actual
                .retract_documents(
                    retractions
                        .iter()
                        .map(|(len, terms)| (*len, terms.as_slice()))
                )
                .is_err());
            assert_eq!(actual, original);
        }
    }

    #[cfg(feature = "full-text-search")]
    mod block_ranges;
    #[cfg(feature = "full-text-search")]
    mod checkpoint;
    mod cursor_selection;
    #[cfg(feature = "full-text-search")]
    mod posting_cache;
    #[cfg(feature = "full-text-search")]
    mod posting_merge;
    mod pruning;
    mod query_context;
    mod robustness;

    fn projection_root(name: &str) -> PathBuf {
        crate::test_temp_dir().join(format!(
            "hawdb-lexical-projection-{name}-{}-{:?}",
            std::process::id(),
            std::thread::current().id()
        ))
    }

    fn document(id: &str, title: &str, content: &str) -> SearchDocument {
        SearchDocument {
            id: id.to_string(),
            title: title.to_string(),
            content: content.to_string(),
            embedding: None,
            metadata: BTreeMap::new(),
        }
    }

    fn term_posting_bytes(reader: &LexicalProjectionReader, term: &str) -> u64 {
        reader
            .manifest
            .blocks
            .iter()
            .filter(|block| {
                block.kind == BlockKind::Postings
                    && block.min_key.as_str() <= term
                    && term <= block.max_key.as_str()
            })
            .map(|block| block.length)
            .sum()
    }

    #[test]
    fn internal_reopen_preserves_the_manifest_budget() {
        let root = projection_root("manifest-budget-reopen");
        fs::create_dir_all(&root).unwrap();
        let documents = [document("a", "Graph", "storage")];
        let config = LexicalProjectionConfig {
            max_manifest_bytes: NonZeroU64::new(4096).unwrap(),
            ..Default::default()
        };
        let reader = LexicalProjectionWriter::new(config)
            .write(
                &root,
                1,
                None,
                11,
                13,
                documents.iter(),
                &Default::default(),
            )
            .unwrap();
        assert_eq!(reader.config.max_manifest_bytes, config.max_manifest_bytes);
        drop(reader);
        fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn projection_scores_match_reference_bm25_and_reopens() {
        let root = projection_root("reference");
        let _ = fs::remove_dir_all(&root);
        fs::create_dir_all(&root).unwrap();
        let analyzer = SearchAnalyzerLexicon::default();
        let documents = BTreeMap::from([
            ("a".to_string(), document("a", "Graph Graph", "storage")),
            ("b".to_string(), document("b", "Graph", "memory retrieval")),
            ("c".to_string(), document("c", "Vector", "embedding")),
        ]);
        let config = LexicalProjectionConfig {
            build_memory_bytes: NonZeroU64::new(256).unwrap(),
            target_block_bytes: NonZeroU64::new(128).unwrap(),
            max_block_bytes: NonZeroU64::new(1024).unwrap(),
            max_merge_fan_in: NonZeroUsize::new(2).unwrap(),
            ..LexicalProjectionConfig::default()
        };
        let reader = LexicalProjectionWriter::new(config)
            .write(&root, 1, Some(7), 11, 13, documents.values(), &analyzer)
            .unwrap();
        let terms = BTreeSet::from(["graph".to_string()]);
        let report = reader
            .score(&terms, &LexicalMiniDelta::default(), None, |_| Ok(true))
            .unwrap();
        assert_eq!(
            reader
                .query_statistics(&terms, config.max_term_bytes)
                .unwrap()
                .document_frequency("graph"),
            2
        );
        assert!(report.document_bytes_read > 0);
        assert_eq!(
            report.bytes_read,
            term_posting_bytes(&reader, "graph").saturating_mul(2) + report.document_bytes_read
        );
        let corpus = super::super::TextCorpusStats::from_documents(documents.values(), &analyzer);
        for document in documents.values() {
            let expected = super::super::bm25_score(&terms, document, &corpus, &analyzer);
            assert_eq!(
                report.scores.get(&document.id).copied().unwrap_or(0.0),
                expected
            );
        }
        let reopened = LexicalProjectionReader::load(&root, Some(7), 11, 13, config)
            .unwrap()
            .unwrap();
        assert_eq!(reopened.generation(), 1);
        let mut invalid_manifest = reopened.manifest.clone();
        invalid_manifest
            .blocks
            .iter_mut()
            .find(|block| block.kind == BlockKind::Postings)
            .unwrap()
            .entry_count += 1;
        assert!(invalid_manifest.validate().is_err());
        fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn statistics_scan_reads_each_matching_block_once_and_obeys_query_budget() {
        let root = projection_root("statistics-block-budget");
        let _ = fs::remove_dir_all(&root);
        fs::create_dir_all(&root).unwrap();
        let analyzer = SearchAnalyzerLexicon::default();
        let config = LexicalProjectionConfig {
            target_block_bytes: NonZeroU64::new(1024).unwrap(),
            max_block_bytes: NonZeroU64::new(2048).unwrap(),
            ..LexicalProjectionConfig::default()
        };
        let documents = [
            document("a", "Graph storage", "database"),
            document("b", "Storage", "memory"),
        ];
        let mut reader = LexicalProjectionWriter::new(config)
            .write(&root, 1, None, 11, 13, documents.iter(), &analyzer)
            .unwrap();
        let terms = BTreeSet::from(["graph".to_string(), "storage".to_string()]);
        let statistics = reader
            .query_statistics(&terms, config.max_term_bytes)
            .unwrap();
        let expected_bytes = reader
            .manifest
            .blocks
            .iter()
            .filter(|block| {
                block.kind == BlockKind::Postings
                    && terms.iter().any(|term| {
                        term.as_str() >= block.min_key.as_str()
                            && term.as_str() <= block.max_key.as_str()
                    })
            })
            .map(|block| block.length)
            .sum::<u64>();
        assert!(expected_bytes > 1);
        assert_eq!(statistics.document_frequency("graph"), 1);
        assert_eq!(statistics.document_frequency("storage"), 2);
        assert_eq!(statistics.bytes_read(), expected_bytes);

        Arc::get_mut(&mut reader).unwrap().config.query_memory_bytes =
            NonZeroU64::new(expected_bytes - 1).unwrap();
        assert!(reader
            .query_statistics(&terms, config.max_term_bytes)
            .unwrap_err()
            .to_string()
            .contains("query statistics require"));
        fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn filtered_scores_read_document_blocks_for_exact_lengths() {
        let root = projection_root("filtered-manifest-corpus");
        let _ = fs::remove_dir_all(&root);
        fs::create_dir_all(&root).unwrap();
        let analyzer = SearchAnalyzerLexicon::default();
        let documents = BTreeMap::from([
            ("a".to_string(), document("a", "Graph Graph", "storage")),
            (
                "b".to_string(),
                document("b", "Graph", "embedding index with several tokens"),
            ),
        ]);
        let reader = LexicalProjectionWriter::new(LexicalProjectionConfig::default())
            .write(&root, 1, None, 11, 13, documents.values(), &analyzer)
            .unwrap();
        let terms = BTreeSet::from(["graph".to_string()]);

        let allowed_calls = std::cell::Cell::new(0usize);
        let report = reader
            .score(&terms, &LexicalMiniDelta::default(), None, |id| {
                allowed_calls.set(allowed_calls.get().saturating_add(1));
                Ok(id == "a")
            })
            .unwrap();

        let corpus = super::super::TextCorpusStats::from_documents(documents.values(), &analyzer);
        let expected = super::super::bm25_score(&terms, &documents["a"], &corpus, &analyzer);
        assert_eq!(report.scores, BTreeMap::from([("a".to_string(), expected)]));
        assert_eq!(allowed_calls.get(), 2);
        assert!(report.document_bytes_read > 0);
        assert_eq!(
            report.bytes_read,
            term_posting_bytes(&reader, "graph").saturating_mul(2) + report.document_bytes_read
        );
        fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn delta_scores_read_document_blocks_for_exact_lengths() {
        let root = projection_root("delta-postings-only");
        let _ = fs::remove_dir_all(&root);
        fs::create_dir_all(&root).unwrap();
        let analyzer = SearchAnalyzerLexicon::default();
        let documents = BTreeMap::from([
            ("a".to_string(), document("a", "Graph", "storage")),
            ("b".to_string(), document("b", "Vector", "embedding")),
        ]);
        let config = LexicalProjectionConfig::default();
        let reader = LexicalProjectionWriter::new(config)
            .write(&root, 1, None, 11, 13, documents.values(), &analyzer)
            .unwrap();
        let mut delta = Arc::new(LexicalMiniDelta::default());
        delta
            .upsert(&document("c", "Graph", "query"), None, &analyzer, config)
            .unwrap();
        let terms = BTreeSet::from(["graph".to_string()]);

        let report = reader.score(&terms, &delta, None, |_| Ok(true)).unwrap();

        assert_eq!(report.scores.keys().collect::<Vec<_>>(), vec!["a", "c"]);
        assert!(report.document_bytes_read > 0);
        assert_eq!(
            report.bytes_read,
            term_posting_bytes(&reader, "graph").saturating_mul(2) + report.document_bytes_read
        );
        fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn mini_delta_recomputes_persisted_document_frequency_from_fst_blocks() {
        let root = projection_root("delta-term-statistics");
        let _ = fs::remove_dir_all(&root);
        fs::create_dir_all(&root).unwrap();
        let analyzer = SearchAnalyzerLexicon::default();
        let documents = BTreeMap::from([
            ("a".to_string(), document("a", "Graph Graph", "storage")),
            ("b".to_string(), document("b", "Graph", "memory")),
            ("c".to_string(), document("c", "Vector", "embedding")),
        ]);
        let config = LexicalProjectionConfig::default();
        let reader = LexicalProjectionWriter::new(config)
            .write(&root, 1, None, 11, 13, documents.values(), &analyzer)
            .unwrap();
        let first_update = document("a", "Graph", "updated");
        let final_update = document("a", "Vector", "updated");
        let inserted = document("d", "Graph", "query");
        let mut delta = Arc::new(LexicalMiniDelta::default());
        delta
            .upsert(&first_update, Some(&documents["a"]), &analyzer, config)
            .unwrap();
        delta
            .upsert(&final_update, Some(&first_update), &analyzer, config)
            .unwrap();
        assert!(delta
            .delete("b", Some(&documents["b"]), &analyzer, config)
            .unwrap());
        delta.upsert(&inserted, None, &analyzer, config).unwrap();
        let terms = BTreeSet::from(["graph".to_string()]);

        let report = reader.score(&terms, &delta, None, |_| Ok(true)).unwrap();

        let current_documents = [&final_update, &documents["c"], &inserted];
        let corpus =
            super::super::TextCorpusStats::from_documents(current_documents.into_iter(), &analyzer);
        let expected = super::super::bm25_score(&terms, &inserted, &corpus, &analyzer);
        assert_eq!(report.scores, BTreeMap::from([("d".to_string(), expected)]));
        assert!(report.document_bytes_read > 0);
        assert_eq!(
            report.bytes_read,
            term_posting_bytes(&reader, "graph").saturating_mul(2) + report.document_bytes_read
        );
        fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn empty_projection_uses_delta_normalization_corpus() {
        let root = projection_root("empty-base-delta");
        let _ = fs::remove_dir_all(&root);
        fs::create_dir_all(&root).unwrap();
        let analyzer = SearchAnalyzerLexicon::default();
        let documents = BTreeMap::<String, SearchDocument>::new();
        let config = LexicalProjectionConfig::default();
        let reader = LexicalProjectionWriter::new(config)
            .write(&root, 1, None, 11, 13, documents.values(), &analyzer)
            .unwrap();
        let mut delta = Arc::new(LexicalMiniDelta::default());
        delta
            .upsert(&document("a", "Graph", "query"), None, &analyzer, config)
            .unwrap();

        let report = reader
            .score(&BTreeSet::from(["graph".to_string()]), &delta, None, |_| {
                Ok(true)
            })
            .unwrap();

        assert!(report.scores["a"].is_finite());
        assert!(report.scores["a"] > 0.0);
        assert_eq!(report.bytes_read, 0);
        fs::remove_dir_all(root).unwrap();
    }

    fn pruning_config(pruning_min_postings: u64) -> LexicalProjectionConfig {
        LexicalProjectionConfig {
            target_block_bytes: NonZeroU64::new(256).unwrap(),
            max_block_bytes: NonZeroU64::new(512).unwrap(),
            pruning_min_postings,
            ..LexicalProjectionConfig::default()
        }
    }

    fn pruning_corpus_documents() -> Vec<SearchDocument> {
        (0..512u32)
            .map(|index| {
                let mut content = String::new();
                for _ in 0..(index % 9 + 1) {
                    content.push_str("storage ");
                }
                // The high-idf term is sparse and spread out, and it fills the
                // retained window by itself, so the floor stays far above the
                // frequent low-idf term's block bounds and the cursors skip
                // whole blocks between the sparse hits.
                if index % 64 == 0 {
                    content.push_str("rare ");
                }
                if index % 3 == 0 {
                    content.push_str("graph ");
                }
                document(&format!("doc-{index:04}"), "title", &content)
            })
            .collect()
    }

    fn pruning_corpus_reader(
        root: &Path,
        config: LexicalProjectionConfig,
    ) -> std::sync::Arc<LexicalProjectionReader> {
        let analyzer = SearchAnalyzerLexicon::default();
        let documents = pruning_corpus_documents();
        LexicalProjectionWriter::new(config)
            .write(root, 1, Some(7), 11, 13, documents.iter(), &analyzer)
            .unwrap()
    }

    #[test]
    #[ignore = "developer measurement: builds a large doclist to compare pruned and exhaustive passes"]
    fn block_max_pruning_measurement_on_a_large_doclist() {
        let root = projection_root("block-max-pruning-measurement");
        let _ = fs::remove_dir_all(&root);
        fs::create_dir_all(&root).unwrap();
        let analyzer = SearchAnalyzerLexicon::default();
        let documents: Vec<SearchDocument> = (0..16_384u32)
            .map(|index| {
                let mut content = String::new();
                for _ in 0..(index % 9 + 1) {
                    content.push_str("storage ");
                }
                if index % 256 == 0 {
                    content.push_str("rare ");
                }
                document(&format!("doc-{index:05}"), "title", &content)
            })
            .collect();
        let config = pruning_config(BLOCK_MAX_PRUNING_MIN_POSTINGS);
        let _ = LexicalProjectionWriter::new(config)
            .write(&root, 1, Some(7), 11, 13, documents.iter(), &analyzer)
            .unwrap();
        let terms = BTreeSet::from(["rare".to_string(), "storage".to_string()]);
        let max_term_bytes = config.max_term_bytes;

        let reader = LexicalProjectionReader::load(&root, Some(7), 11, 13, config)
            .unwrap()
            .unwrap();
        let statistics =
            LexicalCorpusStatistics::aggregate([reader.as_ref()], &terms, max_term_bytes).unwrap();
        let started = std::time::Instant::now();
        let baseline = reader
            .score_with_global_statistics_and_pruning(
                &terms,
                max_term_bytes,
                Some(10),
                &statistics,
                false,
                |_| Ok(true),
            )
            .unwrap();
        let exhaustive_millis = started.elapsed().as_millis();

        let started = std::time::Instant::now();
        let pruned = reader
            .score_with_global_statistics_and_pruning(
                &terms,
                max_term_bytes,
                Some(10),
                &statistics,
                true,
                |_| Ok(true),
            )
            .unwrap();
        let pruned_millis = started.elapsed().as_millis();

        println!(
            "exhaustive: postings={} bytes={} millis={exhaustive_millis}",
            baseline.postings_visited, baseline.bytes_read
        );
        println!(
            "pruned: postings={} bytes={} blocks_skipped={} millis={pruned_millis}",
            pruned.postings_visited, pruned.bytes_read, pruned.blocks_skipped
        );
        assert_eq!(pruned.scores, baseline.scores);
        assert!(pruned.blocks_skipped > 0);
        assert!(pruned.postings_visited < baseline.postings_visited);
        assert!(pruned.bytes_read < baseline.bytes_read);
        fs::remove_dir_all(root).unwrap();
    }

    #[test]
    #[ignore = "developer measurement: builds a corpus-shaped CJK long doclist"]
    fn block_max_pruning_cjk_measurement_on_long_doclist() {
        let root = projection_root("block-max-pruning-cjk-measurement");
        let _ = fs::remove_dir_all(&root);
        fs::create_dir_all(&root).unwrap();
        let analyzer = SearchAnalyzerLexicon::default();
        let document_count = std::env::var("HAWDB_BLOCK_MAX_CJK_DOCUMENTS")
            .ok()
            .and_then(|value| value.parse::<u32>().ok())
            .unwrap_or(100_000);
        assert!(document_count >= 512);
        let documents: Vec<SearchDocument> = (0..document_count)
            .map(|index| {
                let mut content = "数据库检索 ".repeat((index % 3 + 1) as usize);
                if index % 512 == 0 {
                    content.push_str("稀有查询 ");
                }
                document(&format!("cjk-{index:06}"), "标题", &content)
            })
            .collect();
        let mut config = pruning_config(BLOCK_MAX_PRUNING_MIN_POSTINGS);
        config.max_manifest_bytes = NonZeroU64::new(
            std::env::var("HAWDB_BLOCK_MAX_CJK_MANIFEST_BYTES")
                .ok()
                .and_then(|value| value.parse::<u64>().ok())
                .unwrap_or(1024 * 1024 * 1024),
        )
        .expect("CJK manifest budget must be positive");
        let _ = LexicalProjectionWriter::new(config)
            .write(&root, 1, Some(7), 11, 13, documents.iter(), &analyzer)
            .unwrap();
        let terms = BTreeSet::from(["数据库".to_string(), "稀有".to_string()]);
        let max_term_bytes = config.max_term_bytes;
        let reader = LexicalProjectionReader::load(&root, Some(7), 11, 13, config)
            .unwrap()
            .unwrap();
        let statistics =
            LexicalCorpusStatistics::aggregate([reader.as_ref()], &terms, max_term_bytes).unwrap();
        let started = std::time::Instant::now();
        let exhaustive = reader
            .score_with_global_statistics_and_pruning(
                &terms,
                max_term_bytes,
                Some(10),
                &statistics,
                false,
                |_| Ok(true),
            )
            .unwrap();
        let exhaustive_millis = started.elapsed().as_millis();
        let started = std::time::Instant::now();
        let pruned = reader
            .score_with_global_statistics_and_pruning(
                &terms,
                max_term_bytes,
                Some(10),
                &statistics,
                true,
                |_| Ok(true),
            )
            .unwrap();
        let pruned_millis = started.elapsed().as_millis();
        println!(
            "cjk_exhaustive: documents={document_count} postings={} bytes={} millis={exhaustive_millis}",
            exhaustive.postings_visited, exhaustive.bytes_read
        );
        println!(
            "cjk_pruned: documents={document_count} postings={} bytes={} blocks_skipped={} millis={pruned_millis}",
            pruned.postings_visited, pruned.bytes_read, pruned.blocks_skipped
        );
        assert_eq!(pruned.scores, exhaustive.scores);
        assert!(pruned.blocks_skipped > 0);
        assert!(pruned.postings_visited < exhaustive.postings_visited);
        assert!(pruned.bytes_read < exhaustive.bytes_read);
        fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn term_block_bounds_match_decoded_postings() {
        let root = projection_root("block-max-bounds");
        let _ = fs::remove_dir_all(&root);
        fs::create_dir_all(&root).unwrap();
        let config = pruning_config(u64::MAX);
        let reader = pruning_corpus_reader(&root, config);

        let mut checked = 0;
        for term in ["storage", "rare", "graph"] {
            for block in reader.posting_blocks(term) {
                let bytes = reader.read_block(block).unwrap();
                let bounds = term_block_bounds(&bytes, reader.manifest.generation, block, term)
                    .unwrap()
                    .expect("the block covers the term");
                let mut last = 0u64;
                let mut max_tf = 0u32;
                decode_posting_block_for_term(
                    &bytes,
                    reader.manifest.generation,
                    block,
                    term,
                    |entry| {
                        last = last.max(entry.ordinal);
                        max_tf = max_tf.max(entry.tf);
                        Ok(())
                    },
                )
                .unwrap();
                assert_eq!(bounds.last, last, "{term} block last ordinal");
                assert_eq!(bounds.max_tf, max_tf, "{term} block maximum frequency");
                checked += 1;
            }
        }
        assert!(checked > 0);
        fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn block_max_pruning_returns_the_exhaustive_retained_window() {
        let root = projection_root("block-max-pruning-differential");
        let _ = fs::remove_dir_all(&root);
        fs::create_dir_all(&root).unwrap();
        let config = pruning_config(u64::MAX);
        let _ = pruning_corpus_reader(&root, config);
        let terms = BTreeSet::from(["rare".to_string(), "storage".to_string()]);
        let max_term_bytes = config.max_term_bytes;

        let exhaustive = LexicalProjectionReader::load(&root, Some(7), 11, 13, config)
            .unwrap()
            .unwrap();
        let statistics =
            LexicalCorpusStatistics::aggregate([exhaustive.as_ref()], &terms, max_term_bytes)
                .unwrap();
        let baseline = exhaustive
            .score_with_global_statistics_and_pruning(
                &terms,
                max_term_bytes,
                Some(4),
                &statistics,
                false,
                |_| Ok(true),
            )
            .unwrap();

        let pruned = LexicalProjectionReader::load(&root, Some(7), 11, 13, pruning_config(4))
            .unwrap()
            .unwrap();
        let report = pruned
            .score_with_global_statistics_and_pruning(
                &terms,
                max_term_bytes,
                Some(4),
                &statistics,
                true,
                |_| Ok(true),
            )
            .unwrap();

        assert_eq!(report.scores, baseline.scores);
        assert!(
            report.blocks_skipped > 0,
            "a dominant low-idf term must let pruning skip blocks"
        );
        assert!(report.postings_visited < baseline.postings_visited);
        // Skipped documents are not visited, so the matching tally is a lower
        // bound. Callers that report it as a total keep pruning disabled.
        assert!(report.matching_document_count < baseline.matching_document_count);

        let filtered = pruned
            .score_with_global_statistics_and_pruning(
                &terms,
                max_term_bytes,
                Some(4),
                &statistics,
                true,
                |id| Ok(!id.ends_with("00")),
            )
            .unwrap();
        let filtered_baseline = exhaustive
            .score_with_global_statistics_and_pruning(
                &terms,
                max_term_bytes,
                Some(4),
                &statistics,
                false,
                |id| Ok(!id.ends_with("00")),
            )
            .unwrap();
        assert_eq!(filtered.scores, filtered_baseline.scores);
        fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn block_max_pruning_with_retractions_matches_rebuilt_live_corpus() {
        let root = projection_root("block-max-retractions");
        let rebuilt_root = projection_root("block-max-retractions-rebuilt");
        fs::create_dir_all(&root).unwrap();
        fs::create_dir_all(&rebuilt_root).unwrap();
        let config = pruning_config(4);
        let analyzer = SearchAnalyzerLexicon::default();
        let documents = pruning_corpus_documents();
        let physical = LexicalProjectionWriter::new(config)
            .write(&root, 1, Some(7), 11, 13, documents.iter(), &analyzer)
            .unwrap();
        // Remove both a high-scoring rare hit and many common-term postings;
        // physical block bounds survive while live DF and average length change.
        let removed = |index: usize| index == 0 || index % 5 == 1;
        let hidden: BTreeSet<_> = documents
            .iter()
            .enumerate()
            .filter(|(index, _)| removed(*index))
            .map(|(_, document)| document.id.as_str())
            .collect();
        let retractions: Vec<_> = documents
            .iter()
            .filter(|document| hidden.contains(document.id.as_str()))
            .map(|document| physical.document_retraction(document, &analyzer).unwrap())
            .collect();
        let rebuilt = LexicalProjectionWriter::new(config)
            .write(
                &rebuilt_root,
                1,
                Some(7),
                11,
                13,
                documents
                    .iter()
                    .filter(|document| !hidden.contains(document.id.as_str())),
                &analyzer,
            )
            .unwrap();
        let terms = BTreeSet::from(["rare".to_string(), "storage".to_string()]);
        let mut statistics =
            LexicalCorpusStatistics::aggregate([physical.as_ref()], &terms, config.max_term_bytes)
                .unwrap();
        statistics
            .retract_documents(
                retractions
                    .iter()
                    .map(|(length, terms)| (*length, terms.as_slice())),
            )
            .unwrap();
        let live_statistics =
            LexicalCorpusStatistics::aggregate([rebuilt.as_ref()], &terms, config.max_term_bytes)
                .unwrap();
        assert_eq!(statistics.document_count, live_statistics.document_count);
        assert_eq!(
            statistics.total_document_len,
            live_statistics.total_document_len
        );
        assert_eq!(
            statistics.document_frequencies,
            live_statistics.document_frequencies
        );
        let pruned = physical
            .score_with_global_statistics_and_pruning(
                &terms,
                config.max_term_bytes,
                Some(4),
                &statistics,
                true,
                |id| Ok(!hidden.contains(id)),
            )
            .unwrap();
        let exhaustive = rebuilt
            .score_with_global_statistics_and_pruning(
                &terms,
                config.max_term_bytes,
                Some(4),
                &live_statistics,
                false,
                |_| Ok(true),
            )
            .unwrap();
        assert_eq!(pruned.scores, exhaustive.scores);
        assert!(pruned.blocks_skipped > 0, "fixture must exercise pruning");
        assert!(pruned.scores.keys().all(|id| !hidden.contains(id.as_str())));
        drop(physical);
        drop(rebuilt);
        fs::remove_dir_all(root).unwrap();
        fs::remove_dir_all(rebuilt_root).unwrap();
    }

    fn assert_late_frequency_pruning(sparse_term: bool) {
        let root = projection_root(if sparse_term {
            "block-max-pivot-boundary"
        } else {
            "block-max-later-frequency"
        });
        fs::create_dir_all(&root).unwrap();
        let config = pruning_config(4);
        let analyzer = SearchAnalyzerLexicon::default();
        let documents = (0..4096)
            .map(|index| {
                let frequency = match index {
                    0 | 1 => 20,
                    4094 => 40,
                    _ => 1,
                };
                let mut content = format!("{}{}", "graph ".repeat(64), "rare ".repeat(frequency));
                if sparse_term && index == 4095 {
                    content.push_str("beta ");
                }
                document(&format!("doc-{index:04}"), "title", &content)
            })
            .collect::<Vec<_>>();
        let reader = LexicalProjectionWriter::new(config)
            .write(&root, 1, Some(7), 11, 13, documents.iter(), &analyzer)
            .unwrap();
        assert!(reader.posting_blocks("rare").count() >= 3);
        let mut terms = BTreeSet::from(["rare".to_string()]);
        if sparse_term {
            terms.insert("beta".to_string());
        }
        let rank_window = if sparse_term { 2 } else { 1 };
        let statistics =
            LexicalCorpusStatistics::aggregate([reader.as_ref()], &terms, config.max_term_bytes)
                .unwrap();
        let exhaustive = reader
            .score_with_global_statistics_and_pruning(
                &terms,
                config.max_term_bytes,
                Some(rank_window),
                &statistics,
                false,
                |_| Ok(true),
            )
            .unwrap();
        assert_eq!(exhaustive.scores.len(), rank_window);
        assert!(exhaustive.scores.contains_key("doc-4094"));
        if sparse_term {
            assert!(exhaustive.scores.contains_key("doc-4095"));
        }
        let pruned = reader
            .score_with_global_statistics_and_pruning(
                &terms,
                config.max_term_bytes,
                Some(rank_window),
                &statistics,
                true,
                |_| Ok(true),
            )
            .unwrap();
        assert_eq!(pruned.scores, exhaustive.scores);
        drop(reader);
        fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn block_max_pruning_keeps_higher_frequency_hits_in_later_blocks() {
        assert_late_frequency_pruning(false);
    }

    #[test]
    fn block_max_pruning_limits_pivots_to_current_block_boundaries() {
        assert_late_frequency_pruning(true);
    }

    #[test]
    fn short_doclists_fall_back_to_exhaustive_scoring() {
        let root = projection_root("block-max-pruning-fallback");
        let _ = fs::remove_dir_all(&root);
        fs::create_dir_all(&root).unwrap();
        let config = pruning_config(BLOCK_MAX_PRUNING_MIN_POSTINGS);
        let _ = pruning_corpus_reader(&root, config);
        let terms = BTreeSet::from(["rare".to_string(), "storage".to_string()]);
        let max_term_bytes = config.max_term_bytes;

        let reader = LexicalProjectionReader::load(&root, Some(7), 11, 13, config)
            .unwrap()
            .unwrap();
        let statistics =
            LexicalCorpusStatistics::aggregate([reader.as_ref()], &terms, max_term_bytes).unwrap();
        let report = reader
            .score_with_global_statistics_and_pruning(
                &terms,
                max_term_bytes,
                Some(4),
                &statistics,
                true,
                |_| Ok(true),
            )
            .unwrap();
        let baseline = reader
            .score_with_global_statistics_and_pruning(
                &terms,
                max_term_bytes,
                Some(4),
                &statistics,
                false,
                |_| Ok(true),
            )
            .unwrap();

        assert_eq!(report.blocks_skipped, 0);
        assert_eq!(report.scores, baseline.scores);
        assert_eq!(report.postings_visited, baseline.postings_visited);
        assert_eq!(
            report.matching_document_count,
            baseline.matching_document_count
        );
        fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn overlay_document_terms_counts_new_and_repeated_terms() {
        let mut stats = LexicalCorpusStatistics::default();
        let query_terms: BTreeSet<String> = ["alpha", "beta", "gamma"]
            .into_iter()
            .map(str::to_string)
            .collect();
        let doc1: BTreeMap<String, u32> = [("alpha".to_string(), 2), ("beta".to_string(), 1)]
            .into_iter()
            .collect();
        let doc2: BTreeMap<String, u32> = [("alpha".to_string(), 3), ("gamma".to_string(), 4)]
            .into_iter()
            .collect();

        stats
            .add_overlay_document_terms(3, &query_terms, &doc1)
            .unwrap();
        stats
            .add_overlay_document_terms(7, &query_terms, &doc2)
            .unwrap();

        assert_eq!(stats.document_count(), 2);
        assert_eq!(stats.total_document_len, 10);
        assert_eq!(stats.document_frequency("alpha"), 2);
        assert_eq!(stats.document_frequency("beta"), 1);
        assert_eq!(stats.document_frequency("gamma"), 1);
        assert_eq!(stats.document_frequency("missing"), 0);
    }
}
