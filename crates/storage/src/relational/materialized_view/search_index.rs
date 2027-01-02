// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

//! Engine-owned BM25 postings over one TEXT column of a RowPage table.
//!
//! A search index is a synchronously maintained derived relation: its
//! compact posting blocks, per-document lengths and corpus statistics are
//! ordinary rows of a hidden RowPage table that the base transaction writes
//! before it commits (layout in `layout`).
//! WAL replay re-derives them from the same deterministic analyzer, so there is
//! no separately acknowledged projection, watermark or catch-up job.

use super::*;

mod layout;
pub(crate) use layout::{
    bounds_key as search_index_bounds_key, bounds_upper_key as search_index_bounds_upper_key,
    decode_document_ordinal as decode_search_document_ordinal,
    document_key as search_index_document_key, filter_bounds_key as search_index_filter_bounds_key,
    filter_bounds_upper_key as search_index_filter_bounds_upper_key,
    filter_sealed_block_key as search_index_filter_sealed_block_key,
    sealed_block_key as search_index_sealed_block_key,
};
use layout::{
    decode_document_ordinal, document_key, posting_bounds_key, posting_dictionary_key,
    posting_sealed_block_key, posting_sealed_block_range, put_varint, KIND_BOUNDS, KIND_FILTER,
    KIND_FILTER_BOUNDS, KIND_TERM, MIN_BLOCK_POSTINGS,
};
pub use layout::{
    decode_search_sealed_block, decode_search_sealed_block_header, encode_search_index_filter_key,
    encode_search_index_filter_key_into, search_index_backfill_key,
    search_index_block_bounds_range, search_index_block_fence, search_index_dictionary_key,
    search_index_filter_block_bounds_range, search_index_filter_dictionary_key,
    search_index_filter_key_encoded_len, search_index_filter_sealed_block_window,
    search_index_length_block_key, search_index_length_block_range,
    search_index_length_block_start, search_index_sealed_block_after_range,
    search_index_sealed_block_range, search_index_sealed_block_window, search_index_statistics_key,
    SearchBlockBounds, SearchDocumentEntry, SearchIndexBackfillCursor, SearchIndexStatistics,
    SearchLengthBlock, SearchPosting, SearchPostingBlockHeader, SearchTermDictionary,
    SEARCH_INDEX_BLOCK_POSTINGS, SEARCH_INDEX_LENGTH_BLOCK_DOCUMENTS,
    SEARCH_INDEX_MAX_BLOCK_POSTINGS, SEARCH_INDEX_TAIL_POSTINGS,
};

/// Every row of a search index relation is `(kind, name, slot) -> data`; see
/// `layout` for the row kinds and their encodings.
pub const SEARCH_INDEX_KIND_COLUMN: &str = "__hawdb_search_kind";
pub const SEARCH_INDEX_NAME_COLUMN: &str = "__hawdb_search_name";
pub const SEARCH_INDEX_SLOT_COLUMN: &str = "__hawdb_search_slot";
pub const SEARCH_INDEX_DATA_COLUMN: &str = "__hawdb_search_data";
/// Number of physical columns in a search index relation.
pub const SEARCH_INDEX_COLUMN_COUNT: usize = 4;
/// The physical layout recorded with every complete search index definition
/// without filter columns. Readers refuse any unknown layout as an unsupported
/// format.
pub(crate) const SEARCH_INDEX_LAYOUT_TAG: u8 = 3;
/// The physical layout recorded when a complete search index declares `INCLUDE`
/// filter columns (appending the filter column name list in schema encoding and
/// maintaining `KIND_FILTER` / `KIND_FILTER_BOUNDS` ordinal postings).
pub(crate) const SEARCH_INDEX_FILTERED_LAYOUT_TAG: u8 = 4;
/// Physical layout recorded while a deferred chunked backfill without `INCLUDE`
/// filter columns has not yet reached completion. Older readers that do not
/// understand the `KIND_BACKFILL` cursor refuse this layout rather than serving
/// partial postings after a checkpoint retires the backfill WAL. Flipped
/// atomically back to [`SEARCH_INDEX_LAYOUT_TAG`] when the final backfill chunk
/// completes.
pub(crate) const SEARCH_INDEX_PENDING_BACKFILL_LAYOUT_TAG: u8 = 5;
/// Physical layout recorded while a deferred chunked backfill with `INCLUDE`
/// filter columns has not yet reached completion (appending the non-empty
/// filter column name list in schema encoding). Flipped atomically back to
/// [`SEARCH_INDEX_FILTERED_LAYOUT_TAG`] when the final backfill chunk completes.
pub(crate) const SEARCH_INDEX_FILTERED_PENDING_BACKFILL_LAYOUT_TAG: u8 = 6;
/// Maximum number of `INCLUDE` filter columns on one search index.
pub const SEARCH_INDEX_MAX_FILTER_COLUMNS: usize = 8;
/// Tokens longer than this many bytes are not indexed (encoded blobs, hashes).
pub const SEARCH_INDEX_MAX_TOKEN_BYTES: usize = hawdb_core::text_analysis::MAX_TOKEN_BYTES;

/// The deterministic text analysis bound into a persistent definition. A new
/// analysis is a new variant; an existing one never changes its output.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum SearchIndexAnalyzer {
    /// Lowercased Unicode letter/digit words, with full-width ASCII folded to
    /// ASCII; Han, Kana and Hangul runs indexed as character unigrams and
    /// overlapping bigrams.
    CjkNgram,
    /// Universal Unicode diacritic and ligature folding with NFD combining-mark
    /// word continuation, full-width ASCII folding, and Han/Kana/Hangul
    /// unigrams and overlapping bigrams.
    UnicodeFold,
    /// English Porter2 Snowball stemming with NFC/ligature preprocessing,
    /// universal post-folding, and Han/Kana/Hangul unigrams/bigrams.
    English,
    /// German Snowball stemming (includes `ß -> ss` and `ae`/`oe`/`ue`
    /// umlaut equivalence outside `qu`), NFC/ligature preprocessing, universal
    /// post-folding, and Han/Kana/Hangul unigrams/bigrams.
    German,
    /// French Snowball stemming with NFC/ligature preprocessing, universal
    /// post-folding, and Han/Kana/Hangul unigrams/bigrams.
    French,
    /// Spanish Snowball stemming with NFC/ligature preprocessing, universal
    /// post-folding, and Han/Kana/Hangul unigrams/bigrams.
    Spanish,
    /// Italian Snowball stemming with NFC/ligature preprocessing, universal
    /// post-folding, and Han/Kana/Hangul unigrams/bigrams.
    Italian,
    /// Portuguese Snowball stemming with NFC/ligature preprocessing, universal
    /// post-folding, and Han/Kana/Hangul unigrams/bigrams.
    Portuguese,
    /// Dutch (Porter) Snowball stemming with NFC/ligature preprocessing,
    /// universal post-folding, and Han/Kana/Hangul unigrams/bigrams.
    Dutch,
    /// Swedish Snowball stemming with NFC/ligature preprocessing, universal
    /// post-folding, and Han/Kana/Hangul unigrams/bigrams.
    Swedish,
    /// German Snowball stemming with opt-in deterministic compound splitting.
    GermanCompound,
    /// Dutch Snowball stemming with opt-in deterministic compound splitting.
    DutchCompound,
    /// Swedish Snowball stemming with opt-in deterministic compound splitting.
    SwedishCompound,
    /// Deterministic Chinese analyzer (Mandarin + Cantonese): CJK compatibility
    /// canonicalization, Traditional-to-Simplified Han folding, unigrams and
    /// overlapping bigrams, and universal Unicode folding for Latin/pinyin.
    Chinese,
    /// Deterministic Japanese analyzer: half-width Katakana normalization,
    /// NFD Kana dakuten/handakuten composition, script-run segmentation,
    /// Katakana prolonged-sound (`ー`) stemming, and unigrams/bigrams.
    Japanese,
    /// Deterministic Korean analyzer: Unicode Hangul Jamo NFC composition,
    /// batchim-aware trailing nominal particle stripping, Hangul
    /// unigrams/bigrams, and separate Hanja runs.
    Korean,
    /// Deterministic Malayalam analyzer: vowel-sign/virama/joiner-preserving
    /// tokenization, split-vowel and legacy chillu canonicalization, and
    /// suffix stripping with `-ം` sandhi restoration.
    Malayalam,
    /// Deterministic Tamil analyzer: vowel-sign/pulli/joiner-preserving
    /// tokenization, split-vowel and `ஶ்ரீ` canonicalization, and
    /// Snowball-inspired suffix stripping with sandhi restoration.
    Tamil,
    /// Deterministic Hindi (Devanagari) analyzer: vowel-sign/halant/nukta/
    /// joiner-preserving tokenization, nukta/chandrabindu/candra-vowel
    /// canonicalization, and Lucene-style suffix stripping.
    Hindi,
}

impl SearchIndexAnalyzer {
    pub const DEFAULT: Self = Self::CjkNgram;

    pub const fn from_language(language: SearchLanguage) -> Self {
        match language {
            SearchLanguage::English => Self::English,
            SearchLanguage::German => Self::German,
            SearchLanguage::French => Self::French,
            SearchLanguage::Spanish => Self::Spanish,
            SearchLanguage::Italian => Self::Italian,
            SearchLanguage::Portuguese => Self::Portuguese,
            SearchLanguage::Dutch => Self::Dutch,
            SearchLanguage::Swedish => Self::Swedish,
            SearchLanguage::Chinese => Self::Chinese,
            SearchLanguage::Japanese => Self::Japanese,
            SearchLanguage::Korean => Self::Korean,
            SearchLanguage::Malayalam => Self::Malayalam,
            SearchLanguage::Tamil => Self::Tamil,
            SearchLanguage::Hindi => Self::Hindi,
        }
    }

    pub const fn language(self) -> Option<SearchLanguage> {
        match self {
            Self::CjkNgram | Self::UnicodeFold => None,
            Self::English => Some(SearchLanguage::English),
            Self::German | Self::GermanCompound => Some(SearchLanguage::German),
            Self::French => Some(SearchLanguage::French),
            Self::Spanish => Some(SearchLanguage::Spanish),
            Self::Italian => Some(SearchLanguage::Italian),
            Self::Portuguese => Some(SearchLanguage::Portuguese),
            Self::Dutch | Self::DutchCompound => Some(SearchLanguage::Dutch),
            Self::Swedish | Self::SwedishCompound => Some(SearchLanguage::Swedish),
            Self::Chinese => Some(SearchLanguage::Chinese),
            Self::Japanese => Some(SearchLanguage::Japanese),
            Self::Korean => Some(SearchLanguage::Korean),
            Self::Malayalam => Some(SearchLanguage::Malayalam),
            Self::Tamil => Some(SearchLanguage::Tamil),
            Self::Hindi => Some(SearchLanguage::Hindi),
        }
    }

    pub const fn compound_splitting(self) -> bool {
        matches!(
            self,
            Self::GermanCompound | Self::DutchCompound | Self::SwedishCompound
        )
    }

    pub fn name(self) -> &'static str {
        match self {
            Self::CjkNgram => "cjk_ngram",
            Self::UnicodeFold => "unicode_fold",
            Self::GermanCompound => "german_compound",
            Self::DutchCompound => "dutch_compound",
            Self::SwedishCompound => "swedish_compound",
            _ => self.language().expect("language variant").as_str(),
        }
    }

    pub fn parse(name: &str) -> Option<Self> {
        if name.eq_ignore_ascii_case("cjk_ngram") {
            Some(Self::CjkNgram)
        } else if name.eq_ignore_ascii_case("unicode_fold") {
            Some(Self::UnicodeFold)
        } else if name.eq_ignore_ascii_case("german_compound") {
            Some(Self::GermanCompound)
        } else if name.eq_ignore_ascii_case("dutch_compound") {
            Some(Self::DutchCompound)
        } else if name.eq_ignore_ascii_case("swedish_compound") {
            Some(Self::SwedishCompound)
        } else {
            SearchLanguage::parse(name).map(Self::from_language)
        }
    }

    pub(crate) fn tag(self) -> u8 {
        match self {
            Self::CjkNgram => 1,
            Self::UnicodeFold => 2,
            Self::English => 3,
            Self::German => 4,
            Self::French => 5,
            Self::Spanish => 6,
            Self::Italian => 7,
            Self::Portuguese => 8,
            Self::Dutch => 9,
            Self::Swedish => 10,
            Self::GermanCompound => 11,
            Self::DutchCompound => 12,
            Self::SwedishCompound => 13,
            Self::Chinese => 14,
            Self::Japanese => 15,
            Self::Korean => 16,
            Self::Malayalam => 17,
            Self::Tamil => 18,
            Self::Hindi => 19,
        }
    }

    pub(crate) fn from_tag(tag: u8) -> Option<Self> {
        match tag {
            1 => Some(Self::CjkNgram),
            2 => Some(Self::UnicodeFold),
            3 => Some(Self::English),
            4 => Some(Self::German),
            5 => Some(Self::French),
            6 => Some(Self::Spanish),
            7 => Some(Self::Italian),
            8 => Some(Self::Portuguese),
            9 => Some(Self::Dutch),
            10 => Some(Self::Swedish),
            11 => Some(Self::GermanCompound),
            12 => Some(Self::DutchCompound),
            13 => Some(Self::SwedishCompound),
            14 => Some(Self::Chinese),
            15 => Some(Self::Japanese),
            16 => Some(Self::Korean),
            17 => Some(Self::Malayalam),
            18 => Some(Self::Tamil),
            19 => Some(Self::Hindi),
            _ => None,
        }
    }

    /// Index-side tokens in document order, with repetition. The count is
    /// the BM25 document length. Allocates every token; maintenance uses
    /// [`Self::document_terms`] instead.
    pub fn index_tokens(self, text: &str) -> Vec<String> {
        let mut tokens = Vec::new();
        let Ok(()) = self.visit_index_tokens::<std::convert::Infallible>(text, |token| {
            tokens.push(token.to_owned());
            Ok(())
        });
        tokens
    }

    /// Visits index-side tokens in document order, with repetition. Tokens
    /// borrow bounded scratch buffers, so analysis itself allocates nothing
    /// proportional to the text, and `visit` can stop it at any token.
    pub fn visit_index_tokens<E>(
        self,
        text: &str,
        mut visit: impl FnMut(&str) -> Result<(), E>,
    ) -> Result<(), E> {
        TokenScanner::new(self.language(), self == Self::UnicodeFold, false)
            .with_compound_splitting(self.compound_splitting())
            .scan(text, |_, token| visit(token))
    }

    /// One document's distinct index terms with their frequencies, and its
    /// length. `admit` is called with an estimate of the bytes each new
    /// distinct term will occupy before that term is allocated, and with 0
    /// every [`SEARCH_INDEX_ANALYSIS_CHECKPOINT_TOKENS`] tokens as a
    /// cancellation checkpoint; its first error stops the analysis. Repeated
    /// tokens allocate nothing.
    pub fn document_terms<E>(
        self,
        text: &str,
        mut admit: impl FnMut(usize) -> Result<(), E>,
    ) -> Result<(BTreeMap<String, u64>, u64), E> {
        let mut terms = BTreeMap::<String, u64>::new();
        let mut length = 0u64;
        self.visit_index_tokens(text, |token| {
            length += 1;
            if length.is_multiple_of(SEARCH_INDEX_ANALYSIS_CHECKPOINT_TOKENS) {
                admit(0)?;
            }
            match terms.get_mut(token) {
                Some(frequency) => *frequency += 1,
                None => {
                    admit(search_index_term_entry_bytes(token))?;
                    terms.insert(token.to_owned(), 1);
                }
            }
            Ok(())
        })?;
        Ok((terms, length))
    }

    /// Distinct query-side terms in ascending order. Multi-character
    /// ideographic runs use their bigrams, which are more selective than the
    /// unigrams also present in the index; a lone character uses its unigram.
    pub fn query_terms(self, text: &str) -> Vec<String> {
        let Ok(terms) = self.admitted_query_terms::<std::convert::Infallible>(text, |_| Ok(()));
        terms
    }

    /// [`Self::query_terms`], calling `admit` with each new distinct term's
    /// estimated bytes before allocating it.
    pub fn admitted_query_terms<E>(
        self,
        text: &str,
        mut admit: impl FnMut(usize) -> Result<(), E>,
    ) -> Result<Vec<String>, E> {
        let mut terms = BTreeSet::<String>::new();
        let mut insert = |term: &str| {
            if !terms.contains(term) {
                admit(search_index_term_entry_bytes(term))?;
                terms.insert(term.to_owned());
            }
            Ok(())
        };
        TokenScanner::new(self.language(), self == Self::UnicodeFold, true)
            .with_compound_splitting(self.compound_splitting())
            .scan(text, |_, token| insert(token))?;
        Ok(terms.into_iter().collect())
    }
}

/// The search-specific part of a derived relation definition.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SearchIndexSpec {
    pub column: String,
    pub analyzer: SearchIndexAnalyzer,
    /// Optional source columns indexed for in-index equality / `IN` / `IS NULL`
    /// pre-filtering during `Bm25IndexScan` (`CREATE SEARCH INDEX ... INCLUDE (...)`).
    pub filter_columns: Vec<String>,
    /// `true` while a deferred chunked backfill has not yet completed.
    pub backfill_pending: bool,
}

/// Whether `scalar_type` supports deterministic exact-equality pre-filtering in
/// a search index `INCLUDE` list.
pub fn is_supported_search_filter_type(scalar_type: RelationalScalarType) -> bool {
    matches!(
        scalar_type,
        RelationalScalarType::Boolean
            | RelationalScalarType::BigInt
            | RelationalScalarType::Decimal(_)
            | RelationalScalarType::Text
            | RelationalScalarType::Bytea
            | RelationalScalarType::Uuid
            | RelationalScalarType::Timestamp(_)
            | RelationalScalarType::TimestampTz(_)
    )
}

use hawdb_core::text_analysis::{SearchLanguage, TokenScanner};

/// Estimated resident bytes of one distinct analysis term in a B-tree map
/// or set: the term's bytes plus twice the entry (B-tree nodes other than
/// the root are at least half full) plus node headers.
pub fn search_index_term_entry_bytes(term: &str) -> usize {
    term.len()
        .saturating_add(2 * (std::mem::size_of::<String>() + std::mem::size_of::<u64>()))
        .saturating_add(16)
}

/// Tokens between analysis cancellation checkpoints.
pub const SEARCH_INDEX_ANALYSIS_CHECKPOINT_TOKENS: u64 = 4096;

pub(super) fn table_schema(
    name: String,
    definition: &MaterializedViewDefinition,
    spec: &SearchIndexSpec,
    source: &RelationalTableSchema,
) -> Result<RelationalTableSchema, RelationalError> {
    if !definition.columns.is_empty()
        || !definition.group_by.is_empty()
        || definition.filter.is_some()
    {
        return Err(RelationalError::Schema(
            "search index definitions have no projection, grouping or filter".into(),
        ));
    }
    let column = source_column(source, &spec.column)?;
    if column.scalar_type != RelationalScalarType::Text {
        return Err(RelationalError::Schema(format!(
            "search index column {} must be TEXT",
            spec.column
        )));
    }
    if spec.filter_columns.len() > SEARCH_INDEX_MAX_FILTER_COLUMNS {
        return Err(RelationalError::Schema(format!(
            "search index supports at most {SEARCH_INDEX_MAX_FILTER_COLUMNS} INCLUDE filter columns"
        )));
    }
    let mut seen_filters = BTreeSet::new();
    for filter_column in &spec.filter_columns {
        if filter_column == &spec.column {
            return Err(RelationalError::Schema(format!(
                "search index INCLUDE column {filter_column} cannot repeat the indexed text column"
            )));
        }
        if !seen_filters.insert(filter_column.as_str()) {
            return Err(RelationalError::Schema(format!(
                "duplicate search index INCLUDE column {filter_column}"
            )));
        }
        let col = source_column(source, filter_column)?;
        if !is_supported_search_filter_type(col.scalar_type) {
            return Err(RelationalError::Schema(format!(
                "search index INCLUDE column {filter_column} has unsupported filter type {:?}",
                col.scalar_type
            )));
        }
    }
    let internal = |name: &str, scalar_type| RelationalColumnSchema {
        name: name.into(),
        scalar_type,
        nullable: false,
        default: None,
    };
    let schema = RelationalTableSchema {
        name,
        columns: vec![
            internal(SEARCH_INDEX_KIND_COLUMN, RelationalScalarType::BigInt),
            internal(SEARCH_INDEX_NAME_COLUMN, RelationalScalarType::Bytea),
            internal(SEARCH_INDEX_SLOT_COLUMN, RelationalScalarType::BigInt),
            internal(SEARCH_INDEX_DATA_COLUMN, RelationalScalarType::Bytea),
        ],
        primary_key: vec![
            SEARCH_INDEX_KIND_COLUMN.into(),
            SEARCH_INDEX_NAME_COLUMN.into(),
            SEARCH_INDEX_SLOT_COLUMN.into(),
        ],
        unique_constraints: Vec::new(),
        foreign_keys: Vec::new(),
        indexes: Vec::new(),
        materialized_view: Some(Box::new(definition.clone())),
    };
    validate_table_schema(&schema)?;
    Ok(schema)
}

fn analyzed_document(
    spec: &SearchIndexSpec,
    source: &RelationalTableSchema,
    row: Option<&RelationalRow>,
    budget: &mut MaintenanceBudget<'_>,
) -> Result<(BTreeMap<String, u64>, u64), RelationalError> {
    let Some(row) = row else {
        return Ok((BTreeMap::new(), 0));
    };
    let text = match value(source, row, &spec.column) {
        RelationalValue::Null => return Ok((BTreeMap::new(), 0)),
        RelationalValue::Text(text) => text.as_str(),
        _ => {
            return Err(RelationalError::Corruption(
                "search index source value is not resident TEXT".into(),
            ))
        }
    };
    // Each distinct term is admitted against the transaction payload budget
    // before it is allocated, which bounds one document's analysis state;
    // a large ideographic value is refused before it expands into terms.
    spec.analyzer
        .document_terms(text, |bytes| budget.charge(0, bytes))
}

fn corruption(message: &str) -> RelationalError {
    RelationalError::Corruption(format!("search index {message}"))
}

pub(super) struct SearchMaintenance<'a, 'b> {
    pub previous: &'a RelationalState,
    pub next: &'a mut RelationalState,
    pub schema: &'a RelationalTableSchema,
    pub source: &'a RelationalTableSchema,
    pub spec: &'a SearchIndexSpec,
    pub rebuild: bool,
    pub view_keys: &'a mut BTreeSet<RelationalKey>,
    pub overflow_config: RelationalOverflowConfig,
    pub budget: &'a mut MaintenanceBudget<'b>,
}

/// Reads and writes rows of one search index relation inside the commit.
struct IndexRows<'a, 'b> {
    next: &'a mut RelationalState,
    schema: &'a RelationalTableSchema,
    view_keys: &'a mut BTreeSet<RelationalKey>,
    overflow_config: RelationalOverflowConfig,
    budget: &'a mut MaintenanceBudget<'b>,
}

impl IndexRows<'_, '_> {
    fn read(&mut self, key: &RelationalKey) -> Result<Option<Vec<u8>>, RelationalError> {
        let Some(row) = self.budget.read(self.next, &self.schema.name, key)? else {
            return Ok(None);
        };
        match row.values() {
            [_, _, _, RelationalValue::Bytea(data)] => Ok(Some(data.clone())),
            _ => Err(corruption("row has an invalid payload")),
        }
    }

    fn write(&mut self, key: RelationalKey, data: Option<Vec<u8>>) -> Result<(), RelationalError> {
        let row = data.map(|data| {
            let mut values = key.0.clone();
            values.push(RelationalValue::Bytea(data));
            RelationalRow::new(values)
        });
        write_output(
            self.next,
            self.schema,
            key,
            row,
            self.view_keys,
            self.overflow_config,
            self.budget,
        )
    }

    /// The fence of the first (`last == false`) or last sealed block key in
    /// `range`, located without hydrating any block.
    fn fence(
        &mut self,
        range: RelationalPrimaryKeyRange,
        last: bool,
    ) -> Result<Option<u64>, RelationalError> {
        self.budget.charge(1, 0)?;
        let key = {
            let rows = &self
                .next
                .segments
                .get(self.schema.name.as_str())
                .ok_or_else(|| corruption("relation is absent"))?
                .rows;
            let mut keys = rows.range(Some(range)).map(|(key, _)| key);
            if last { keys.next_back() } else { keys.next() }.cloned()
        };
        if let Some(key) = &key {
            self.budget.record_replay_access(&self.schema.name, key)?;
        }
        key.as_ref()
            .map(|key| search_index_block_fence(&key.0[2]))
            .transpose()
    }
}

/// One commit's change to one term's posting for one document.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum PostingChange {
    /// The document now contains the term `frequency` times and is `length`
    /// tokens long.
    Set { frequency: u64, length: u64 },
    /// The document no longer contains the term (or left the corpus).
    Remove,
    /// The posting is unchanged, but its document became shorter (`length`
    /// tokens), so the owning block's minimum length must not exceed it.
    Shorter { length: u64 },
}

/// Lowers a conservative minimum length, treating 0 on either side as absent.
fn lower(min_length: &mut u64, length: u64) {
    if length == 0 {
        return;
    }
    *min_length = if *min_length == 0 {
        length
    } else {
        (*min_length).min(length)
    };
}

/// Applies ordinal-sorted changes to an ordinal-sorted posting list, keeping
/// `frequency` (the term's document frequency) exact and `min_length` at most
/// the length of every document the list holds.
fn apply_changes(
    postings: &mut Vec<SearchPosting>,
    changes: &[(u64, PostingChange)],
    frequency: &mut u64,
    min_length: &mut u64,
) -> Result<(), RelationalError> {
    let mut merged = Vec::with_capacity(postings.len() + changes.len());
    let mut existing = std::mem::take(postings).into_iter().peekable();
    for &(ordinal, change) in changes {
        while let Some(posting) = existing.next_if(|posting| posting.ordinal < ordinal) {
            merged.push(posting);
        }
        let present = existing.next_if(|posting| posting.ordinal == ordinal);
        match change {
            PostingChange::Set {
                frequency: term_frequency,
                length,
            } => {
                if present.is_none() {
                    *frequency = frequency
                        .checked_add(1)
                        .ok_or_else(|| corruption("document frequency overflows"))?;
                }
                merged.push(SearchPosting {
                    ordinal,
                    frequency: term_frequency,
                });
                lower(min_length, length);
            }
            PostingChange::Remove if present.is_some() => {
                *frequency = frequency
                    .checked_sub(1)
                    .ok_or_else(|| corruption("document frequency is negative"))?;
            }
            PostingChange::Remove => return Err(corruption("posting to remove is missing")),
            PostingChange::Shorter { length } => {
                merged.push(present.ok_or_else(|| corruption("posting to bound is missing"))?);
                lower(min_length, length);
            }
        }
    }
    merged.extend(existing);
    *postings = merged;
    Ok(())
}

/// Identifies one posting list's key namespace inside the search index relation:
/// either a text term (`KIND_TERM` / `KIND_BOUNDS`) or an `INCLUDE` filter
/// `(column_index, value)` pair (`KIND_FILTER` / `KIND_FILTER_BOUNDS`).
#[derive(Clone, Copy)]
struct PostingSpace<'a> {
    data_kind: i64,
    bounds_kind: i64,
    name: &'a [u8],
}

impl<'a> PostingSpace<'a> {
    fn term(term: &'a str) -> Self {
        Self {
            data_kind: KIND_TERM,
            bounds_kind: KIND_BOUNDS,
            name: term.as_bytes(),
        }
    }

    fn filter(filter_key: &'a [u8]) -> Self {
        Self {
            data_kind: KIND_FILTER,
            bounds_kind: KIND_FILTER_BOUNDS,
            name: filter_key,
        }
    }

    fn dictionary_key(self) -> RelationalKey {
        posting_dictionary_key(self.data_kind, self.name)
    }

    fn sealed_block_key(self, fence: u64) -> RelationalKey {
        posting_sealed_block_key(self.data_kind, self.name, fence)
    }

    fn bounds_key(self, fence: u64) -> RelationalKey {
        posting_bounds_key(self.bounds_kind, self.name, fence)
    }

    fn sealed_block_range(
        self,
        lower: (u64, bool),
        upper: Option<(u64, bool)>,
    ) -> Result<RelationalPrimaryKeyRange, RelationalError> {
        posting_sealed_block_range(self.data_kind, self.name, lower, upper)
    }
}

/// A sealed block's postings with its bounds row, checked against each other.
fn read_block(
    index: &mut IndexRows<'_, '_>,
    space: PostingSpace<'_>,
    fence: u64,
) -> Result<(Vec<SearchPosting>, SearchBlockBounds), RelationalError> {
    let data = index
        .read(&space.sealed_block_key(fence))?
        .ok_or_else(|| corruption("sealed block is missing"))?;
    let mut postings = Vec::new();
    decode_search_sealed_block(fence, &data, &mut postings)?;
    let bounds = read_bounds(index, space, fence)?;
    if !bounds.describes(fence, &postings) {
        return Err(corruption("block bounds disagree with their block"));
    }
    Ok((postings, bounds))
}

fn read_bounds(
    index: &mut IndexRows<'_, '_>,
    space: PostingSpace<'_>,
    fence: u64,
) -> Result<SearchBlockBounds, RelationalError> {
    let data = index
        .read(&space.bounds_key(fence))?
        .ok_or_else(|| corruption("block bounds are missing"))?;
    SearchBlockBounds::decode(fence, &data)
}

/// Writes a sealed block and its bounds row: the exact count, last ordinal
/// and maximum frequency of `postings`, and `min_length` as the length bound.
fn write_block(
    index: &mut IndexRows<'_, '_>,
    space: PostingSpace<'_>,
    fence: u64,
    postings: &[SearchPosting],
    min_length: u64,
) -> Result<(), RelationalError> {
    if !postings.is_empty() && min_length == 0 {
        return Err(corruption("sealed block has no length bound"));
    }
    let bounds = SearchBlockBounds::of(fence, postings, min_length);
    index.write(
        space.sealed_block_key(fence),
        Some(layout::encode_sealed_block(fence, postings)),
    )?;
    index.write(space.bounds_key(fence), Some(bounds.encode(fence)))
}

fn delete_block(
    index: &mut IndexRows<'_, '_>,
    space: PostingSpace<'_>,
    fence: u64,
) -> Result<(), RelationalError> {
    index.write(space.sealed_block_key(fence), None)?;
    index.write(space.bounds_key(fence), None)
}

pub(super) fn collect_hydration_target(
    previous: &RelationalState,
    next: &RelationalState,
    schema: &RelationalTableSchema,
    source: &RelationalTableSchema,
    spec: &SearchIndexSpec,
    keys: &BTreeSet<RelationalKey>,
    budget: &mut MaintenanceBudget<'_>,
) -> Result<Option<SparseSearchIndexHydrationTarget>, RelationalError> {
    let mut new_document_count = 0u64;
    let mut added_per_term = BTreeMap::<String, usize>::new();
    let mut added_per_filter = BTreeMap::<Vec<u8>, usize>::new();
    let mut existing_documents = Vec::new();
    for key in keys {
        let old = budget.read(previous, &source.name, key)?;
        let new = budget.read(next, &source.name, key)?;
        let (old_terms, _) = analyzed_document(spec, source, old.as_deref(), budget)?;
        let (new_terms, _) = analyzed_document(spec, source, new.as_deref(), budget)?;
        let old_filters = if old_terms.is_empty() {
            Vec::new()
        } else {
            document_filter_keys(spec, source, old.as_deref(), budget)?
        };
        let new_filters = if new_terms.is_empty() {
            Vec::new()
        } else {
            document_filter_keys(spec, source, new.as_deref(), budget)?
        };
        if old_terms == new_terms && old_filters == new_filters {
            continue;
        }
        let document_key = encode_relational_primary_key(key)?;
        budget.charge(0, document_key.len())?;
        if old_terms.is_empty() {
            new_document_count = new_document_count.saturating_add(1);
            for term in new_terms.into_keys() {
                *added_per_term.entry(term).or_default() += 1;
            }
            for filter_key in new_filters {
                *added_per_filter.entry(filter_key).or_default() += 1;
            }
        } else {
            let mut terms = BTreeSet::new();
            let mut added_terms = BTreeSet::new();
            let mut removed_terms = BTreeSet::new();
            if old_terms != new_terms {
                for term in old_terms.keys() {
                    terms.insert(term.clone());
                    if !new_terms.contains_key(term) {
                        removed_terms.insert(term.clone());
                    }
                }
                for term in new_terms.keys() {
                    terms.insert(term.clone());
                    if !old_terms.contains_key(term) {
                        added_terms.insert(term.clone());
                    }
                }
            }
            let mut filters = BTreeSet::new();
            let mut added_filters = BTreeSet::new();
            let mut removed_filters = BTreeSet::new();
            if old_filters != new_filters {
                match (old_filters.is_empty(), new_filters.is_empty()) {
                    (false, true) => {
                        for filter_key in old_filters {
                            budget.charge(0, filter_key.len())?;
                            filters.insert(filter_key.clone());
                            removed_filters.insert(filter_key);
                        }
                    }
                    (false, false) => {
                        for (old_key, new_key) in old_filters.into_iter().zip(new_filters) {
                            if old_key != new_key {
                                budget.charge(0, old_key.len())?;
                                filters.insert(old_key.clone());
                                removed_filters.insert(old_key);
                                budget.charge(0, new_key.len())?;
                                filters.insert(new_key.clone());
                                added_filters.insert(new_key);
                            }
                        }
                    }
                    _ => {}
                }
            }
            existing_documents.push(SparseSearchIndexExistingDocument {
                document_key,
                terms,
                added_terms,
                removed_terms,
                filters,
                added_filters,
                removed_filters,
            });
        }
    }
    if new_document_count == 0 && existing_documents.is_empty() && !spec.backfill_pending {
        return Ok(None);
    }
    Ok(Some(SparseSearchIndexHydrationTarget {
        index_table: schema.name.clone(),
        backfill_pending: spec.backfill_pending,
        new_document_count,
        added_per_term,
        added_per_filter,
        existing_documents,
    }))
}

fn encode_ordinal(ordinal: u64) -> Vec<u8> {
    let mut data = Vec::with_capacity(4);
    put_varint(&mut data, ordinal);
    data
}

fn document_filter_keys(
    spec: &SearchIndexSpec,
    source: &RelationalTableSchema,
    row: Option<&RelationalRow>,
    budget: &mut MaintenanceBudget<'_>,
) -> Result<Vec<Vec<u8>>, RelationalError> {
    let (Some(row), false) = (row, spec.filter_columns.is_empty()) else {
        return Ok(Vec::new());
    };
    let mut keys = Vec::new();
    for (column_index, column_name) in spec.filter_columns.iter().enumerate() {
        let filter_value = value(source, row, column_name).as_ref();
        let encoded_len = search_index_filter_key_encoded_len(filter_value);
        budget.charge(0, encoded_len)?;
        if keys.is_empty() {
            keys.reserve_exact(spec.filter_columns.len());
        }
        let mut encoded = Vec::with_capacity(encoded_len);
        encode_search_index_filter_key_into(column_index, filter_value, &mut encoded)?;
        debug_assert_eq!(encoded.len(), encoded_len);
        keys.push(encoded);
    }
    Ok(keys)
}

pub(super) fn init_deferred_backfill(
    maintenance: SearchMaintenance<'_, '_>,
) -> Result<(), RelationalError> {
    let mut index = IndexRows {
        next: maintenance.next,
        schema: maintenance.schema,
        view_keys: maintenance.view_keys,
        overflow_config: maintenance.overflow_config,
        budget: maintenance.budget,
    };
    let encoded = SearchIndexBackfillCursor::default().encode()?;
    index.write(search_index_backfill_key(), Some(encoded))
}

pub(super) fn backfill_chunk(
    maintenance: SearchMaintenance<'_, '_>,
    max_rows: usize,
    max_work_units: usize,
) -> Result<(usize, bool), RelationalError> {
    if max_rows == 0 || max_work_units == 0 {
        return Err(RelationalError::Schema(
            "search index backfill chunk limits must be positive".into(),
        ));
    }
    let backfill_key = search_index_backfill_key();
    let cursor = {
        let mut index = IndexRows {
            next: maintenance.next,
            schema: maintenance.schema,
            view_keys: maintenance.view_keys,
            overflow_config: maintenance.overflow_config,
            budget: maintenance.budget,
        };
        let stored = index.read(&backfill_key)?;
        match (maintenance.spec.backfill_pending, stored) {
            (false, None) => return Ok((0, false)),
            (false, Some(_)) => {
                return Err(corruption(
                    "completed search index still carries a backfill cursor",
                ));
            }
            (true, None) => {
                return Err(corruption(
                    "pending search index is missing its backfill cursor",
                ));
            }
            (true, Some(bytes)) => SearchIndexBackfillCursor::decode(&bytes)?,
        }
    };
    let source_name = maintenance.source.name.clone();
    // Stream source keys strictly after `cursor.last_key` directly under
    // `max_rows`, `max_work_units`, and mutation memory budgets so we neither
    // pre-clone `max_rows + 1` keys ahead of `max_work_units` nor silently
    // bypass `max_work_units` on an oversized first document.
    let mut chunk_keys = BTreeSet::new();
    let mut chunk_work = 0usize;
    let mut more_remaining = false;
    {
        let rows = &maintenance
            .next
            .segments
            .get(source_name.as_str())
            .ok_or_else(|| corruption("source table is absent"))?
            .rows;
        let range = match &cursor.last_key {
            Some(last) => rows.range(Some(RelationalPrimaryKeyRange {
                lower: std::ops::Bound::Excluded(last.clone()),
                upper: std::ops::Bound::Unbounded,
            })),
            None => rows.range(None),
        };
        for (key, _) in range {
            if chunk_keys.len() >= max_rows {
                more_remaining = true;
                break;
            }
            let row = maintenance
                .budget
                .read(maintenance.next, &source_name, key)?;
            let (terms, _) = analyzed_document(
                maintenance.spec,
                maintenance.source,
                row.as_deref(),
                maintenance.budget,
            )?;
            let filter_work = if terms.is_empty() {
                0
            } else {
                maintenance.spec.filter_columns.len().saturating_mul(2)
            };
            let doc_work = 3usize
                .saturating_add(terms.len().saturating_mul(2))
                .saturating_add(filter_work);
            if chunk_work.saturating_add(doc_work) > max_work_units {
                if chunk_keys.is_empty() {
                    return Err(RelationalError::Admission(format!(
                        "search index backfill document requires {doc_work} work units, exceeding chunk_work_units {max_work_units}"
                    )));
                }
                more_remaining = true;
                break;
            }
            let key_bytes = key
                .0
                .iter()
                .map(RelationalValue::estimated_payload_bytes)
                .fold(std::mem::size_of::<RelationalKey>(), usize::saturating_add);
            maintenance.budget.charge(0, key_bytes)?;
            chunk_work = chunk_work.saturating_add(doc_work);
            chunk_keys.insert(key.clone());
        }
    }
    let last_visited = chunk_keys.last().cloned();
    let rows_backfilled = chunk_keys.len();
    if !chunk_keys.is_empty() {
        maintain(
            SearchMaintenance {
                previous: maintenance.previous,
                next: maintenance.next,
                schema: maintenance.schema,
                source: maintenance.source,
                spec: maintenance.spec,
                rebuild: true,
                view_keys: maintenance.view_keys,
                overflow_config: maintenance.overflow_config,
                budget: maintenance.budget,
            },
            &chunk_keys,
        )?;
    }
    let mut index = IndexRows {
        next: maintenance.next,
        schema: maintenance.schema,
        view_keys: maintenance.view_keys,
        overflow_config: maintenance.overflow_config,
        budget: maintenance.budget,
    };
    if more_remaining {
        let next_cursor = SearchIndexBackfillCursor {
            last_key: last_visited.or(cursor.last_key),
        };
        index.write(backfill_key, Some(next_cursor.encode()?))?;
        Ok((rows_backfilled, false))
    } else {
        index.write(backfill_key, None)?;
        Ok((rows_backfilled, true))
    }
}

pub(super) fn maintain(
    maintenance: SearchMaintenance<'_, '_>,
    keys: &BTreeSet<RelationalKey>,
) -> Result<(), RelationalError> {
    let SearchMaintenance {
        previous,
        next,
        schema,
        source,
        spec,
        rebuild,
        view_keys,
        overflow_config,
        budget,
    } = maintenance;
    let mut index = IndexRows {
        next,
        schema,
        view_keys,
        overflow_config,
        budget,
    };
    // During an active chunked backfill, live mutations only maintain keys
    // already behind the backfill cursor; keys ahead of the cursor will be
    // indexed with their latest committed value when backfill reaches them.
    let backfill_cursor = if rebuild || !spec.backfill_pending {
        None
    } else {
        let data = index
            .read(&search_index_backfill_key())?
            .ok_or_else(|| corruption("pending search index is missing its backfill cursor"))?;
        Some(SearchIndexBackfillCursor::decode(&data)?)
    };
    let statistics_key = search_index_statistics_key();
    let stored = index
        .read(&statistics_key)?
        .map(|data| SearchIndexStatistics::decode(&data))
        .transpose()?;
    let mut statistics = stored.unwrap_or_default();
    // Changes are gathered for the whole commit first so that each term's
    // dictionary row and each touched block is rewritten once per commit.
    let mut terms = BTreeMap::<String, BTreeMap<u64, PostingChange>>::new();
    let mut filters = BTreeMap::<Vec<u8>, BTreeMap<u64, PostingChange>>::new();
    let mut lengths = BTreeMap::<u64, Option<SearchDocumentEntry>>::new();
    for key in keys {
        if let Some(cursor) = &backfill_cursor
            && !cursor.last_key.as_ref().is_some_and(|last| key <= last)
        {
            continue;
        }
        let old = if rebuild {
            None
        } else {
            index.budget.read(previous, &source.name, key)?
        };
        // Overflowed TEXT is hydrated by the maintenance read before analysis.
        let new = index.budget.read(index.next, &source.name, key)?;
        let (old_terms, old_length) =
            analyzed_document(spec, source, old.as_deref(), index.budget)?;
        let (new_terms, new_length) =
            analyzed_document(spec, source, new.as_deref(), index.budget)?;
        let old_filters = if old_terms.is_empty() {
            Vec::new()
        } else {
            document_filter_keys(spec, source, old.as_deref(), index.budget)?
        };
        let new_filters = if new_terms.is_empty() {
            Vec::new()
        } else {
            document_filter_keys(spec, source, new.as_deref(), index.budget)?
        };
        if old_terms == new_terms && old_filters == new_filters {
            continue;
        }
        let document = encode_relational_primary_key(key)?;
        index.budget.charge(0, document.len())?;
        let document_row = document_key(&document);
        let ordinal = if old_terms.is_empty() {
            // A document entering the corpus gets the next ordinal; WAL replay
            // assigns the same one because it replays the same key order.
            let ordinal = statistics.allocate_ordinal()?;
            index.write(document_row, Some(encode_ordinal(ordinal)))?;
            statistics.documents += 1;
            ordinal
        } else {
            let data = index
                .read(&document_row)?
                .ok_or_else(|| corruption("document row is missing"))?;
            let ordinal = decode_document_ordinal(&data)?;
            if new_terms.is_empty() {
                index.write(document_row, None)?;
                statistics.documents = statistics
                    .documents
                    .checked_sub(1)
                    .ok_or_else(|| corruption("document count is negative"))?;
            }
            ordinal
        };
        if old_terms != new_terms {
            statistics.tokens = statistics
                .tokens
                .checked_add(new_length)
                .and_then(|tokens| tokens.checked_sub(old_length))
                .ok_or_else(|| corruption("token count is out of range"))?;
            if new_terms.is_empty() {
                lengths.insert(ordinal, None);
            } else if old_terms.is_empty() || old_length != new_length {
                lengths.insert(
                    ordinal,
                    Some(SearchDocumentEntry {
                        length: new_length,
                        key: document,
                    }),
                );
            }
            for term in old_terms.keys() {
                if !new_terms.contains_key(term) {
                    index.budget.charge(0, term.len().saturating_add(16))?;
                    terms
                        .entry(term.clone())
                        .or_default()
                        .insert(ordinal, PostingChange::Remove);
                }
            }
            // A shorter document can score higher for a term whose posting did
            // not change, so its owning block's length bound is lowered too.
            let shorter = !old_terms.is_empty() && new_length < old_length;
            for (term, frequency) in new_terms {
                let change = if old_terms.get(&term) != Some(&frequency) {
                    PostingChange::Set {
                        frequency,
                        length: new_length,
                    }
                } else if shorter {
                    PostingChange::Shorter { length: new_length }
                } else {
                    continue;
                };
                index.budget.charge(0, term.len().saturating_add(16))?;
                terms.entry(term).or_default().insert(ordinal, change);
            }
        }
        if old_filters != new_filters {
            match (old_filters.is_empty(), new_filters.is_empty()) {
                (true, false) => {
                    for filter_key in new_filters {
                        index
                            .budget
                            .charge(0, filter_key.len().saturating_add(16))?;
                        filters.entry(filter_key).or_default().insert(
                            ordinal,
                            PostingChange::Set {
                                frequency: 1,
                                length: 1,
                            },
                        );
                    }
                }
                (false, true) => {
                    for filter_key in old_filters {
                        index
                            .budget
                            .charge(0, filter_key.len().saturating_add(16))?;
                        filters
                            .entry(filter_key)
                            .or_default()
                            .insert(ordinal, PostingChange::Remove);
                    }
                }
                (false, false) => {
                    for (old_key, new_key) in old_filters.into_iter().zip(new_filters) {
                        if old_key != new_key {
                            index.budget.charge(0, old_key.len().saturating_add(16))?;
                            filters
                                .entry(old_key)
                                .or_default()
                                .insert(ordinal, PostingChange::Remove);
                            index.budget.charge(0, new_key.len().saturating_add(16))?;
                            filters.entry(new_key).or_default().insert(
                                ordinal,
                                PostingChange::Set {
                                    frequency: 1,
                                    length: 1,
                                },
                            );
                        }
                    }
                }
                (true, true) => {}
            }
        }
    }
    let mut block_changes = BTreeMap::<u64, Vec<(u64, Option<SearchDocumentEntry>)>>::new();
    for (ordinal, entry) in lengths {
        block_changes
            .entry(ordinal / SEARCH_INDEX_LENGTH_BLOCK_DOCUMENTS)
            .or_default()
            .push((ordinal, entry));
    }
    for (block, changes) in block_changes {
        let key = search_index_length_block_key(block * SEARCH_INDEX_LENGTH_BLOCK_DOCUMENTS);
        let mut lengths = index
            .read(&key)?
            .map(|data| SearchLengthBlock::decode(&data))
            .transpose()?
            .unwrap_or_default();
        for (ordinal, entry) in changes {
            lengths.set(ordinal, entry);
        }
        index.write(key, lengths.encode())?;
    }
    for (term, changes) in terms {
        let changes = changes.into_iter().collect::<Vec<_>>();
        maintain_posting_list(&mut index, PostingSpace::term(&term), &changes)?;
    }
    for (filter_key, changes) in filters {
        let changes = changes.into_iter().collect::<Vec<_>>();
        maintain_posting_list(&mut index, PostingSpace::filter(&filter_key), &changes)?;
    }
    if stored != Some(statistics) {
        // An empty corpus leaves an empty relation: every document, lengths,
        // term and filter row has been removed with its last document.
        let data = (statistics.documents > 0).then(|| statistics.encode());
        if data.is_some() || stored.is_some() {
            index.write(statistics_key, data)?;
        }
    }
    Ok(())
}

/// Applies one commit's ordinal-sorted changes to one posting list (text term or
/// filter value). Appends touch only the dictionary row (flushing a full tail
/// into sealed blocks); changes to older documents rewrite the sealed blocks
/// that own them, and a document that only became shorter rewrites just its
/// blocks' bounds rows. Every rewritten block holds at most
/// `SEARCH_INDEX_MAX_BLOCK_POSTINGS` postings, so the work is bounded by the
/// number of changes rather than by the posting list's document frequency.
fn maintain_posting_list(
    index: &mut IndexRows<'_, '_>,
    space: PostingSpace<'_>,
    changes: &[(u64, PostingChange)],
) -> Result<(), RelationalError> {
    let dictionary_key = space.dictionary_key();
    let stored = index.read(&dictionary_key)?;
    let mut dictionary = stored
        .as_deref()
        .map(SearchTermDictionary::decode)
        .transpose()?
        .unwrap_or_default();
    let split = changes.partition_point(|(ordinal, _)| *ordinal < dictionary.tail_start);
    let (sealed_changes, tail_changes) = changes.split_at(split);
    // Route each older change to the sealed block that owns its ordinal:
    // the block with the greatest fence at or below it.
    let mut owned = BTreeMap::<u64, Vec<(u64, PostingChange)>>::new();
    let mut owner: Option<(u64, Option<u64>)> = None;
    for &(ordinal, change) in sealed_changes {
        let fence = match owner {
            Some((fence, upper)) if upper.is_none_or(|upper| ordinal < upper) => fence,
            _ => {
                let fence = index
                    .fence(
                        space.sealed_block_range((0, true), Some((ordinal, true)))?,
                        true,
                    )?
                    .ok_or_else(|| corruption("posting has no owning block"))?;
                let upper = index.fence(space.sealed_block_range((fence, false), None)?, false)?;
                owner = Some((fence, upper));
                fence
            }
        };
        owned.entry(fence).or_default().push((ordinal, change));
    }
    let mut touched = Vec::with_capacity(owned.len());
    for (fence, changes) in owned {
        if changes
            .iter()
            .all(|(_, change)| matches!(change, PostingChange::Shorter { .. }))
        {
            // Postings are unchanged: only the length bound can tighten.
            let mut bounds = read_bounds(index, space, fence)?;
            let mut min_length = bounds.min_length;
            for (_, change) in &changes {
                if let PostingChange::Shorter { length } = change {
                    lower(&mut min_length, *length);
                }
            }
            if bounds.count == 0 {
                return Err(corruption("posting to bound is missing"));
            }
            if min_length != bounds.min_length {
                bounds.min_length = min_length;
                index.write(space.bounds_key(fence), Some(bounds.encode(fence)))?;
            }
            continue;
        }
        let (mut postings, bounds) = read_block(index, space, fence)?;
        let mut min_length = bounds.min_length;
        apply_changes(
            &mut postings,
            &changes,
            &mut dictionary.document_frequency,
            &mut min_length,
        )?;
        if postings.len() > SEARCH_INDEX_MAX_BLOCK_POSTINGS {
            // Many older documents gained this term in one commit: split into
            // full blocks keyed by their first ordinals. Each part keeps the
            // whole block's (conservative) length bound.
            let rest = postings.split_off(SEARCH_INDEX_BLOCK_POSTINGS);
            for chunk in rest.chunks(SEARCH_INDEX_BLOCK_POSTINGS) {
                write_block(index, space, chunk[0].ordinal, chunk, min_length)?;
                dictionary.sealed_blocks += 1;
            }
        }
        if postings.is_empty() && fence != 0 {
            // The predecessor's range absorbs this one. The first block keeps
            // fence 0 even when empty so that every older ordinal has an owner.
            delete_block(index, space, fence)?;
            dictionary.sealed_blocks = dictionary
                .sealed_blocks
                .checked_sub(1)
                .ok_or_else(|| corruption("sealed block count is negative"))?;
        } else {
            write_block(index, space, fence, &postings, min_length)?;
            touched.push(fence);
        }
    }
    apply_changes(
        &mut dictionary.tail,
        tail_changes,
        &mut dictionary.document_frequency,
        &mut dictionary.tail_min_length,
    )?;
    if dictionary.tail.len() >= SEARCH_INDEX_TAIL_POSTINGS {
        // Flush the tail: first top up the last sealed block to a full block,
        // then seal what remains in blocks of up to a full block each. The
        // dictionary row rewritten by every append stays small, and a sealed
        // block is rewritten once per flush, not once per append. Flushed
        // postings carry the tail's length bound into their blocks.
        let mut tail = std::mem::take(&mut dictionary.tail);
        let tail_min_length = dictionary.tail_min_length;
        if dictionary.sealed_blocks > 0 {
            let fence = index
                .fence(space.sealed_block_range((0, true), None)?, true)?
                .ok_or_else(|| corruption("sealed block is missing"))?;
            let (mut postings, bounds) = read_block(index, space, fence)?;
            let room = SEARCH_INDEX_BLOCK_POSTINGS.saturating_sub(postings.len());
            if room > 0 {
                postings.extend(tail.drain(..room.min(tail.len())));
                dictionary.tail_start = postings[postings.len() - 1].ordinal + 1;
                let mut min_length = bounds.min_length;
                lower(&mut min_length, tail_min_length);
                write_block(index, space, fence, &postings, min_length)?;
            }
        }
        while tail.len() >= SEARCH_INDEX_TAIL_POSTINGS {
            let chunk = tail
                .drain(..SEARCH_INDEX_BLOCK_POSTINGS.min(tail.len()))
                .collect::<Vec<_>>();
            let fence = dictionary.tail_start;
            write_block(index, space, fence, &chunk, tail_min_length)?;
            dictionary.sealed_blocks += 1;
            dictionary.tail_start = chunk[chunk.len() - 1].ordinal + 1;
        }
        dictionary.tail = tail;
    }
    if dictionary.tail.is_empty() {
        dictionary.tail_min_length = 0;
    }
    // Compaction: a changed block that shrank below a quarter merges into its
    // predecessor, or absorbs its successor, when the two fit in one block.
    // Delete-heavy churn therefore cannot leave a run of nearly empty blocks,
    // and each changed block costs at most one extra block rewrite.
    for fence in touched {
        if index.read(&space.sealed_block_key(fence))?.is_none() {
            continue;
        }
        let (mut postings, bounds) = read_block(index, space, fence)?;
        if postings.len() >= MIN_BLOCK_POSTINGS {
            continue;
        }
        let predecessor = if fence == 0 {
            None
        } else {
            index.fence(
                space.sealed_block_range((0, true), Some((fence, false)))?,
                true,
            )?
        };
        let successor = index.fence(space.sealed_block_range((fence, false), None)?, false)?;
        for (neighbor, absorb) in [(predecessor, false), (successor, true)] {
            let Some(neighbor) = neighbor else {
                continue;
            };
            let (mut neighbor_postings, neighbor_bounds) = read_block(index, space, neighbor)?;
            if postings.len() + neighbor_postings.len() > SEARCH_INDEX_BLOCK_POSTINGS {
                continue;
            }
            let mut min_length = bounds.min_length;
            lower(&mut min_length, neighbor_bounds.min_length);
            let (kept, kept_fence, removed) = if absorb {
                postings.extend(neighbor_postings);
                (postings, fence, neighbor)
            } else {
                neighbor_postings.extend(postings);
                (neighbor_postings, neighbor, fence)
            };
            delete_block(index, space, removed)?;
            write_block(index, space, kept_fence, &kept, min_length)?;
            dictionary.sealed_blocks = dictionary
                .sealed_blocks
                .checked_sub(1)
                .ok_or_else(|| corruption("sealed block count is negative"))?;
            break;
        }
    }
    if dictionary.document_frequency == 0 {
        // Only the retained empty first block can remain.
        match dictionary.sealed_blocks {
            0 => {}
            1 => delete_block(index, space, 0)?,
            _ => return Err(corruption("empty term retains sealed blocks")),
        }
        if stored.is_some() {
            index.write(dictionary_key, None)?;
        }
        return Ok(());
    }
    let encoded = dictionary.encode();
    if stored.as_deref() != Some(encoded.as_slice()) {
        index.write(dictionary_key, Some(encoded))?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn analyzer_lowercases_words_and_folds_full_width_ascii() {
        let analyzer = SearchIndexAnalyzer::CjkNgram;
        assert_eq!(
            analyzer.index_tokens("Fix the HawDB-bm25 index, ＡＢＣ v2!"),
            ["fix", "the", "hawdb", "bm25", "index", "abc", "v2"]
        );
        assert_eq!(analyzer.query_terms("the THE index"), ["index", "the"]);
        assert!(analyzer.index_tokens(" ,.;  ").is_empty());
    }

    #[test]
    fn analyzer_indexes_ideographic_unigrams_and_bigrams() {
        let analyzer = SearchIndexAnalyzer::CjkNgram;
        assert_eq!(
            analyzer.index_tokens("数据库用HawDB"),
            ["数", "数据", "据", "据库", "库", "库用", "用", "hawdb"]
        );
        assert_eq!(analyzer.query_terms("数据库"), ["据库", "数据"]);
        assert_eq!(analyzer.query_terms("库"), ["库"]);
        assert_eq!(
            analyzer.index_tokens("東京タワー 서울"),
            [
                "東", "東京", "京", "京タ", "タ", "タワ", "ワ", "ワー", "ー", "서", "서울", "울"
            ]
        );
    }

    /// A long run of distinct ideographs: about two distinct terms per
    /// character (its unigram and the bigram ending at it).
    fn distinct_cjk(characters: usize) -> String {
        let mut state = 0x2545_f491_u32;
        (0..characters)
            .map(|_| {
                state ^= state << 13;
                state ^= state >> 17;
                state ^= state << 5;
                char::from_u32(0x4E00 + state % 0x5200).expect("CJK unified ideograph")
            })
            .collect()
    }

    #[test]
    fn analyzer_streams_document_terms_and_matches_materialized_tokens() {
        let analyzer = SearchIndexAnalyzer::CjkNgram;
        let long = "y".repeat(SEARCH_INDEX_MAX_TOKEN_BYTES + 1);
        for text in [
            "数据库用HawDB 数据库 the THE 東京タワー 서울 库".to_owned(),
            format!("{long} 数 a{long}b ＡＢＣ v2 数据"),
            distinct_cjk(5_000),
        ] {
            let tokens = analyzer.index_tokens(&text);
            let mut expected = BTreeMap::<String, u64>::new();
            for token in &tokens {
                *expected.entry(token.clone()).or_default() += 1;
            }
            let mut admitted = 0usize;
            let (terms, length) = analyzer
                .document_terms::<()>(&text, |bytes| {
                    admitted += bytes;
                    Ok(())
                })
                .unwrap();
            assert_eq!((terms, length), (expected.clone(), tokens.len() as u64));
            assert_eq!(
                admitted,
                expected
                    .keys()
                    .map(|term| search_index_term_entry_bytes(term))
                    .sum::<usize>()
            );
        }
    }

    #[cfg(not(target_arch = "wasm32"))]
    #[test]
    fn analyzer_refuses_large_cjk_document_before_expanding_it() {
        // 1,000,000 distinct-ish ideographs (3 MB of TEXT) materialize about
        // two million tokens, tens of megabytes of transient strings. The
        // admission callback refuses at 64 KiB of distinct terms, and the
        // analysis must stop there without having expanded the rest.
        let analyzer = SearchIndexAnalyzer::CjkNgram;
        let text = distinct_cjk(1_000_000);
        let limit = 64 * 1024;
        let mut admitted = 0usize;
        let mut checks = 0usize;
        let observation = crate::test_allocator::AllocationObservation::start_all();
        let result = analyzer.document_terms(&text, |bytes| {
            checks += 1;
            if admitted + bytes > limit {
                return Err(admitted);
            }
            admitted += bytes;
            Ok(())
        });
        let allocated = observation.finish_bytes();
        assert!(result.is_err(), "the oversized document must be refused");
        assert!(admitted <= limit);
        // Refused within the first few thousand terms, not after two million.
        assert!(
            checks < 2 * limit / search_index_term_entry_bytes("数据"),
            "{checks}"
        );
        assert!(
            allocated < 4 * limit,
            "analysis allocated {allocated} bytes before refusing"
        );
    }

    #[test]
    fn analyzer_drops_oversized_tokens_and_keeps_names_stable() {
        let analyzer = SearchIndexAnalyzer::CjkNgram;
        let long = "x".repeat(SEARCH_INDEX_MAX_TOKEN_BYTES + 1);
        assert_eq!(analyzer.index_tokens(&format!("a {long} b")), ["a", "b"]);
        assert_eq!(SearchIndexAnalyzer::parse("CJK_NGRAM"), Some(analyzer));
        assert_eq!(SearchIndexAnalyzer::parse("jieba"), None);
        assert_eq!(
            SearchIndexAnalyzer::from_tag(analyzer.tag()),
            Some(analyzer)
        );
    }

    #[cfg(not(target_arch = "wasm32"))]
    #[test]
    fn document_filter_keys_admits_zero_heavy_bytea_before_allocating() {
        let source = RelationalTableSchema {
            name: "docs".into(),
            columns: vec![
                RelationalColumnSchema {
                    name: "id".into(),
                    scalar_type: RelationalScalarType::BigInt,
                    nullable: false,
                    default: None,
                },
                RelationalColumnSchema {
                    name: "tag".into(),
                    scalar_type: RelationalScalarType::Text,
                    nullable: false,
                    default: None,
                },
                RelationalColumnSchema {
                    name: "blob".into(),
                    scalar_type: RelationalScalarType::Bytea,
                    nullable: false,
                    default: None,
                },
                RelationalColumnSchema {
                    name: "body".into(),
                    scalar_type: RelationalScalarType::Text,
                    nullable: false,
                    default: None,
                },
            ],
            primary_key: vec!["id".into()],
            unique_constraints: Vec::new(),
            foreign_keys: Vec::new(),
            indexes: Vec::new(),
            materialized_view: None,
        };
        let spec = SearchIndexSpec {
            column: "body".into(),
            analyzer: SearchIndexAnalyzer::CjkNgram,
            filter_columns: vec!["tag".into(), "blob".into()],
            backfill_pending: false,
        };
        let zero_heavy = vec![0u8; 256 * 1024];
        let tag = "t".repeat(4 * 1024);
        let row = RelationalRow::new(vec![
            RelationalValue::BigInt(1),
            RelationalValue::Text(tag.clone()),
            RelationalValue::Bytea(zero_heavy.clone()),
            RelationalValue::Text("deploy".into()),
        ]);

        let tag_encoded_len =
            search_index_filter_key_encoded_len(RelationalValueRef::Text(tag.as_str()));
        let blob_encoded_len =
            search_index_filter_key_encoded_len(RelationalValueRef::Bytea(&zero_heavy));
        assert_eq!(blob_encoded_len, 2 * zero_heavy.len() + 12);

        // Leave room for the first INCLUDE column plus a small margin, well below
        // the 2N + 12 encoded length of the zero-heavy BYTEA column.
        let tight_limits = RelationalMutationLimits {
            max_rows: std::num::NonZeroUsize::new(16).unwrap(),
            max_payload_bytes: std::num::NonZeroUsize::new(tag_encoded_len + 1024).unwrap(),
        };
        let mut tight_budget = MaintenanceBudget::new(tight_limits, None, None, None);
        let observation = crate::test_allocator::AllocationObservation::start_all();
        let error = document_filter_keys(&spec, &source, Some(&row), &mut tight_budget)
            .expect_err("zero-heavy BYTEA must exceed the tight maintenance budget");
        let allocated = observation.finish_bytes();
        assert!(
            matches!(error, RelationalError::Admission(_)),
            "expected Admission error, got {error:?}"
        );
        // Column 0 (~4 KiB) was admitted and encoded; column 1 (~512 KiB) must
        // be refused before allocating its encoded buffer.
        assert!(
            allocated < 64 * 1024,
            "document_filter_keys allocated {allocated} bytes before refusing a {blob_encoded_len}-byte key"
        );

        // With sufficient headroom, both INCLUDE filter keys encode cleanly.
        let generous_limits = RelationalMutationLimits {
            max_rows: std::num::NonZeroUsize::new(16).unwrap(),
            max_payload_bytes: std::num::NonZeroUsize::new(tag_encoded_len + blob_encoded_len)
                .unwrap(),
        };
        let mut generous_budget = MaintenanceBudget::new(generous_limits, None, None, None);
        let keys = document_filter_keys(&spec, &source, Some(&row), &mut generous_budget)
            .expect("sufficient budget must encode both INCLUDE keys");
        assert_eq!(keys.len(), 2);
        assert_eq!(keys[0].len(), tag_encoded_len);
        assert_eq!(keys[1].len(), blob_encoded_len);
    }

    #[test]
    fn cjk_ngram_remains_frozen_without_folding_or_nfd_joining() {
        let analyzer = SearchIndexAnalyzer::CjkNgram;
        assert_eq!(analyzer.index_tokens("verlängern"), ["verlängern"]);
        assert_eq!(analyzer.index_tokens("Straße"), ["straße"]);
        assert_eq!(
            analyzer.index_tokens("verla\u{0308}ngern"),
            ["verla", "ngern"]
        );
        assert_eq!(SearchIndexAnalyzer::DEFAULT, SearchIndexAnalyzer::CjkNgram);
    }

    #[test]
    fn unicode_fold_normalizes_multilingual_text_and_preserves_cjk() {
        let analyzer = SearchIndexAnalyzer::parse("UNICODE_FOLD")
            .expect("unicode_fold analyzer must be supported");
        assert_eq!(analyzer.name(), "unicode_fold");
        assert_eq!(analyzer.tag(), 2);
        assert_eq!(SearchIndexAnalyzer::from_tag(2), Some(analyzer));
        for (input, expected) in [
            ("verlängern", vec!["verlangern"]),
            ("verla\u{0308}ngern", vec!["verlangern"]),
            ("verlangern", vec!["verlangern"]),
            (
                "Straße STRAẞE strasse",
                vec!["strasse", "strasse", "strasse"],
            ),
            (
                "café cafe\u{0301} cœur garçon naïve",
                vec!["cafe", "cafe", "coeur", "garcon", "naive"],
            ),
            (
                "Łódź København þorn ǽ ǿ Český",
                vec!["lodz", "kobenhavn", "thorn", "ae", "o", "cesky"],
            ),
            ("İstanbul Işık", vec!["istanbul", "isik"]),
            ("ΟΔΟΣ οδός οδος", vec!["οδοσ", "οδοσ", "οδοσ"]),
            ("Ёлка ёлка елка", vec!["елка", "елка", "елка"]),
            ("שָׁלוֹם كِتَاب", vec!["שלום", "كتاب"]),
            ("ﬁle oﬄine ＡＢＣ v2", vec!["file", "offline", "abc", "v2"]),
            (
                "数据库 がっこう 한국어",
                vec![
                    "数", "数据", "据", "据库", "库", "が", "がっ", "っ", "っこ", "こ", "こう",
                    "う", "한", "한국", "국", "국어", "어",
                ],
            ),
            // Orphan combining marks (including Other_Alphabetic marks) do not
            // start tokens, attach to underscores, or bridge ideographs.
            ("\u{0308} foo \u{0301}bar", vec!["foo", "bar"]),
            ("\u{05B0}", vec![]),
            ("_\u{064B}", vec![]),
            ("数\u{0308}据", vec!["数", "据"]),
            ("数\u{0345}据", vec!["数", "据"]),
            // Hebrew Pd/Po punctuation splits words rather than continuing them.
            ("בית\u{05BE}ספר", vec!["בית", "ספר"]),
            ("בית\u{05C0}ספר", vec!["בית", "ספר"]),
            ("בית\u{05C3}ספר", vec!["בית", "ספר"]),
            ("בית\u{05C6}ספר", vec!["בית", "ספר"]),
            // Japanese Kana voiced marks stay inside the ideographic range intact.
            ("が ぱ ガ パ", vec!["が", "ぱ", "ガ", "パ"]),
            ("か\u{3099}", vec!["か", "か\u{3099}", "\u{3099}"]),
        ] {
            assert_eq!(analyzer.index_tokens(input), expected, "input={input:?}");
        }
        assert_eq!(
            analyzer.query_terms("verlängern verla\u{0308}ngern Straße"),
            ["strasse", "verlangern"]
        );
        assert_eq!(analyzer.query_terms("数\u{0308}据"), ["据", "数"]);
        assert_eq!(analyzer.query_terms("数据库"), ["据库", "数据"]);
        let long = "ä".repeat(SEARCH_INDEX_MAX_TOKEN_BYTES + 1);
        assert_eq!(analyzer.index_tokens(&format!("a {long} b")), ["a", "b"]);
        // A word whose UTF-8 byte count shrinks after folding to fit within the
        // 128-byte cap (128 * 'ä' = 256 raw bytes -> 128 ASCII bytes) is kept;
        // 129 * 'ä' -> 129 ASCII bytes is dropped.
        let exact = "ä".repeat(SEARCH_INDEX_MAX_TOKEN_BYTES);
        assert_eq!(
            analyzer.index_tokens(&exact),
            vec!["a".repeat(SEARCH_INDEX_MAX_TOKEN_BYTES)]
        );
    }

    #[test]
    fn unicode_fold_streams_document_terms_and_refuses_oversized_cjk() {
        let analyzer = SearchIndexAnalyzer::parse("unicode_fold")
            .expect("unicode_fold analyzer must be supported");
        let long = "ä".repeat(SEARCH_INDEX_MAX_TOKEN_BYTES + 1);
        for text in [
            "verlängern verla\u{0308}ngern Straße café 数据库 がっこう".to_owned(),
            format!("{long} 数 a{long}b ＡＢＣ v2 数据"),
            distinct_cjk(5_000),
        ] {
            let tokens = analyzer.index_tokens(&text);
            let mut expected = BTreeMap::<String, u64>::new();
            for token in &tokens {
                *expected.entry(token.clone()).or_default() += 1;
            }
            let mut admitted = 0usize;
            let (terms, length) = analyzer
                .document_terms::<()>(&text, |bytes| {
                    admitted += bytes;
                    Ok(())
                })
                .unwrap();
            assert_eq!((terms, length), (expected.clone(), tokens.len() as u64));
            assert_eq!(
                admitted,
                expected
                    .keys()
                    .map(|term| search_index_term_entry_bytes(term))
                    .sum::<usize>()
            );
        }
        #[cfg(not(target_arch = "wasm32"))]
        {
            let text = distinct_cjk(1_000_000);
            let limit = 64 * 1024;
            let mut admitted = 0usize;
            let mut checks = 0usize;
            let observation = crate::test_allocator::AllocationObservation::start_all();
            let result = analyzer.document_terms(&text, |bytes| {
                checks += 1;
                if admitted + bytes > limit {
                    return Err(admitted);
                }
                admitted += bytes;
                Ok(())
            });
            let allocated = observation.finish_bytes();
            assert!(result.is_err(), "the oversized document must be refused");
            assert!(admitted <= limit);
            assert!(checks < 2 * limit / search_index_term_entry_bytes("数据"));
            assert!(allocated < 4 * limit, "allocated={allocated}");
        }
    }

    #[test]
    fn language_analyzers_stem_multilingual_text_and_preserve_nfd_and_cjk() {
        let german =
            SearchIndexAnalyzer::parse("GERMAN").expect("german analyzer must be supported");
        assert_eq!(german.name(), "german");
        assert_eq!(german.tag(), 4);
        assert_eq!(SearchIndexAnalyzer::from_tag(4), Some(german));
        assert_eq!(SearchIndexAnalyzer::from_tag(20), None);
        assert_eq!(
            german.index_tokens("Rechnung Rechnungen"),
            ["rechnung", "rechnung"]
        );
        assert_eq!(
            german.index_tokens("verlängern verla\u{0308}ngern verlangern verlaengern"),
            ["verlang", "verlang", "verlang", "verlang"]
        );
        assert_eq!(
            german.index_tokens("Straße STRAẞE Quelle"),
            ["strass", "strass", "quell"]
        );
        assert_eq!(
            german.index_tokens("数据库 がっこう 한국어"),
            [
                "数", "数据", "据", "据库", "库", "が", "がっ", "っ", "っこ", "こ", "こう", "う",
                "한", "한국", "국", "국어", "어",
            ]
        );
        assert_eq!(
            german.index_tokens("\u{0308} foo \u{05B0} _\u{064B} 数\u{0308}据"),
            ["foo", "数", "据"]
        );

        let english =
            SearchIndexAnalyzer::parse("english").expect("english analyzer must be supported");
        assert_eq!(english.tag(), 3);
        assert_eq!(
            english.index_tokens("invoice invoices ﬁles"),
            ["invoic", "invoic", "file"]
        );

        for (tag, name, input, expected) in [
            (5u8, "french", "facture factures", vec!["factur", "factur"]),
            (6u8, "spanish", "factura facturas", vec!["factur", "factur"]),
            (7u8, "italian", "fattura fatture", vec!["fattur", "fattur"]),
            (
                8u8,
                "portuguese",
                "informação informações",
                vec!["inform", "inform"],
            ),
            (9u8, "dutch", "rekening rekeningen", vec!["reken", "reken"]),
            (
                10u8,
                "swedish",
                "räkningen räkning",
                vec!["rakning", "rakning"],
            ),
        ] {
            let analyzer = SearchIndexAnalyzer::parse(name).expect(name);
            assert_eq!(analyzer.tag(), tag);
            assert_eq!(SearchIndexAnalyzer::from_tag(tag), Some(analyzer));
            assert_eq!(analyzer.index_tokens(input), expected, "analyzer={name}");
        }

        // Words whose stemmed output exceeds 128 bytes are dropped; NFD words
        // whose raw UTF-8 exceeds 128 bytes (up to 256 raw bytes) but whose
        // folded+stemmed form fits within 128 bytes are retained.
        let long = "a".repeat(SEARCH_INDEX_MAX_TOKEN_BYTES + 1);
        assert_eq!(german.index_tokens(&format!("a {long} b")), ["a", "b"]);
        let nfd_exact = "a\u{0308}".repeat(80);
        assert_eq!(german.index_tokens(&nfd_exact), vec!["a".repeat(80)]);
        // Streamed admission checks match index_tokens.
        let mut admitted = 0usize;
        let (terms, length) = german
            .document_terms::<()>("Rechnungen verla\u{0308}ngern 数据库", |bytes| {
                admitted += bytes;
                Ok(())
            })
            .unwrap();
        assert_eq!(length, 7);
        assert_eq!(terms.get("rechnung"), Some(&1));
        assert_eq!(terms.get("verlang"), Some(&1));
        assert!(admitted > 0);
    }

    #[test]
    fn compound_analyzers_round_trip_tags_and_match_component_queries() {
        for (tag, name, doc, query, expected_sub) in [
            (
                11u8,
                "german_compound",
                "Stromrechnung",
                "Rechnung",
                "rechnung",
            ),
            (12u8, "dutch_compound", "arbeidsplaats", "plaats", "plat"),
            (13u8, "swedish_compound", "arbetsplats", "plats", "plat"),
        ] {
            let analyzer = SearchIndexAnalyzer::parse(name).expect(name);
            assert_eq!(analyzer.name(), name);
            assert_eq!(analyzer.tag(), tag);
            assert_eq!(SearchIndexAnalyzer::from_tag(tag), Some(analyzer));
            assert!(analyzer.compound_splitting());
            let tokens = analyzer.index_tokens(doc);
            assert!(
                tokens.iter().any(|t| t == expected_sub),
                "{name}: expected {expected_sub} in {tokens:?}"
            );
            let qterms = analyzer.query_terms(query);
            assert!(
                qterms.iter().any(|t| t == expected_sub),
                "{name}: {qterms:?}"
            );
        }
        // Existing frozen German analyzer (tag 4) must NOT split compounds.
        let frozen_german = SearchIndexAnalyzer::from_tag(4).unwrap();
        assert!(!frozen_german.compound_splitting());
        assert_eq!(frozen_german.index_tokens("Stromrechnung"), ["stromrechn"]);
    }

    #[test]
    fn cjk_analyzers_round_trip_tags_and_normalize() {
        for (tag, name, doc, query, expected) in [
            (14u8, "chinese", "資料庫 廣東話 講嘢", "资料库", "资料"),
            (
                15u8,
                "japanese",
                "ｻｰﾊﾞｰ か\u{3099}っこう",
                "サーバー",
                "サー",
            ),
            (16u8, "korean", "한국어를 집에서", "한국어", "한국"),
        ] {
            let analyzer = SearchIndexAnalyzer::parse(name).expect(name);
            assert_eq!(analyzer.name(), name);
            assert_eq!(analyzer.tag(), tag);
            assert_eq!(SearchIndexAnalyzer::from_tag(tag), Some(analyzer));
            assert!(!analyzer.compound_splitting());
            let tokens = analyzer.index_tokens(doc);
            assert!(
                tokens.iter().any(|t| t == expected),
                "{name}: expected {expected} in {tokens:?}"
            );
            let qterms = analyzer.query_terms(query);
            assert!(
                qterms.iter().any(|t| t == expected),
                "{name}: expected {expected} in {qterms:?}"
            );
        }
        assert_eq!(SearchIndexAnalyzer::from_tag(20), None);
        // Frozen `cjk_ngram` (tag 1) must NOT fold Traditional -> Simplified.
        let frozen_cjk = SearchIndexAnalyzer::from_tag(1).unwrap();
        assert!(frozen_cjk.index_tokens("資料庫").contains(&"資料".into()));
        assert!(!frozen_cjk.index_tokens("資料庫").contains(&"资料".into()));
    }

    #[test]
    fn indic_analyzers_round_trip_tags_and_normalize() {
        for (tag, name, doc, query, expected) in [
            (
                17u8,
                "malayalam",
                "കേരളം അവന\u{0D4D}\u{200D} വിഷയങ്ങൾ",
                "കേരളത്തിൽ",
                "കേരളം",
            ),
            (18u8, "tamil", "தமிழ்நாடு ஶ்ரீ புத்தகங்கள்", "தமிழ்நாட்டில்", "தமிழ்நாடு"),
            (19u8, "hindi", "किताबें फ़ाइल चाँद", "किताबों", "किताब"),
        ] {
            let analyzer = SearchIndexAnalyzer::parse(name).expect(name);
            assert_eq!(analyzer.name(), name);
            assert_eq!(analyzer.tag(), tag);
            assert_eq!(SearchIndexAnalyzer::from_tag(tag), Some(analyzer));
            assert!(!analyzer.compound_splitting());
            let tokens = analyzer.index_tokens(doc);
            assert!(
                tokens.iter().any(|t| t == expected),
                "{name}: expected {expected} in {tokens:?}"
            );
            let qterms = analyzer.query_terms(query);
            assert!(
                qterms.iter().any(|t| t == expected),
                "{name}: expected {expected} in {qterms:?}"
            );
        }
        assert_eq!(SearchIndexAnalyzer::from_tag(20), None);
        // Frozen `unicode_fold` (tag 2) must keep splitting Tamil on pulli and Hindi on halant.
        let frozen_fold = SearchIndexAnalyzer::from_tag(2).unwrap();
        assert_eq!(
            frozen_fold.index_tokens("தமிழ்நாடு"),
            vec!["தமிழ", "ந\u{bbe}டு"]
        );
        assert_eq!(
            frozen_fold.index_tokens("विद्यार्थी"),
            vec!["विद", "यार", "थी"]
        );
    }
}
