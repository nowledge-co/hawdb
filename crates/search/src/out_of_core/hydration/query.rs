// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

//! Late hydration owns the query-funded routes, decoded rows and map entries.

use super::*;
use crate::build_memory::{
    checked_add as add, checked_mul as mul, reserve_capacity, MAP_ENTRY_BYTES, SET_ENTRY_BYTES,
};
use crate::lexical_projection::QueryContext;
use hawdb_executor::QueryMemoryLease;

#[cfg(test)]
mod tests;

pub(in crate::out_of_core) struct Loaded {
    storage: Storage,
}
enum Storage {
    Legacy(BTreeMap<String, SearchDocument>),
    Query(Documents),
}
struct Documents {
    values: BTreeMap<String, Document>,
    _memory: QueryMemoryLease,
}

pub(in crate::out_of_core) struct Document {
    document: SearchDocument,
    _memory: Option<QueryMemoryLease>,
}
impl std::ops::Deref for Document {
    type Target = SearchDocument;
    fn deref(&self) -> &Self::Target {
        &self.document
    }
}

impl Loaded {
    pub(in crate::out_of_core) fn new(
        reader: &SearchOutOfCoreReader,
        candidates: &[SearchScoredCandidate],
        metrics: &mut SearchOutOfCoreMetrics,
        query: Option<QueryContext<'_>>,
        embeddings: bool,
    ) -> Result<Self> {
        let storage = match query {
            Some(query) => Storage::Query(load(reader, candidates, metrics, query, embeddings)?),
            None => {
                let ids = candidates
                    .iter()
                    .map(|candidate| candidate.id.clone())
                    .collect();
                Storage::Legacy(reader.load_documents(&ids, metrics, embeddings)?)
            }
        };
        Ok(Self { storage })
    }
    pub(in crate::out_of_core) fn remove(&mut self, id: &str) -> Option<Document> {
        match &mut self.storage {
            Storage::Legacy(values) => values.remove(id).map(|document| Document {
                document,
                _memory: None,
            }),
            Storage::Query(documents) => documents.values.remove(id),
        }
    }
}

struct Routes {
    values: BTreeMap<(usize, u64), BTreeSet<String>>,
    _memory: QueryMemoryLease,
}
fn load(
    reader: &SearchOutOfCoreReader,
    candidates: &[SearchScoredCandidate],
    metrics: &mut SearchOutOfCoreMetrics,
    query: QueryContext<'_>,
    embeddings: bool,
) -> Result<Documents> {
    query.checkpoint()?;
    let mut routes = Routes {
        values: BTreeMap::new(),
        _memory: query.memory.reserve(0)?,
    };
    route_candidates(
        reader,
        candidates,
        Some(query),
        metrics,
        |id, artifact_index, segment| {
            let key = (artifact_index, segment.segment_id);
            if !routes.values.contains_key(&key) {
                routes._memory.grow(MAP_ENTRY_BYTES)?;
                routes.values.insert(key, BTreeSet::new());
            }
            let ids = routes.values.get_mut(&key).expect("route was inserted");
            if !ids.contains(id) {
                routes._memory.grow(add(SET_ENTRY_BYTES, id.len())?)?;
                ids.insert(id.to_string());
            }
            Ok(())
        },
    )?;
    let mut output = Documents {
        values: BTreeMap::new(),
        _memory: query.memory.reserve(0)?,
    };
    let mut used = 0u64;
    for ((layer, segment_id), ids) in &routes.values {
        query.checkpoint()?;
        let artifact = reader
            .segments
            .get(*layer)
            .ok_or_else(|| invalid("unknown hydration layer"))?;
        let segment = usize::try_from(*segment_id)
            .ok()
            .and_then(|index| artifact.descriptor.segments.get(index))
            .filter(|segment| segment.segment_id == *segment_id)
            .ok_or_else(|| invalid("unknown hydration segment"))?;
        let selected = read_selected(
            reader,
            artifact,
            segment,
            ids,
            used,
            metrics,
            Scan { query, embeddings },
        )?;
        used = used
            .checked_add(selected.bytes)
            .ok_or_else(|| invalid("byte count overflow"))?;
        for document in selected.documents {
            // The row moves with its own lease. Only the map node and copied
            // lookup key require new funding; the document is never detached.
            output
                ._memory
                .grow(add(MAP_ENTRY_BYTES, document.id.len())?)?;
            if output
                .values
                .insert(document.id.clone(), document)
                .is_some()
            {
                return Err(invalid("duplicate selected document"));
            }
        }
    }
    metrics.hydrated_bytes = used;
    query.checkpoint()?;
    Ok(output)
}

/// The query and whether its hits rescore stored embeddings.
#[derive(Clone, Copy)]
struct Scan<'a> {
    query: QueryContext<'a>,
    embeddings: bool,
}

struct Selection {
    documents: Vec<Document>,
    bytes: u64,
    peak_document_bytes: u64,
    _memory: QueryMemoryLease,
}
fn read_selected(
    reader: &SearchOutOfCoreReader,
    artifact: &SearchOutOfCoreSegmentReader,
    segment: &SearchSegmentDescriptorEntry,
    ids: &BTreeSet<String>,
    used: u64,
    metrics: &mut SearchOutOfCoreMetrics,
    scan: Scan<'_>,
) -> Result<Selection> {
    let Scan { query, embeddings } = scan;
    let range = segment
        .payload_range
        .ok_or_else(|| invalid("segment has no payload range"))?;
    if range
        .offset
        .checked_add(range.length)
        .is_none_or(|end| end > artifact.payload_length)
    {
        return Err(invalid("segment range exceeds its artifact"));
    }
    if artifact.content_encoding == crate::out_of_core::content_blocks::ContentEncoding::Blocks1 {
        return read_selected_blocks(reader, artifact, segment, ids, used, metrics, scan);
    }
    let selected = read_validated_with_account(
        crate::build_memory::read::QueryFileRange {
            file: &artifact.payload,
            expected_length: Some(artifact.payload_length),
            offset: range.offset,
            remaining: range.length,
            context: query,
            require_execution: true,
        },
        range.length,
        range.checksum,
        reader.config.max_uncompressed_segment_bytes.get(),
        Some(DecodeAdmission {
            memory: query.memory,
            task: query.task,
            max_header_bytes: reader.config.max_document_header_bytes.get(),
        }),
        |text| {
            select_records(
                text,
                Bounds::of(segment),
                ids,
                HydrationBudget {
                    limit: reader.config.max_hydrated_bytes.get(),
                    used,
                },
                reader.config.max_uncompressed_segment_bytes.get(),
                query,
                embeddings,
            )
        },
    )?;
    metrics.segment_range_reads = metrics.segment_range_reads.saturating_add(1);
    metrics.segment_bytes_read = metrics.segment_bytes_read.saturating_add(range.length);
    metrics.hydration_segment_bytes_read = metrics
        .hydration_segment_bytes_read
        .saturating_add(range.length);
    metrics.peak_segment_document_bytes = metrics
        .peak_segment_document_bytes
        .max(selected.peak_document_bytes);
    Ok(selected)
}

/// Positioned, query-admitted reads of one segment.
struct QuerySource<'a> {
    file: &'a File,
    expected_length: u64,
    base: u64,
    query: QueryContext<'a>,
}

impl crate::out_of_core::content_blocks::SegmentSource for QuerySource<'_> {
    fn read_exact_at(&self, offset: u64, output: &mut [u8]) -> Result<()> {
        crate::build_memory::read::QueryFileRange {
            file: self.file,
            expected_length: Some(self.expected_length),
            offset: self
                .base
                .checked_add(offset)
                .ok_or_else(|| invalid("range offset overflow"))?,
            remaining: output.len() as u64,
            context: self.query,
            require_execution: true,
        }
        .read_exact_positioned(output)
    }
}

/// Reads and verifies only the indexed blocks that can hold `ids` (#1917).
/// Every block that contributes a result is verified before any result is
/// released; blocks this query does not need are neither read nor verified.
fn read_selected_blocks(
    reader: &SearchOutOfCoreReader,
    artifact: &SearchOutOfCoreSegmentReader,
    segment: &SearchSegmentDescriptorEntry,
    ids: &BTreeSet<String>,
    used: u64,
    metrics: &mut SearchOutOfCoreMetrics,
    scan: Scan<'_>,
) -> Result<Selection> {
    let Scan { query, embeddings } = scan;
    use crate::out_of_core::content_blocks::{self as blocks, CacheScope, Expect, Reads};
    let range = segment
        .payload_range
        .ok_or_else(|| invalid("segment has no payload range"))?;
    let source = QuerySource {
        file: &artifact.payload,
        expected_length: artifact.payload_length,
        base: range.offset,
        query,
    };
    let cache = CacheScope::new(
        &reader.content_cache,
        artifact.payload_sha256,
        artifact.payload_generation,
    );
    let max_record_bytes = reader.config.max_uncompressed_segment_bytes.get();
    let mut reads = Reads::default();
    let result = (|| {
        let index = blocks::load_index(
            &source,
            cache,
            range.offset,
            Expect {
                length: range.length,
                checksum: range.checksum,
                max_uncompressed_bytes: max_record_bytes,
                descriptor: Some((
                    segment.document_count,
                    &segment.first_document_id,
                    &segment.last_document_id,
                )),
            },
            Some(query.memory),
            &mut reads,
        )?;
        let mut selection = Selection {
            documents: Vec::new(),
            bytes: 0,
            peak_document_bytes: 0,
            _memory: query.memory.reserve(0)?,
        };
        reserve_capacity(&mut selection.documents, ids.len(), &mut selection._memory)?;
        let mut wanted_memory = query.memory.reserve(0)?;
        let mut wanted = Vec::new();
        reserve_capacity(&mut wanted, ids.len(), &mut wanted_memory)?;
        // `ids` is ordered, so the blocks holding them are too.
        wanted.extend(ids.iter().filter_map(|id| index.find(id)));
        wanted.dedup();
        let mut decoder = None;
        for block in wanted {
            query.checkpoint()?;
            let entry = index.entries()[block];
            let bounds = Bounds::of_block(&index, &entry);
            let budget = HydrationBudget {
                limit: reader.config.max_hydrated_bytes.get(),
                used: used.saturating_add(selection.bytes),
            };
            let part = if u64::from(entry.uncompressed_len) > blocks::MAX_BUFFERED_BLOCK_BYTES {
                reads.range_reads += 1;
                reads.bytes_read += u64::from(entry.compressed_len);
                reads.blocks_read += 1;
                reads.bytes_inflated += u64::from(entry.uncompressed_len);
                blocks::stream_blocks(
                    crate::build_memory::read::QueryFileRange {
                        file: &artifact.payload,
                        expected_length: Some(artifact.payload_length),
                        offset: range.offset + entry.offset,
                        remaining: u64::from(entry.compressed_len),
                        context: query,
                        require_execution: true,
                    },
                    &index,
                    block..block + 1,
                    Some(DecodeAdmission {
                        memory: query.memory,
                        task: query.task,
                        max_header_bytes: reader.config.max_document_header_bytes.get(),
                    }),
                    |text| {
                        select_records(
                            text,
                            bounds,
                            ids,
                            budget,
                            max_record_bytes,
                            query,
                            embeddings,
                        )
                    },
                )?
            } else {
                let decoder = match &mut decoder {
                    Some(decoder) => decoder,
                    None => decoder.insert(crate::build_memory::decoder::BlockDecoder::new(
                        Some(query.memory),
                        Some(query.task),
                    )?),
                };
                let body = blocks::load_block(
                    &source,
                    cache,
                    range.offset,
                    &entry,
                    decoder,
                    Some(query.memory),
                    &mut reads,
                )?;
                select_block_records(&body, bounds, ids, budget, query, embeddings)?
            };
            selection.peak_document_bytes = selection
                .peak_document_bytes
                .max(selection.bytes.saturating_add(part.peak_document_bytes));
            selection.bytes = selection
                .bytes
                .checked_add(part.bytes)
                .ok_or_else(|| invalid("byte count overflow"))?;
            if selection.documents.len() + part.documents.len() > selection.documents.capacity() {
                return Err(invalid("block selected more documents than requested"));
            }
            selection.documents.extend(part.documents);
        }
        if embeddings
            && artifact.vector_storage.is_deduplicated()
            && !artifact.vector_quantization.drops_raw_vectors()
            && !selection.documents.is_empty()
        {
            let wanted_ids: BTreeSet<&str> = selection
                .documents
                .iter()
                .map(|doc| doc.id.as_str())
                .collect();
            let mut external = artifact.read_external_embeddings_by_ids(
                segment,
                reader.manifest.embedding_dimension,
                Some(&wanted_ids),
                Some(query.task),
            )?;
            let limit = reader.config.max_hydrated_bytes.get();
            for document in &mut selection.documents {
                if document.embedding.is_none()
                    && let Some(embedding) = external.remove(&document.id)
                {
                    let vector_bytes = (embedding.len() * std::mem::size_of::<f32>()) as u64;
                    let previous_used = used.saturating_add(selection.bytes);
                    let total = previous_used.saturating_add(vector_bytes);
                    if total > limit {
                        return Err(ResourceBudgetError {
                            resource: ResourceBudgetKind::MemoryBytes,
                            scope: ResourceBudgetScope::Operator,
                            owner: "search hydration".to_string(),
                            memory_class: None,
                            requested: vector_bytes,
                            used: previous_used,
                            budget: limit,
                            budget_option: hawdb_core::ResourceBudgetOption::SearchOutOfCoreConfigMaxHydratedBytes,
                            message: format!(
                                "search hydration requires {total} bytes, exceeding {limit}"
                            ),
                            retryable: false,
                        }
                        .into());
                    }
                    selection
                        ._memory
                        .grow(usize::try_from(vector_bytes).unwrap_or(usize::MAX))?;
                    selection.bytes = selection.bytes.saturating_add(vector_bytes);
                    selection.peak_document_bytes =
                        selection.peak_document_bytes.max(selection.bytes);
                    document.document.embedding = Some(embedding);
                }
            }
        }
        Ok(selection)
    })();
    reads.record(metrics);
    let selection = result?;
    metrics.peak_segment_document_bytes = metrics
        .peak_segment_document_bytes
        .max(selection.peak_document_bytes);
    Ok(selection)
}

/// [`select_records`] over one buffered block of binary records (#1917):
/// records are parsed in place, and only the selected ones are decoded,
/// charged like [`decode_record`].
fn select_block_records(
    body: &[u8],
    bounds: Bounds<'_>,
    ids: &BTreeSet<String>,
    budget: HydrationBudget,
    query: QueryContext<'_>,
    embeddings: bool,
) -> Result<Selection> {
    let remaining = budget
        .limit
        .checked_sub(budget.used)
        .ok_or_else(|| invalid("hydration byte budget exhausted"))?;
    let mut selected = Selection {
        documents: Vec::new(),
        bytes: 0,
        peak_document_bytes: 0,
        _memory: query.memory.reserve(0)?,
    };
    crate::out_of_core::content_blocks::records::scan(body, bounds, |record| {
        query.checkpoint()?;
        // Text-only hits hold no vector, so they are not charged for it.
        let bytes = record.document_bytes()
            - if embeddings {
                0
            } else {
                (record.dimension() * size_of::<f32>()) as u64
            };
        selected.peak_document_bytes = selected
            .peak_document_bytes
            .max(selected.bytes.saturating_add(bytes));
        if !ids.contains(record.id) {
            return Ok(());
        }
        let decoded = add(
            size_of::<Document>(),
            add(
                usize::try_from(bytes).map_err(|_| invalid("record size overflow"))?,
                mul(record.metadata_count(), MAP_ENTRY_BYTES)?,
            )?,
        )?;
        let memory = query.memory.reserve(decoded)?;
        let document = Document {
            document: record.decode(embeddings)?,
            _memory: Some(memory),
        };
        let previous_bytes = selected.bytes;
        selected.bytes = selected
            .bytes
            .checked_add(bytes)
            .ok_or_else(|| invalid("byte count overflow"))?;
        if selected.bytes > remaining {
            return Err(ResourceBudgetError {
                resource: ResourceBudgetKind::MemoryBytes,
                scope: ResourceBudgetScope::Operator,
                owner: "search hydration".into(),
                memory_class: None,
                requested: bytes,
                used: budget.used.saturating_add(previous_bytes),
                budget: budget.limit,
                budget_option:
                    hawdb_core::ResourceBudgetOption::SearchOutOfCoreConfigMaxHydratedBytes,
                message: "selected documents exceed hydration byte budget".into(),
                retryable: false,
            }
            .into());
        }
        if selected.documents.len() == selected.documents.capacity() {
            let required = add(selected.documents.len(), 1)?;
            let capacity = required.max(selected.documents.capacity().saturating_mul(2));
            reserve_capacity(&mut selected.documents, capacity, &mut selected._memory)?;
        }
        selected.documents.push(document);
        Ok(())
    })?;
    query.checkpoint()?;
    Ok(selected)
}

fn select_records(
    text: &mut dyn BufRead,
    segment: Bounds<'_>,
    ids: &BTreeSet<String>,
    budget: HydrationBudget,
    max_record_bytes: u64,
    query: QueryContext<'_>,
    embeddings: bool,
) -> Result<Selection> {
    let remaining = budget
        .limit
        .checked_sub(budget.used)
        .ok_or_else(|| invalid("hydration byte budget exhausted"))?;
    let mut selected = Selection {
        documents: Vec::new(),
        bytes: 0,
        peak_document_bytes: 0,
        _memory: query.memory.reserve(0)?,
    };
    let mut line_memory = query.memory.reserve(0)?;
    let mut previous_memory = query.memory.reserve(0)?;
    let mut line = Vec::new();
    let mut previous = Vec::new();
    let mut count = 0usize;
    while read_record(
        text,
        &mut line,
        usize::try_from(max_record_bytes).unwrap_or(usize::MAX),
        query.task,
        &mut line_memory,
    )? {
        let record = std::str::from_utf8(&line).map_err(|_| invalid("invalid record UTF-8"))?;
        let record = match record.strip_suffix('\n') {
            Some(record) => record.strip_suffix('\r').unwrap_or(record),
            None => record,
        };
        if record.is_empty() || record == "HAWDB_SEARCH_SEGMENT_V1" {
            continue;
        }
        // Only the selected records are decoded (#1611). Every record still
        // proves the segment's order, bounds and count from its id; the
        // checksummed range already fences the bytes of the others.
        let summary = summarize_record(record, query)?;
        if count == 0 && summary.id != segment.first {
            return Err(invalid("document bounds do not match its descriptor"));
        }
        if count != 0 && previous.as_slice() >= summary.id.as_bytes() {
            return Err(invalid("documents are not strictly ordered"));
        }
        count = add(count, 1)?;
        if count > segment.count {
            return Err(invalid("document count exceeds its descriptor"));
        }
        previous.clear();
        reserve_capacity(&mut previous, summary.id.len(), &mut previous_memory)?;
        previous.extend_from_slice(summary.id.as_bytes());
        // Text-only hits hold no vector, so they are not charged for it.
        let bytes = if embeddings {
            summary.bytes
        } else {
            summary.bytes - summary.vector
        };
        selected.peak_document_bytes = selected
            .peak_document_bytes
            .max(selected.bytes.saturating_add(bytes));
        if ids.contains(&summary.id) {
            let document = decode_record(record, query, embeddings)?;
            debug_assert_eq!(search_document_bytes(&document), bytes);
            let previous_bytes = selected.bytes;
            selected.bytes = selected
                .bytes
                .checked_add(bytes)
                .ok_or_else(|| invalid("byte count overflow"))?;
            if selected.bytes > remaining {
                return Err(ResourceBudgetError {
                    resource: ResourceBudgetKind::MemoryBytes,
                    scope: ResourceBudgetScope::Operator,
                    owner: "search hydration".into(),
                    memory_class: None,
                    requested: bytes,
                    used: budget.used.saturating_add(previous_bytes),
                    budget: budget.limit,
                    budget_option:
                        hawdb_core::ResourceBudgetOption::SearchOutOfCoreConfigMaxHydratedBytes,
                    message: "selected documents exceed hydration byte budget".into(),
                    retryable: false,
                }
                .into());
            }
            if selected.documents.len() == selected.documents.capacity() {
                // Grow geometrically only when full, never on every push.
                let required = add(selected.documents.len(), 1)?;
                let capacity = required.max(selected.documents.capacity().saturating_mul(2));
                reserve_capacity(&mut selected.documents, capacity, &mut selected._memory)?;
            }
            selected.documents.push(document);
        }
    }
    if count != segment.count || previous.as_slice() != segment.last.as_bytes() {
        return Err(invalid(
            "document count or bounds do not match its descriptor",
        ));
    }
    query.checkpoint()?;
    Ok(selected)
}

fn hex_size(raw: &str) -> Result<usize> {
    if !raw.len().is_multiple_of(2) {
        return Err(invalid("invalid hex string length"));
    }
    Ok(raw.len() / 2)
}
/// A record's document id and the [`search_document_bytes`] its decoded
/// document would have, read without decoding its title, content, vector or
/// metadata.
struct RecordSummary {
    id: String,
    bytes: u64,
    /// The share of `bytes` that is the record's vector.
    vector: u64,
}

fn summarize_record(record: &str, query: QueryContext<'_>) -> Result<RecordSummary> {
    query.checkpoint()?;
    let mut fields = record.split('\t');
    let (Some("doc"), Some(id), Some(title), Some(content), Some(embedding), Some(metadata), None) = (
        fields.next(),
        fields.next(),
        fields.next(),
        fields.next(),
        fields.next(),
        fields.next(),
        fields.next(),
    ) else {
        return Err(invalid("invalid document record"));
    };
    // Counting separators bytewise keeps a text-encoded vector cheap to skip.
    let dimension = if embedding.is_empty() {
        0
    } else {
        embedding.bytes().filter(|byte| *byte == b',').count() + 1
    };
    let mut bytes = add(
        add(hex_size(id)?, hex_size(title)?)?,
        add(hex_size(content)?, mul(dimension, size_of::<f32>())?)?,
    )?;
    if !metadata.is_empty() {
        for (index, pair) in metadata.split(';').enumerate() {
            if index.is_multiple_of(1024) {
                query.checkpoint()?;
            }
            let (key, value) = pair
                .split_once('=')
                .ok_or_else(|| invalid("invalid metadata pair"))?;
            bytes = add(bytes, add(hex_size(key)?, hex_size(value)?)?)?;
        }
    }
    Ok(RecordSummary {
        id: decode_hex(id, query)?,
        bytes: bytes as u64,
        vector: mul(dimension, size_of::<f32>())? as u64,
    })
}

/// Decodes one record. Without `embeddings` the decimal-text vector is left
/// unparsed and the document carries none: text-only hits never score it.
fn decode_record(record: &str, query: QueryContext<'_>, embeddings: bool) -> Result<Document> {
    query.checkpoint()?;
    let mut fields = record.split('\t');
    let (Some("doc"), Some(id), Some(title), Some(content), Some(embedding), Some(metadata), None) = (
        fields.next(),
        fields.next(),
        fields.next(),
        fields.next(),
        fields.next(),
        fields.next(),
        fields.next(),
    ) else {
        return Err(invalid("invalid document record"));
    };
    let dimension = if embedding.is_empty() || !embeddings {
        0
    } else {
        embedding.split(',').count()
    };
    let mut bytes = add(
        size_of::<Document>(),
        add(
            add(hex_size(id)?, hex_size(title)?)?,
            add(hex_size(content)?, mul(dimension, size_of::<f32>())?)?,
        )?,
    )?;
    if !metadata.is_empty() {
        for (index, pair) in metadata.split(';').enumerate() {
            if index.is_multiple_of(1024) {
                query.checkpoint()?;
            }
            let (key, value) = pair
                .split_once('=')
                .ok_or_else(|| invalid("invalid metadata pair"))?;
            bytes = add(
                bytes,
                add(MAP_ENTRY_BYTES, add(hex_size(key)?, hex_size(value)?)?)?,
            )?;
        }
    }
    let memory = query.memory.reserve(bytes)?;
    let mut vector = Vec::with_capacity(dimension);
    if vector.capacity() != dimension {
        return Err(invalid("vector decode exceeded admission"));
    }
    if dimension != 0 {
        for (index, raw) in embedding.split(',').enumerate() {
            if index.is_multiple_of(1024) {
                query.checkpoint()?;
            }
            vector.push(
                raw.parse::<f32>()
                    .map_err(|_| invalid("invalid embedding value"))?,
            );
        }
    }
    let mut values = BTreeMap::new();
    if !metadata.is_empty() {
        for pair in metadata.split(';') {
            let (key, value) = pair.split_once('=').expect("metadata pairs were validated");
            values.insert(decode_hex(key, query)?, decode_hex(value, query)?);
        }
    }
    let document = SearchDocument {
        id: decode_hex(id, query)?,
        title: decode_hex(title, query)?,
        content: decode_hex(content, query)?,
        embedding: (dimension != 0).then_some(vector),
        metadata: values,
    };
    query.checkpoint()?;
    Ok(Document {
        document,
        _memory: Some(memory),
    })
}

fn decode_hex(raw: &str, query: QueryContext<'_>) -> Result<String> {
    let mut bytes = Vec::with_capacity(hex_size(raw)?);
    if bytes.capacity() != raw.len() / 2 {
        return Err(invalid("string decode exceeded admission"));
    }
    for (index, pair) in raw.as_bytes().as_chunks::<2>().0.iter().enumerate() {
        if index.is_multiple_of(1024) {
            query.checkpoint()?;
        }
        let nibble = |byte| match byte {
            b'0'..=b'9' => Ok(byte - b'0'),
            b'a'..=b'f' => Ok(byte - b'a' + 10),
            b'A'..=b'F' => Ok(byte - b'A' + 10),
            _ => Err(invalid("invalid hex string")),
        };
        bytes.push((nibble(pair[0])? << 4) | nibble(pair[1])?);
    }
    String::from_utf8(bytes).map_err(|_| invalid("invalid decoded UTF-8"))
}
