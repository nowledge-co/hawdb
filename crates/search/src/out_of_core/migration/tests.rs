// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

use super::*;
use crate::out_of_core::generation_writer::{
    SearchOutOfCoreGenerationBuildOptions, SearchOutOfCoreGenerationWriter,
};
use crate::{
    SearchDocument, SearchHitHydration, SearchMode, SearchOutOfCoreConfig, SearchOutOfCoreReader,
    SearchQueryOptions, VectorSearchExecutionOptions,
};
use hawdb_core::StorageFormatError;
use std::collections::BTreeMap;
use std::path::PathBuf;

struct TempDir(PathBuf);

impl TempDir {
    fn new(name: &str) -> Self {
        let path = std::env::temp_dir().join(format!(
            "hawdb-phase-c-migration-{name}-{}",
            hawdb_core::generate_uuidv7().unwrap()
        ));
        std::fs::create_dir_all(&path).unwrap();
        Self(path)
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn sample_documents(count: usize, dim: usize) -> Vec<SearchDocument> {
    (0..count)
        .map(|i| {
            let mut embedding = Vec::with_capacity(dim);
            for d in 0..dim {
                let angle = ((i * 31 + d * 17) as f32) * 0.013;
                embedding.push(angle.sin() + (d as f32 + 1.0) * 0.001);
            }
            let mut metadata = BTreeMap::new();
            metadata.insert(
                "space_id".to_string(),
                if i % 3 == 0 {
                    "alpha".to_string()
                } else {
                    "beta".to_string()
                },
            );
            metadata.insert(
                "kind".to_string(),
                if i % 2 == 0 {
                    "memory".to_string()
                } else {
                    "note".to_string()
                },
            );
            metadata.insert("tag".to_string(), format!("topic-{:02}", i % 8));
            metadata.insert(
                "summary".to_string(),
                format!(
                    "Embedded database compression and stability verification document number {i} in space {}",
                    if i % 3 == 0 { "alpha" } else { "beta" }
                ),
            );
            SearchDocument {
                id: format!("doc:{i:04}"),
                title: format!("Document Title {i:04}"),
                content: format!(
                    "HawDB embedded search document {i} testing block metadata compression, \
                     compact bitset postings, and deduplicated vector storage with topic {:02}.",
                    i % 8
                ),
                embedding: Some(embedding),
                metadata,
            }
        })
        .collect()
}

fn build_projection(
    root: &Path,
    docs: &[SearchDocument],
    format: SearchOutOfCoreStorageFormat,
    backend: Option<hawdb_core::VectorIndexBackend>,
) {
    let mut options = SearchOutOfCoreGenerationBuildOptions {
        storage_format: format,
        vector_backend: backend,
        ..Default::default()
    };
    options.source_graph_commit_epoch = Some(10);
    let mut writer = SearchOutOfCoreGenerationWriter::create(root, options).unwrap();
    for doc in docs {
        writer.push(doc.clone()).unwrap();
    }
    writer.finish().unwrap();
}

fn query_options(limit: usize, metadata_filters: BTreeMap<String, String>) -> SearchQueryOptions {
    SearchQueryOptions {
        limit,
        offset: 0,
        rank_window: None,
        fusion_weights: crate::SearchFusionWeights::default(),
        metadata_filters,
        policy_epoch: None,
    }
}

fn exact_execution() -> SearchOutOfCoreExecutionContext<'static> {
    SearchOutOfCoreExecutionContext {
        compressed_vector_search_mode: crate::CompressedVectorSearchMode::Disabled,
        vector_execution_options: VectorSearchExecutionOptions::default().with_exact_search(),
        ..Default::default()
    }
}

fn assert_documents_bit_exact(actual: &[SearchDocument], expected: &[SearchDocument]) {
    assert_eq!(actual.len(), expected.len());
    for (a, e) in actual.iter().zip(expected.iter()) {
        assert_eq!(a.id, e.id);
        assert_eq!(a.title, e.title);
        assert_eq!(a.content, e.content);
        assert_eq!(a.metadata, e.metadata);
        match (&a.embedding, &e.embedding) {
            (Some(av), Some(ev)) => {
                assert_eq!(av.len(), ev.len());
                for (x, y) in av.iter().zip(ev.iter()) {
                    assert_eq!(
                        x.to_bits(),
                        y.to_bits(),
                        "embedding bit mismatch for {}",
                        e.id
                    );
                }
            }
            (None, None) => {}
            _ => panic!("embedding presence mismatch for {}", e.id),
        }
    }
}

#[test]
fn wave_c2_metadata_blocks_and_compact_postings_shrink_disk_and_preserve_queries() {
    let docs = sample_documents(64, 32);
    let legacy_dir = TempDir::new("c2-legacy");
    let blocks_dir = TempDir::new("c2-blocks");

    build_projection(
        &legacy_dir.0,
        &docs,
        SearchOutOfCoreStorageFormat::Compatible,
        Some(hawdb_core::VectorIndexBackend::default()),
    );
    build_projection(
        &blocks_dir.0,
        &docs,
        SearchOutOfCoreStorageFormat::MetadataBlocks,
        Some(hawdb_core::VectorIndexBackend::default()),
    );

    let legacy_reader = SearchOutOfCoreReader::open(&legacy_dir.0).unwrap();
    let blocks_reader = SearchOutOfCoreReader::open(&blocks_dir.0).unwrap();

    assert_eq!(legacy_reader.manifest.min_reader_version, 3);
    assert_eq!(
        blocks_reader.manifest.min_reader_version,
        manifest_version::METADATA_BLOCKS_VERSION
    );

    // Verify metadata + postings artifact is smaller on disk with HDMBLK01 + HDPOST03.
    let legacy_meta_bytes: u64 = legacy_reader
        .manifest
        .segments
        .iter()
        .map(|s| s.metadata_payload_len)
        .sum();
    let blocks_meta_bytes: u64 = blocks_reader
        .manifest
        .segments
        .iter()
        .map(|s| s.metadata_payload_len)
        .sum();
    assert!(
        blocks_meta_bytes < legacy_meta_bytes,
        "expected HDMBLK01+HDPOST03 ({blocks_meta_bytes} B) < legacy stream1+HDPOST02 ({legacy_meta_bytes} B)"
    );

    // Older reader (v4) must fail closed with UnsupportedStorageFormat.
    let selector_bytes = std::fs::read(blocks_dir.0.join(OUT_OF_CORE_MANIFEST_FILE)).unwrap();
    let err = manifest_version::check_reader_version(&selector_bytes, 4).unwrap_err();
    assert!(
        matches!(
            err,
            HawDBError::UnsupportedStorageFormat(StorageFormatError::UnsupportedVersion {
                found: 5,
                supported: 4,
                ..
            })
        ),
        "unexpected error: {err:?}"
    );

    // Full document hydration parity.
    let all_ids: Vec<String> = docs.iter().map(|d| d.id.clone()).collect();
    let hydrated = blocks_reader.hydrate_documents(&all_ids).unwrap();
    assert_documents_bit_exact(&hydrated.documents, &docs);

    // Text search + metadata Eq filter + residual filter parity.
    let mut filters = BTreeMap::new();
    filters.insert("space_id".to_string(), "alpha".to_string());
    filters.insert("tag".to_string(), "topic-00".to_string());
    let query = query_options(20, filters);
    let legacy_hits = legacy_reader
        .search_hits(
            "compression stability",
            None,
            SearchMode::Text,
            query.clone(),
            SearchOutOfCoreExecutionContext::default(),
            SearchHitHydration::Metadata,
        )
        .unwrap();
    let blocks_hits = blocks_reader
        .search_hits(
            "compression stability",
            None,
            SearchMode::Text,
            query,
            SearchOutOfCoreExecutionContext::default(),
            SearchHitHydration::Metadata,
        )
        .unwrap();
    assert!(!blocks_hits.result.hits.is_empty());
    let legacy_ids: Vec<&str> = legacy_hits
        .result
        .hits
        .iter()
        .map(|h| h.id.as_str())
        .collect();
    let blocks_ids: Vec<&str> = blocks_hits
        .result
        .hits
        .iter()
        .map(|h| h.id.as_str())
        .collect();
    assert_eq!(blocks_ids, legacy_ids);
}

#[cfg(feature = "vector-search")]
#[test]
fn wave_c3_compact_deduplicated_cuts_vector_disk_footprint_and_preserves_bit_exact_vectors() {
    let docs = sample_documents(64, 256);
    let legacy_dir = TempDir::new("c3-legacy");
    let compact_dir = TempDir::new("c3-compact");

    build_projection(
        &legacy_dir.0,
        &docs,
        SearchOutOfCoreStorageFormat::Compatible,
        Some(hawdb_core::VectorIndexBackend::default()),
    );
    build_projection(
        &compact_dir.0,
        &docs,
        SearchOutOfCoreStorageFormat::CompactDeduplicated,
        Some(hawdb_core::VectorIndexBackend::default()),
    );

    let legacy_reader = SearchOutOfCoreReader::open(&legacy_dir.0).unwrap();
    let compact_reader = SearchOutOfCoreReader::open(&compact_dir.0).unwrap();

    assert_eq!(
        compact_reader.manifest.min_reader_version,
        manifest_version::COMPACT_VECTOR_STORAGE_VERSION
    );

    let legacy_total = manifest_artifact_bytes(&legacy_reader.manifest);
    let compact_total = manifest_artifact_bytes(&compact_reader.manifest);
    let legacy_vec_sidecar: u64 = legacy_reader
        .manifest
        .segments
        .iter()
        .map(|s| s.vector_payload_len)
        .sum();
    let compact_vec_sidecar: u64 = compact_reader
        .manifest
        .segments
        .iter()
        .map(|s| s.vector_payload_len)
        .sum();
    let legacy_content: u64 = legacy_reader
        .manifest
        .segments
        .iter()
        .map(|s| s.payload_len)
        .sum();
    let compact_content: u64 = compact_reader
        .manifest
        .segments
        .iter()
        .map(|s| s.payload_len)
        .sum();

    assert!(
        compact_total * 10 < legacy_total * 6,
        "expected >40% total disk reduction even with 2-doc test segments: compact={compact_total} B vs legacy={legacy_total} B"
    );
    assert!(
        compact_vec_sidecar * 10 < legacy_vec_sidecar,
        "expected >90% vector sidecar reduction (HDVSEG03): compact={compact_vec_sidecar} B vs legacy={legacy_vec_sidecar} B"
    );
    assert!(
        compact_content * 5 < legacy_content,
        "expected >80% content block reduction (no duplicate f32): compact={compact_content} B vs legacy={legacy_content} B"
    );

    // Bit-exact hydration of every document & embedding.
    let all_ids: Vec<String> = docs.iter().map(|d| d.id.clone()).collect();
    let hydrated = compact_reader.hydrate_documents(&all_ids).unwrap();
    assert_documents_bit_exact(&hydrated.documents, &docs);

    // Exact scalar vector scan (via HDVSEG03 + HDANN002 mmap) matches legacy bit-for-bit.
    let query_vec = docs[7].embedding.as_deref().unwrap();
    let exact_query = query_options(10, BTreeMap::new());
    let exact_exec = exact_execution();
    let legacy_exact = legacy_reader
        .search_hits(
            "",
            Some(query_vec),
            SearchMode::Vector,
            exact_query.clone(),
            exact_exec,
            SearchHitHydration::Metadata,
        )
        .unwrap();
    let compact_exact = compact_reader
        .search_hits(
            "",
            Some(query_vec),
            SearchMode::Vector,
            exact_query.clone(),
            exact_exec,
            SearchHitHydration::Metadata,
        )
        .unwrap();
    assert_eq!(compact_exact.result.hits.len(), 10);
    assert_eq!(compact_exact.result.hits[0].id, docs[7].id);
    for (c, l) in compact_exact
        .result
        .hits
        .iter()
        .zip(legacy_exact.result.hits.iter())
    {
        assert_eq!(c.id, l.id);
        assert_eq!(c.vector_score.to_bits(), l.vector_score.to_bits());
    }

    // DiskANN vector search + hybrid search parity.
    let compact_hybrid = compact_reader
        .search_hits(
            "compression stability",
            Some(query_vec),
            SearchMode::Hybrid,
            query_options(10, BTreeMap::new()),
            SearchOutOfCoreExecutionContext::default(),
            SearchHitHydration::Documents,
        )
        .unwrap();
    assert!(!compact_hybrid.result.hits.is_empty());

    // RaBitQ backend fallback: CompactDeduplicated still drops HDCBLK01 embeddings
    // while retaining HDVSEG02 raw rows as the single canonical vector copy.
    let rabitq_dir = TempDir::new("c3-rabitq");
    build_projection(
        &rabitq_dir.0,
        &docs,
        SearchOutOfCoreStorageFormat::CompactDeduplicated,
        None,
    );
    let rabitq_reader = SearchOutOfCoreReader::open(&rabitq_dir.0).unwrap();
    let rabitq_hydrated = rabitq_reader.hydrate_documents(&all_ids).unwrap();
    assert_documents_bit_exact(&rabitq_hydrated.documents, &docs);
    let rabitq_exact = rabitq_reader
        .search_hits(
            "",
            Some(query_vec),
            SearchMode::Vector,
            exact_query,
            exact_exec,
            SearchHitHydration::Metadata,
        )
        .unwrap();
    assert_eq!(rabitq_exact.result.hits[0].id, docs[7].id);
}

#[test]
fn migration_refuses_without_authorization_and_refuses_future_versions() {
    let docs = sample_documents(16, 32);
    let dir = TempDir::new("mig-auth-refusal");
    build_projection(
        &dir.0,
        &docs,
        SearchOutOfCoreStorageFormat::Compatible,
        Some(hawdb_core::VectorIndexBackend::default()),
    );

    let reader = SearchOutOfCoreReader::open(&dir.0).unwrap();
    let before_selector = std::fs::read(dir.0.join(OUT_OF_CORE_MANIFEST_FILE)).unwrap();

    // Unauthorized one-way upgrade must fail without touching disk.
    let err = reader
        .migrate_storage_format(&SearchStorageMigrationOptions::new(
            SearchOutOfCoreStorageFormat::CompactDeduplicated,
            false,
        ))
        .unwrap_err();
    assert!(
        err.to_string().contains("authorize_one_way_upgrade"),
        "unexpected error: {err:?}"
    );
    assert_eq!(
        std::fs::read(dir.0.join(OUT_OF_CORE_MANIFEST_FILE)).unwrap(),
        before_selector
    );

    // A future incompatible manifest version must fail closed before reading/mutating.
    let mut future_body = reader.manifest.clone();
    future_body.min_reader_version = 99;
    future_body.format_version = 99;
    let body_bytes = serde_json::to_vec(&future_body).unwrap();
    let envelope = serde_json::to_vec(&SearchOutOfCoreManifestEnvelope {
        body: future_body,
        checksum: checksum_bytes(&body_bytes),
    })
    .unwrap();
    std::fs::write(dir.0.join(OUT_OF_CORE_MANIFEST_FILE), &envelope).unwrap();
    let open_err = SearchOutOfCoreReader::open(&dir.0).unwrap_err();
    assert!(
        matches!(
            open_err,
            HawDBError::UnsupportedStorageFormat(StorageFormatError::UnsupportedVersion {
                found: 99,
                ..
            })
        ),
        "expected UnsupportedStorageFormat, got: {open_err:?}"
    );
    assert_eq!(
        std::fs::read(dir.0.join(OUT_OF_CORE_MANIFEST_FILE)).unwrap(),
        envelope,
        "failed open must not overwrite or recreate the store"
    );
}

#[cfg(feature = "vector-search")]
#[test]
fn authorized_migration_preserves_all_data_and_survives_interruption() {
    let docs = sample_documents(48, 128);
    let dir = TempDir::new("mig-e2e");
    build_projection(
        &dir.0,
        &docs,
        SearchOutOfCoreStorageFormat::Compatible,
        Some(hawdb_core::VectorIndexBackend::default()),
    );

    let reader =
        SearchOutOfCoreReader::open_with_config(&dir.0, SearchOutOfCoreConfig::default()).unwrap();
    assert_eq!(reader.manifest.min_reader_version, 3);
    let original_generation = reader.manifest.generation;

    // 1. Interrupted migration must fail closed and leave original generation intact.
    inject_fail_before_publish(true);
    let interrupted = reader.migrate_storage_format(&SearchStorageMigrationOptions::new(
        SearchOutOfCoreStorageFormat::CompactDeduplicated,
        true,
    ));
    assert!(interrupted.is_err());

    let after_interrupt = SearchOutOfCoreReader::open(&dir.0).unwrap();
    assert_eq!(after_interrupt.manifest.generation, original_generation);
    assert_eq!(after_interrupt.manifest.min_reader_version, 3);
    let all_ids: Vec<String> = docs.iter().map(|d| d.id.clone()).collect();
    assert_documents_bit_exact(
        &after_interrupt
            .hydrate_documents(&all_ids)
            .unwrap()
            .documents,
        &docs,
    );

    // 2. Retry authorized migration to CompactDeduplicated succeeds and shrinks disk.
    let report = after_interrupt
        .migrate_storage_format(&SearchStorageMigrationOptions::new(
            SearchOutOfCoreStorageFormat::CompactDeduplicated,
            true,
        ))
        .unwrap();
    assert!(report.migrated);
    assert_eq!(report.previous_min_reader_version, 3);
    assert_eq!(
        report.new_min_reader_version,
        manifest_version::COMPACT_VECTOR_STORAGE_VERSION
    );
    assert!(report.new_generation > report.previous_generation);
    assert_eq!(report.document_count, docs.len());
    assert!(
        report.new_disk_bytes * 10 < report.previous_disk_bytes * 7,
        "expected >30% total disk reduction on 48x128-dim test segments: before={} B, after={} B",
        report.previous_disk_bytes,
        report.new_disk_bytes
    );

    // 3. Reopened migrated projection preserves every document, vector, and query result.
    let migrated = SearchOutOfCoreReader::open(&dir.0).unwrap();
    assert_eq!(
        migrated.manifest.min_reader_version,
        manifest_version::COMPACT_VECTOR_STORAGE_VERSION
    );
    assert_documents_bit_exact(
        &migrated.hydrate_documents(&all_ids).unwrap().documents,
        &docs,
    );
    let query_vec = docs[5].embedding.as_deref().unwrap();
    let hits = migrated
        .search_hits(
            "",
            Some(query_vec),
            SearchMode::Vector,
            query_options(5, BTreeMap::new()),
            exact_execution(),
            SearchHitHydration::Metadata,
        )
        .unwrap();
    assert_eq!(hits.result.hits[0].id, docs[5].id);

    // 4. Re-running migration when already at target format is a no-op.
    let noop = migrated
        .migrate_storage_format(&SearchStorageMigrationOptions::new(
            SearchOutOfCoreStorageFormat::CompactDeduplicated,
            true,
        ))
        .unwrap();
    assert!(!noop.migrated);
    assert_eq!(noop.previous_generation, noop.new_generation);
}
