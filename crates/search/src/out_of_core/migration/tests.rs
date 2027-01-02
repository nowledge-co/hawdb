// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

use super::*;
use crate::out_of_core::generation_writer::{
    SearchOutOfCoreGenerationBuildOptions, SearchOutOfCoreGenerationWriter,
};
#[cfg(feature = "vector-search")]
use crate::VectorSearchExecutionOptions;
use crate::{SearchDocument, SearchOutOfCoreConfig, SearchOutOfCoreReader};
#[cfg(any(feature = "full-text-search", feature = "vector-search"))]
use crate::{SearchHitHydration, SearchMode, SearchQueryOptions};
use hawdb_core::{RuntimeMemoryReservation, StorageFormatError};
use std::collections::BTreeMap;
use std::path::PathBuf;

struct TempDir(PathBuf);

fn seed_test_branch_head(graph_dir: &Path) -> String {
    use hawdb_storage::branch_head::{ActiveWalIdentity, BranchHead};
    use hawdb_storage::immutable_object::{ObjectKind, ObjectReference};
    std::fs::create_dir_all(graph_dir).unwrap();
    let project_id = hawdb_core::generate_uuidv7().unwrap();
    let branch_id = hawdb_core::generate_uuidv7().unwrap();
    let head = BranchHead {
        project_id: *project_id.as_bytes(),
        branch_id: *branch_id.as_bytes(),
        physical_generation: 1,
        sealed_root: ObjectReference::for_bytes(ObjectKind::SealedRoot, 1, b"test-migration-root"),
        logical_commit_epoch: 10,
        active_wal: ActiveWalIdentity {
            generation: 1,
            replay_start_lsn: 0,
            byte_length: 0,
            sha256: hawdb_integrity::sha256(b""),
        },
    };
    std::fs::write(graph_dir.join("branch.head"), head.encode().unwrap()).unwrap();
    format!("branch:{project_id}:{branch_id}")
}

fn paired_graph_dir(search_root: &Path) -> PathBuf {
    search_root
        .parent()
        .expect("TempDir search root must have parent")
        .join("graph")
}

impl TempDir {
    fn new(name: &str) -> Self {
        let base = std::env::temp_dir().join(format!(
            "hawdb-phase-c-migration-{name}-{}",
            hawdb_core::generate_uuidv7().unwrap()
        ));
        let search_dir = base.join("search");
        let graph_dir = base.join("graph");
        std::fs::create_dir_all(&search_dir).unwrap();
        let owner = seed_test_branch_head(&graph_dir);
        crate::projection_ownership::record_graph_binding_if_absent(&search_dir, &owner).unwrap();
        Self(search_dir)
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        if let Some(base) = self.0.parent() {
            let _ = std::fs::remove_dir_all(base);
        }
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

fn open_migrated(
    root: &Path,
    options: &SearchStorageMigrationOptions,
) -> Result<(SearchOutOfCoreReader, SearchStorageMigrationReport)> {
    open_migrated_with_policy(root, options, crate::SearchLexicalSourcePolicy::default())
}

fn open_migrated_with_policy(
    root: &Path,
    options: &SearchStorageMigrationOptions,
    policy: crate::SearchLexicalSourcePolicy,
) -> Result<(SearchOutOfCoreReader, SearchStorageMigrationReport)> {
    open_with_compaction_policy(root, options, policy, false)
}

fn compact_migrated(
    root: &Path,
    options: &SearchStorageMigrationOptions,
) -> Result<(SearchOutOfCoreReader, SearchStorageMigrationReport)> {
    open_with_compaction_policy(
        root,
        options,
        crate::SearchLexicalSourcePolicy::default(),
        true,
    )
}

fn open_with_compaction_policy(
    root: &Path,
    options: &SearchStorageMigrationOptions,
    policy: crate::SearchLexicalSourcePolicy,
    compact: bool,
) -> Result<(SearchOutOfCoreReader, SearchStorageMigrationReport)> {
    let graph_dir = paired_graph_dir(root);
    let graph_lease = hawdb_storage::ownership::DatabaseDirectoryLease::acquire(&graph_dir)
        .map_err(|error| HawDBError::Execution(format!("test graph lease failed: {error}")))?;
    let ownership =
        StartupMigrationOwnership::from_database_lease(&std::sync::Arc::new(graph_lease))?;
    let preflighted = preflight_storage_migration(
        root,
        SearchOutOfCoreConfig::default(),
        crate::SearchAnalyzerLexicon::default(),
        crate::SearchLexicalTermPolicy::default(),
        policy,
        options,
        ownership,
        compact,
    )?;
    preflighted.execute()
}

#[test]
fn preflight_keeps_graph_exclusive_until_execute_or_drop() {
    use hawdb_storage::ownership::DatabaseDirectoryLease;
    use std::sync::Arc;

    for execute in [false, true] {
        let projection = TempDir::new("retained-graph-projection");
        let graph_dir = paired_graph_dir(&projection.0);
        build_projection(
            &projection.0,
            &sample_documents(1, 4),
            SearchOutOfCoreStorageFormat::Compatible,
            None,
        );
        let lease = Arc::new(DatabaseDirectoryLease::acquire(&graph_dir).unwrap());
        let plan = preflight_startup_storage_migration(
            &projection.0,
            SearchOutOfCoreConfig::default(),
            crate::SearchAnalyzerLexicon::default(),
            crate::SearchLexicalSourcePolicy::default(),
            &SearchStorageMigrationOptions::new(SearchOutOfCoreStorageFormat::MetadataBlocks, true),
            StartupMigrationOwnership::from_database_lease(&lease).unwrap(),
        )
        .unwrap();
        drop(lease);
        assert!(
            DatabaseDirectoryLease::acquire(&graph_dir).is_err(),
            "preflight released graph ownership"
        );
        if execute {
            drop(plan.execute().unwrap());
        } else {
            drop(plan);
        }
        DatabaseDirectoryLease::acquire(&graph_dir)
            .expect("completed or dropped plan releases graph");
    }
}

#[test]
fn startup_migration_keeps_the_model_that_produced_the_vectors() {
    let dir = TempDir::new("source-model");
    let source = SearchEmbeddingManifest {
        model: "source-model".into(),
        dimension: 4,
        version: Some("1".into()),
    };
    let mut writer = SearchOutOfCoreGenerationWriter::create(
        &dir.0,
        SearchOutOfCoreGenerationBuildOptions {
            embedding_manifest: Some(source.clone()),
            ..Default::default()
        },
    )
    .unwrap()
    .with_storage_format(SearchOutOfCoreStorageFormat::Compatible);
    let docs = sample_documents(1, 4);
    writer.push(docs[0].clone()).unwrap();
    writer.finish().unwrap();

    let mut options =
        SearchStorageMigrationOptions::new(SearchOutOfCoreStorageFormat::MetadataBlocks, true);
    options.build_options.embedding_manifest = Some(SearchEmbeddingManifest {
        model: "unrelated-model".into(),
        ..source.clone()
    });
    let (reader, _) = open_migrated(&dir.0, &options).unwrap();
    assert_eq!(reader.embedding_manifest(), Some(source));
    assert_documents_bit_exact(
        &reader
            .hydrate_documents(std::slice::from_ref(&docs[0].id))
            .unwrap()
            .documents,
        &docs,
    );
}

#[test]
fn startup_migration_keeps_host_lexical_source_limits() {
    let dir = TempDir::new("source-limits");
    let policy =
        crate::SearchLexicalSourcePolicy::new(std::num::NonZeroU64::new(6 * 1024 * 1024).unwrap())
            .unwrap();
    let mut docs = sample_documents(1, 4);
    docs[0].content = " ".repeat(5 * 1024 * 1024);
    let mut writer = SearchOutOfCoreGenerationWriter::create_with_source_policy(
        &dir.0,
        Default::default(),
        policy,
    )
    .unwrap()
    .with_storage_format(SearchOutOfCoreStorageFormat::Compatible);
    writer.push(docs[0].clone()).unwrap();
    writer.finish().unwrap();

    let options =
        SearchStorageMigrationOptions::new(SearchOutOfCoreStorageFormat::MetadataBlocks, true);
    let (reader, _) = open_migrated_with_policy(&dir.0, &options, policy).unwrap();
    assert_documents_bit_exact(
        &reader
            .hydrate_documents(std::slice::from_ref(&docs[0].id))
            .unwrap()
            .documents,
        &docs,
    );
}

#[test]
fn startup_migration_counts_the_files_in_each_selected_closure() {
    fn selected_bytes(root: &Path) -> u64 {
        let lease = SearchProjectionPublishLease::acquire(root).unwrap();
        consumer_producer_references(&lease)
            .unwrap()
            .artifacts
            .into_iter()
            .map(|(name, _)| std::fs::metadata(root.join(name)).unwrap().len())
            .sum()
    }

    let dir = TempDir::new("selected-bytes");
    let mut index = crate::SearchIndex::open(&dir.0).unwrap();
    index.upsert(sample_documents(1, 4).pop().unwrap()).unwrap();
    index.checkpoint().unwrap();
    drop(index);
    let before = selected_bytes(&dir.0);
    let options =
        SearchStorageMigrationOptions::new(SearchOutOfCoreStorageFormat::MetadataBlocks, true);
    let (_, report) = open_migrated(&dir.0, &options).unwrap();
    assert_eq!(report.previous_disk_bytes, before);
    assert_eq!(report.new_disk_bytes, selected_bytes(&dir.0));
}

fn build_projection(
    root: &Path,
    docs: &[SearchDocument],
    format: SearchOutOfCoreStorageFormat,
    backend: Option<hawdb_core::VectorIndexBackend>,
) {
    let mut options = SearchOutOfCoreGenerationBuildOptions {
        vector_backend: backend,
        ..Default::default()
    };
    options.source_graph_commit_epoch = Some(10);
    let mut writer = SearchOutOfCoreGenerationWriter::create(root, options)
        .unwrap()
        .with_storage_format(format);
    for doc in docs {
        writer.push(doc.clone()).unwrap();
    }
    writer.finish().unwrap();
}

#[cfg(any(feature = "full-text-search", feature = "vector-search"))]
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

#[cfg(feature = "vector-search")]
fn exact_execution() -> SearchOutOfCoreExecutionContext<'static> {
    SearchOutOfCoreExecutionContext {
        compressed_vector_search_mode: crate::CompressedVectorSearchMode::Disabled,
        vector_execution_options: VectorSearchExecutionOptions::default().with_exact_search(),
        ..Default::default()
    }
}

fn root_entry_names(root: &Path) -> Vec<String> {
    let mut names: Vec<String> = std::fs::read_dir(root)
        .unwrap()
        .map(|entry| entry.unwrap().file_name().to_string_lossy().into_owned())
        .filter(|name| {
            name != ".search_projection.publish.lock"
                && name != ".search_projection.access.lock"
                && name != crate::projection_ownership::GRAPH_BINDING_MARKER
        })
        .collect();
    names.sort();
    names
}

fn upsert_document(
    mutator: &mut crate::out_of_core::generation_writer::SearchOutOfCoreMutationWriter<'_>,
    doc: SearchDocument,
) -> Result<()> {
    let body = doc.content.into_bytes();
    let body_len = body.len() as u64;
    let header = crate::SearchDocumentHeader {
        id: doc.id,
        title: doc.title,
        embedding: doc.embedding,
        metadata: doc.metadata,
    };
    mutator.upsert_reader(
        header,
        std::io::Cursor::new(body),
        crate::SearchDocumentBody {
            bytes: body_len,
            expected_checksum: None,
        },
    )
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
    #[cfg(feature = "full-text-search")]
    {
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
    #[cfg(feature = "full-text-search")]
    {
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
    }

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
    let future_manifest_template = reader.manifest.clone();
    drop(reader);
    let before_selector = std::fs::read(dir.0.join(OUT_OF_CORE_MANIFEST_FILE)).unwrap();

    // Unauthorized one-way upgrade must fail without touching disk.
    let err = open_migrated(
        &dir.0,
        &SearchStorageMigrationOptions::new(
            SearchOutOfCoreStorageFormat::CompactDeduplicated,
            false,
        ),
    )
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
    let mut future_body = future_manifest_template;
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
    drop(reader);

    // 1. Interrupted migration must fail closed and leave original generation intact.
    inject_fail_before_publish(true);
    let interrupted = open_migrated(
        &dir.0,
        &SearchStorageMigrationOptions::new(
            SearchOutOfCoreStorageFormat::CompactDeduplicated,
            true,
        ),
    );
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
    drop(after_interrupt);

    // 2. Retry authorized migration to CompactDeduplicated succeeds and shrinks disk.
    let (migrated, report) = open_migrated(
        &dir.0,
        &SearchStorageMigrationOptions::new(
            SearchOutOfCoreStorageFormat::CompactDeduplicated,
            true,
        ),
    )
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

    // 3. Returned migrated projection preserves every document, vector, and query result.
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
    drop(migrated);

    // 4. Re-running migration when already at target format is a no-op.
    let (_, noop) = open_migrated(
        &dir.0,
        &SearchStorageMigrationOptions::new(
            SearchOutOfCoreStorageFormat::CompactDeduplicated,
            true,
        ),
    )
    .unwrap();
    assert!(!noop.migrated);
    assert_eq!(noop.previous_generation, noop.new_generation);
}

#[test]
fn build_options_preserves_exhaustive_struct_literal_compatibility() {
    let defaults = SearchOutOfCoreGenerationBuildOptions::default();
    // Compile-time guard: every pre-existing public field must construct and
    // destructure exhaustively without `..Default::default()`.
    let constructed = SearchOutOfCoreGenerationBuildOptions {
        max_documents: defaults.max_documents,
        max_logical_document_bytes: defaults.max_logical_document_bytes,
        max_spool_bytes: defaults.max_spool_bytes,
        max_record_bytes: defaults.max_record_bytes,
        max_delta_operations: defaults.max_delta_operations,
        max_delta_working_bytes: defaults.max_delta_working_bytes,
        max_content_documents: defaults.max_content_documents,
        max_content_artifact_bytes: defaults.max_content_artifact_bytes,
        max_segment_uncompressed_bytes: defaults.max_segment_uncompressed_bytes,
        max_segment_compressed_bytes: defaults.max_segment_compressed_bytes,
        max_generation_bytes: defaults.max_generation_bytes,
        max_descriptor_working_bytes: defaults.max_descriptor_working_bytes,
        max_metadata_fields: defaults.max_metadata_fields,
        max_metadata_field_bytes: defaults.max_metadata_field_bytes,
        lexical_build_memory_bytes: defaults.lexical_build_memory_bytes,
        lexical_max_spill_bytes: defaults.lexical_max_spill_bytes,
        lexical_max_spill_runs: defaults.lexical_max_spill_runs,
        lexical_max_merge_fan_in: defaults.lexical_max_merge_fan_in,
        lexical_max_document_source_bytes: defaults.lexical_max_document_source_bytes,
        lexical_max_document_tokens: defaults.lexical_max_document_tokens,
        rabitq_segment_rows: defaults.rabitq_segment_rows,
        rabitq_build_memory_bytes: defaults.rabitq_build_memory_bytes,
        rabitq_transform_seed: defaults.rabitq_transform_seed,
        vector_backend: defaults.vector_backend,
        #[cfg(feature = "vector-search")]
        rabitq_bit_width: defaults.rabitq_bit_width,
        vector_quantization: defaults.vector_quantization,
        source_graph_commit_epoch: defaults.source_graph_commit_epoch,
        import_source_graph_commit_epoch: defaults.import_source_graph_commit_epoch,
        embedding_manifest: defaults.embedding_manifest.clone(),
        vector_index_descriptor: defaults.vector_index_descriptor.clone(),
        vector_scoring: defaults.vector_scoring,
        analyzer_lexicon: defaults.analyzer_lexicon.clone(),
        cleanup_options: defaults.cleanup_options,
    };
    let SearchOutOfCoreGenerationBuildOptions {
        max_documents,
        max_logical_document_bytes: _,
        max_spool_bytes: _,
        max_record_bytes: _,
        max_delta_operations: _,
        max_delta_working_bytes: _,
        max_content_documents: _,
        max_content_artifact_bytes: _,
        max_segment_uncompressed_bytes: _,
        max_segment_compressed_bytes: _,
        max_generation_bytes: _,
        max_descriptor_working_bytes: _,
        max_metadata_fields: _,
        max_metadata_field_bytes: _,
        lexical_build_memory_bytes: _,
        lexical_max_spill_bytes: _,
        lexical_max_spill_runs: _,
        lexical_max_merge_fan_in: _,
        lexical_max_document_source_bytes: _,
        lexical_max_document_tokens: _,
        rabitq_segment_rows: _,
        rabitq_build_memory_bytes: _,
        rabitq_transform_seed: _,
        vector_backend: _,
        #[cfg(feature = "vector-search")]
            rabitq_bit_width: _,
        vector_quantization: _,
        source_graph_commit_epoch: _,
        import_source_graph_commit_epoch: _,
        embedding_manifest: _,
        vector_index_descriptor: _,
        vector_scoring: _,
        analyzer_lexicon: _,
        cleanup_options: _,
    } = constructed;
    assert_eq!(max_documents, defaults.max_documents);
}

#[test]
fn migration_rejects_format_downgrades_with_and_without_mutations() {
    let docs = sample_documents(24, 32);

    // Check v6 -> v5, v6 -> v4, and v5 -> v4 for both clean (no-op) projections
    // and projections carrying pending mutation runs.
    let cases = [
        (
            "v6-clean",
            SearchOutOfCoreStorageFormat::CompactDeduplicated,
            vec![
                SearchOutOfCoreStorageFormat::MetadataBlocks,
                SearchOutOfCoreStorageFormat::Compatible,
            ],
            false,
        ),
        (
            "v6-mutated",
            SearchOutOfCoreStorageFormat::CompactDeduplicated,
            vec![
                SearchOutOfCoreStorageFormat::MetadataBlocks,
                SearchOutOfCoreStorageFormat::Compatible,
            ],
            true,
        ),
        (
            "v5-clean",
            SearchOutOfCoreStorageFormat::MetadataBlocks,
            vec![SearchOutOfCoreStorageFormat::Compatible],
            false,
        ),
        (
            "v5-mutated",
            SearchOutOfCoreStorageFormat::MetadataBlocks,
            vec![SearchOutOfCoreStorageFormat::Compatible],
            true,
        ),
    ];

    for (label, source_format, lower_targets, add_mutation) in cases {
        let dir = TempDir::new(label);
        build_projection(&dir.0, &docs, source_format, None);
        if add_mutation {
            let base = SearchOutOfCoreReader::open(&dir.0).unwrap();
            let mut mutator = SearchOutOfCoreGenerationWriter::prepare_streamed_delta(
                &base,
                SearchOutOfCoreGenerationBuildOptions::default(),
            )
            .unwrap();
            mutator.delete(&docs[0].id).unwrap();
            mutator.finish().unwrap();
        }
        let before_entries = root_entry_names(&dir.0);
        let before_selector = std::fs::read(dir.0.join(OUT_OF_CORE_MANIFEST_FILE)).unwrap();

        for target in lower_targets {
            let err = open_migrated(&dir.0, &SearchStorageMigrationOptions::new(target, true))
                .unwrap_err();
            assert!(
                err.to_string().contains("cannot downgrade"),
                "expected downgrade refusal for {label} -> {target:?}, got: {err:?}"
            );
            assert_eq!(
                root_entry_names(&dir.0),
                before_entries,
                "downgrade refusal must not create stages or files for {label}"
            );
            assert_eq!(
                std::fs::read(dir.0.join(OUT_OF_CORE_MANIFEST_FILE)).unwrap(),
                before_selector,
                "downgrade refusal must not modify selector for {label}"
            );
        }

        // Same-format migration with pending mutation runs must still succeed
        // (compacting away the mutation run while keeping the format version).
        if add_mutation {
            let (reopened, report) = compact_migrated(
                &dir.0,
                &SearchStorageMigrationOptions::new(source_format, true),
            )
            .unwrap();
            assert!(report.migrated);
            assert_eq!(report.document_count, docs.len() - 1);
            assert_eq!(
                report.new_min_reader_version,
                source_format.min_reader_version()
            );
            assert!(reopened.manifest.mutation_runs.is_empty());
            let remaining_ids: Vec<String> = docs[1..].iter().map(|d| d.id.clone()).collect();
            assert_documents_bit_exact(
                &reopened
                    .hydrate_documents(&remaining_ids)
                    .unwrap()
                    .documents,
                &docs[1..],
            );
        }
    }
}

#[test]
fn v4_compatible_migration_follows_value_summary_contract_without_downgrade_refusal() {
    // Five documents with 1024-byte `content` metadata values trigger the V4
    // value-summary descriptor grammar (#1746) under the `Compatible` format,
    // stamping selector `min_reader_version == 4`, while `docs[0]` has a short
    // body that requires only a V3 descriptor on its own.
    let docs: Vec<SearchDocument> = (0..6)
        .map(|i| {
            let body = if i == 0 {
                "v4 compatible short memory 0".to_string()
            } else {
                let mut text = format!("v4 compatible memory {i} ");
                text.extend(std::iter::repeat_n('b', 1024 - text.len()));
                text
            };
            SearchDocument {
                id: format!("memory:{i:04}"),
                title: format!("Title {i}"),
                content: body.clone(),
                embedding: None,
                metadata: BTreeMap::from([
                    ("kind".into(), "memory".into()),
                    ("external_id".into(), format!("{i:04}")),
                    ("content".into(), body),
                    (
                        "space_id".into(),
                        if i < 3 { "alpha" } else { "beta" }.into(),
                    ),
                ]),
            }
        })
        .collect();

    let small_doc = SearchDocument {
        id: "memory:0999".to_string(),
        title: "Small Followup".to_string(),
        content: "short body".to_string(),
        embedding: None,
        metadata: BTreeMap::from([
            ("kind".into(), "memory".into()),
            ("external_id".into(), "0999".into()),
            ("space_id".into(), "alpha".into()),
        ]),
    };

    // 1. Clean V4 `Compatible` projection migrating to `Compatible` must be a
    //    fenced no-op (never rejected as a 4->3 downgrade).
    let dir = TempDir::new("v4-compat-surviving");
    build_projection(
        &dir.0,
        &docs,
        SearchOutOfCoreStorageFormat::Compatible,
        None,
    );
    let reader = SearchOutOfCoreReader::open(&dir.0).unwrap();
    assert_eq!(
        reader.manifest.min_reader_version,
        manifest_version::VALUE_SUMMARY_VERSION
    );
    drop(reader);
    let before_entries = root_entry_names(&dir.0);
    let before_selector = std::fs::read(dir.0.join(OUT_OF_CORE_MANIFEST_FILE)).unwrap();

    let (reader, noop) = open_migrated(
        &dir.0,
        &SearchStorageMigrationOptions::new(SearchOutOfCoreStorageFormat::Compatible, false),
    )
    .unwrap();
    assert!(!noop.migrated);
    assert_eq!(
        noop.previous_min_reader_version,
        manifest_version::VALUE_SUMMARY_VERSION
    );
    assert_eq!(
        noop.new_min_reader_version,
        manifest_version::VALUE_SUMMARY_VERSION
    );
    assert_eq!(noop.previous_generation, noop.new_generation);
    assert_eq!(root_entry_names(&dir.0), before_entries);
    assert_eq!(
        std::fs::read(dir.0.join(OUT_OF_CORE_MANIFEST_FILE)).unwrap(),
        before_selector
    );

    // 2. Mutation run retaining a V4-triggering document: same-format
    //    `Compatible` migration compacts the mutation run, retains
    //    `min_reader_version == 4` and a V4 descriptor, stays strictly
    //    decodable by V4 readers, keeps `min_reader_version == 4` across
    //    subsequent deltas/compactions while a V4 descriptor survives, and lets
    //    a direct standalone replacement with only short V3 docs follow the
    //    existing #1746 contract (`min_reader_version == 3`).
    {
        let mut mutator = SearchOutOfCoreGenerationWriter::prepare_streamed_delta(
            &reader,
            SearchOutOfCoreGenerationBuildOptions::default(),
        )
        .unwrap();
        for doc in &docs[2..] {
            mutator.delete(&doc.id).unwrap();
        }
        mutator.finish().unwrap();
    }
    drop(reader);
    let mutated = SearchOutOfCoreReader::open(&dir.0).unwrap();
    assert!(!mutated.manifest.mutation_runs.is_empty());
    drop(mutated);
    let (reopened, migrated_v4) = compact_migrated(
        &dir.0,
        &SearchStorageMigrationOptions::new(SearchOutOfCoreStorageFormat::Compatible, false),
    )
    .unwrap();
    assert!(migrated_v4.migrated);
    assert_eq!(migrated_v4.document_count, 2);
    assert_eq!(
        migrated_v4.new_min_reader_version,
        manifest_version::VALUE_SUMMARY_VERSION
    );
    let selector_bytes = std::fs::read(dir.0.join(OUT_OF_CORE_MANIFEST_FILE)).unwrap();
    let v4_decoded = SearchOutOfCoreManifestBody::decode_for_reader_version(
        &selector_bytes,
        None,
        manifest_version::VALUE_SUMMARY_VERSION,
    )
    .expect("Compatible V4 migration selector must remain readable by V4 readers");
    assert_eq!(
        v4_decoded.min_reader_version,
        manifest_version::VALUE_SUMMARY_VERSION
    );
    assert!(reopened.manifest.mutation_runs.is_empty());
    assert!(reopened
        .manifest
        .segments
        .iter()
        .any(|segment| segment.descriptor_version == Some(VALUE_SUMMARY_DESCRIPTOR_VERSION)));
    assert_documents_bit_exact(
        &reopened
            .hydrate_documents(&[docs[0].id.clone(), docs[1].id.clone()])
            .unwrap()
            .documents,
        &docs[..2],
    );

    // Follow-up delta + compaction while the V4 doc remains stays at V4.
    SearchOutOfCoreGenerationWriter::prepare_delta(
        &reopened,
        crate::SearchProjectionDelta {
            upserts: vec![doc_to_row(&small_doc)],
            source_graph_commit_epoch: Some(11),
            ..Default::default()
        },
        SearchOutOfCoreGenerationBuildOptions {
            vector_backend: None,
            ..Default::default()
        },
    )
    .unwrap()
    .finish()
    .unwrap();
    let after_delta = SearchOutOfCoreReader::open(&dir.0).unwrap();
    assert_eq!(
        after_delta.manifest.min_reader_version,
        manifest_version::VALUE_SUMMARY_VERSION
    );
    let policy = crate::SearchOutOfCoreSegmentCompactionPolicy::new(
        std::num::NonZeroUsize::new(2).unwrap(),
        std::num::NonZeroU64::new(256 * 1024 * 1024).unwrap(),
    )
    .unwrap();
    SearchOutOfCoreGenerationWriter::compact_segments(
        &after_delta,
        policy,
        SearchOutOfCoreGenerationBuildOptions {
            vector_backend: None,
            ..Default::default()
        },
    )
    .unwrap()
    .expect("compaction across 2 segments");
    let after_compact = SearchOutOfCoreReader::open(&dir.0).unwrap();
    assert_eq!(
        after_compact.manifest.min_reader_version,
        manifest_version::VALUE_SUMMARY_VERSION
    );

    // Direct standalone replacement with only short V3 docs follows #1746
    // (`value_summary_bounds.rs`): no omitted value sets -> V3 `Compatible`.
    let mut replacement = SearchOutOfCoreGenerationWriter::create(
        &dir.0,
        SearchOutOfCoreGenerationBuildOptions {
            vector_backend: None,
            source_graph_commit_epoch: Some(12),
            ..Default::default()
        },
    )
    .unwrap();
    replacement.push(small_doc.clone()).unwrap();
    replacement.finish().unwrap();
    let after_replace = SearchOutOfCoreReader::open(&dir.0).unwrap();
    assert_eq!(
        after_replace.manifest.min_reader_version,
        manifest_version::CONTENT_BLOCKS_VERSION
    );
    assert_eq!(
        source_storage_format(&after_replace.manifest),
        SearchOutOfCoreStorageFormat::Compatible
    );
    assert_documents_bit_exact(
        &after_replace
            .hydrate_documents(std::slice::from_ref(&small_doc.id))
            .unwrap()
            .documents,
        std::slice::from_ref(&small_doc),
    );

    // 3. Mutation run deleting every V4-triggering document: same-format
    //    `Compatible` migration compacts cleanly without downgrade refusal and
    //    stamps `required_reader_version()` (`3`) because no omitted value sets
    //    remain (#1746).
    let dir_deleted = TempDir::new("v4-compat-deleted");
    build_projection(
        &dir_deleted.0,
        &docs,
        SearchOutOfCoreStorageFormat::Compatible,
        None,
    );
    let initial = SearchOutOfCoreReader::open(&dir_deleted.0).unwrap();
    {
        let mut mutator = SearchOutOfCoreGenerationWriter::prepare_streamed_delta(
            &initial,
            SearchOutOfCoreGenerationBuildOptions::default(),
        )
        .unwrap();
        for doc in &docs[1..] {
            mutator.delete(&doc.id).unwrap();
        }
        mutator.finish().unwrap();
    }
    drop(initial);
    let deleted_reader = SearchOutOfCoreReader::open(&dir_deleted.0).unwrap();
    assert_eq!(
        deleted_reader.manifest.min_reader_version,
        manifest_version::VALUE_SUMMARY_VERSION
    );
    drop(deleted_reader);
    let (reopened_deleted, compacted) = compact_migrated(
        &dir_deleted.0,
        &SearchStorageMigrationOptions::new(SearchOutOfCoreStorageFormat::Compatible, false),
    )
    .unwrap();
    assert!(compacted.migrated);
    assert_eq!(compacted.document_count, 1);
    assert_eq!(
        compacted.previous_min_reader_version,
        manifest_version::VALUE_SUMMARY_VERSION
    );
    assert_eq!(
        compacted.new_min_reader_version,
        manifest_version::CONTENT_BLOCKS_VERSION
    );
    assert!(reopened_deleted.manifest.mutation_runs.is_empty());
    assert_eq!(
        reopened_deleted.manifest.min_reader_version,
        manifest_version::CONTENT_BLOCKS_VERSION
    );
    assert_documents_bit_exact(
        &reopened_deleted
            .hydrate_documents(std::slice::from_ref(&docs[0].id))
            .unwrap()
            .documents,
        &docs[..1],
    );
}

#[test]
fn startup_migration_enforces_exclusive_publish_lease_and_rejects_future_selector() {
    let docs = sample_documents(12, 16);
    let dir = TempDir::new("mig-exclusive-lease");
    build_projection(
        &dir.0,
        &docs,
        SearchOutOfCoreStorageFormat::Compatible,
        None,
    );

    // 1. Holding an already-open serving `SearchOutOfCoreReader` OR holding
    //    `SearchProjectionPublishLease` externally must cause startup migration
    //    to fail immediately with `ProjectionBusy` without touching disk (both
    //    for an upgrade and for a no-op target).
    let before_entries = root_entry_names(&dir.0);
    let before_selector = std::fs::read(dir.0.join(OUT_OF_CORE_MANIFEST_FILE)).unwrap();
    {
        let _serving_reader = SearchOutOfCoreReader::open(&dir.0).unwrap();
        let reader_upgrade_err = open_migrated(
            &dir.0,
            &SearchStorageMigrationOptions::new(
                SearchOutOfCoreStorageFormat::CompactDeduplicated,
                true,
            ),
        )
        .unwrap_err();
        assert!(
            matches!(reader_upgrade_err, HawDBError::ProjectionBusy),
            "already-open serving reader must reject startup migration with ProjectionBusy, got {reader_upgrade_err:?}"
        );
        let reader_noop_err = open_migrated(
            &dir.0,
            &SearchStorageMigrationOptions::new(SearchOutOfCoreStorageFormat::Compatible, false),
        )
        .unwrap_err();
        assert!(
            matches!(reader_noop_err, HawDBError::ProjectionBusy),
            "already-open serving reader must reject even no-op startup migration with ProjectionBusy, got {reader_noop_err:?}"
        );
    }
    {
        let _held = SearchProjectionPublishLease::acquire(&dir.0).unwrap();
        let upgrade_err = open_migrated(
            &dir.0,
            &SearchStorageMigrationOptions::new(
                SearchOutOfCoreStorageFormat::CompactDeduplicated,
                true,
            ),
        )
        .unwrap_err();
        assert!(
            matches!(upgrade_err, HawDBError::ProjectionBusy),
            "held publish lease must reject startup migration with ProjectionBusy, got {upgrade_err:?}"
        );
        let noop_err = open_migrated(
            &dir.0,
            &SearchStorageMigrationOptions::new(SearchOutOfCoreStorageFormat::Compatible, false),
        )
        .unwrap_err();
        assert!(
            matches!(noop_err, HawDBError::ProjectionBusy),
            "held publish lease must reject even no-op startup migration with ProjectionBusy, got {noop_err:?}"
        );
    }
    assert_eq!(
        std::fs::read(dir.0.join(OUT_OF_CORE_MANIFEST_FILE)).unwrap(),
        before_selector
    );
    assert_eq!(root_entry_names(&dir.0), before_entries);

    // 0b. Read-only database directory leases, non-database empty directories,
    //     unrelated graph leases (while graph B stays open), and unverified
    //     legacy external projections without a binding marker must all be
    //     refused before staging or selector changes.
    {
        let ro_dir = TempDir::new("mig-ro-lease");
        let ro_lease = hawdb_storage::ownership::DatabaseDirectoryLease::acquire_read_only(
            &paired_graph_dir(&ro_dir.0),
        )
        .unwrap();
        let ro_err = StartupMigrationOwnership::from_database_lease(&std::sync::Arc::new(ro_lease))
            .err()
            .expect("read-only database lease must be rejected");
        assert!(
            matches!(
                ro_err,
                HawDBError::ReadOnly {
                    operation: "migrate_search_storage_format"
                }
            ),
            "expected typed refusal for read-only lease, got {ro_err:?}"
        );

        let empty_dir = std::env::temp_dir().join(format!(
            "hawdb-phase-c-non-db-{}",
            hawdb_core::generate_uuidv7().unwrap()
        ));
        std::fs::create_dir_all(&empty_dir).unwrap();
        let empty_lease = std::sync::Arc::new(
            hawdb_storage::ownership::DatabaseDirectoryLease::acquire(&empty_dir).unwrap(),
        );
        let empty_err = StartupMigrationOwnership::from_database_lease(&empty_lease)
            .err()
            .expect("non-database directory lease must be rejected");
        assert!(
            matches!(empty_err, HawDBError::Semantic(_)),
            "expected Semantic refusal for non-database directory, got {empty_err:?}"
        );
        drop(empty_lease);
        let _ = std::fs::remove_dir_all(&empty_dir);

        // Hold graph B open while submitting unrelated lease A for projection B.
        let _held_graph_b =
            hawdb_storage::ownership::DatabaseDirectoryLease::acquire(&paired_graph_dir(&dir.0))
                .unwrap();
        let unrelated_a = TempDir::new("mig-unrelated-a");
        let lease_a = std::sync::Arc::new(
            hawdb_storage::ownership::DatabaseDirectoryLease::acquire(&paired_graph_dir(
                &unrelated_a.0,
            ))
            .unwrap(),
        );
        let unrelated_err = preflight_startup_storage_migration(
            &dir.0,
            SearchOutOfCoreConfig::default(),
            crate::SearchAnalyzerLexicon::default(),
            crate::SearchLexicalSourcePolicy::default(),
            &SearchStorageMigrationOptions::new(
                SearchOutOfCoreStorageFormat::CompactDeduplicated,
                true,
            ),
            StartupMigrationOwnership::from_database_lease(&lease_a).unwrap(),
        )
        .err()
        .expect("unrelated lease A must be refused while graph B is held open");
        assert!(
            unrelated_err.to_string().contains("unrelated graph lease"),
            "expected unrelated graph lease refusal, got {unrelated_err:?}"
        );
        assert_eq!(
            std::fs::read(dir.0.join(OUT_OF_CORE_MANIFEST_FILE)).unwrap(),
            before_selector
        );
        assert_eq!(root_entry_names(&dir.0), before_entries);

        // Legacy external projection without `.search_projection.graph_binding`:
        // unverified pairing with lease A must also be refused before staging
        // or selector changes.
        let legacy_dir = TempDir::new("mig-legacy-unbound");
        std::fs::remove_file(
            legacy_dir
                .0
                .join(crate::projection_ownership::GRAPH_BINDING_MARKER),
        )
        .unwrap();
        build_projection(
            &legacy_dir.0,
            &docs,
            SearchOutOfCoreStorageFormat::Compatible,
            None,
        );
        let legacy_before_selector =
            std::fs::read(legacy_dir.0.join(OUT_OF_CORE_MANIFEST_FILE)).unwrap();
        let legacy_before_entries = root_entry_names(&legacy_dir.0);
        let legacy_err = preflight_startup_storage_migration(
            &legacy_dir.0,
            SearchOutOfCoreConfig::default(),
            crate::SearchAnalyzerLexicon::default(),
            crate::SearchLexicalSourcePolicy::default(),
            &SearchStorageMigrationOptions::new(
                SearchOutOfCoreStorageFormat::CompactDeduplicated,
                true,
            ),
            StartupMigrationOwnership::from_database_lease(&lease_a).unwrap(),
        )
        .err()
        .expect("unverified legacy external projection pairing must be refused");
        assert!(
            legacy_err.to_string().contains("no verified graph binding"),
            "expected unverified graph binding refusal, got {legacy_err:?}"
        );
        assert_eq!(
            std::fs::read(legacy_dir.0.join(OUT_OF_CORE_MANIFEST_FILE)).unwrap(),
            legacy_before_selector
        );
        assert_eq!(root_entry_names(&legacy_dir.0), legacy_before_entries);
    }

    // 2. While startup migration is actively running (paused right before
    //    atomic selector swap), new serving reader opens, concurrent publish
    //    leases, and a second startup migration must all be rejected.
    let concurrent_root = dir.0.clone();
    set_before_publish_hook(move || {
        let new_reader_err = SearchOutOfCoreReader::open(&concurrent_root).unwrap_err();
        assert!(
            matches!(new_reader_err, HawDBError::ProjectionBusy),
            "new serving reader open during startup migration must return ProjectionBusy, got {new_reader_err:?}"
        );

        let second_open = open_migrated(
            &concurrent_root,
            &SearchStorageMigrationOptions::new(
                SearchOutOfCoreStorageFormat::CompactDeduplicated,
                true,
            ),
        )
        .unwrap_err();
        assert!(
            matches!(
                second_open,
                HawDBError::ProjectionBusy | HawDBError::Execution(_)
            ),
            "second startup migration while exclusive ownership is held must fail, got {second_open:?}"
        );

        let publish_lease_err =
            SearchProjectionPublishLease::acquire(&concurrent_root).unwrap_err();
        assert!(
            matches!(publish_lease_err, HawDBError::ProjectionBusy),
            "concurrent publisher lease during startup migration must return ProjectionBusy, got {publish_lease_err:?}"
        );
        Ok(())
    });

    let (migrated, report) = open_migrated(
        &dir.0,
        &SearchStorageMigrationOptions::new(
            SearchOutOfCoreStorageFormat::CompactDeduplicated,
            true,
        ),
    )
    .unwrap();
    assert!(report.migrated);
    assert_eq!(
        migrated.manifest.min_reader_version,
        manifest_version::COMPACT_VECTOR_STORAGE_VERSION
    );

    // 3. Active selector upgraded by a newer HawDB binary (`min_reader_version = 99`):
    //    startup migration must refuse with `UnsupportedStorageFormat` before
    //    mutating disk.
    let selector_path = dir.0.join(OUT_OF_CORE_MANIFEST_FILE);
    let mut future_body = migrated.manifest.clone();
    drop(migrated);
    future_body.min_reader_version = 99;
    future_body.format_version = 99;
    let body_bytes = serde_json::to_vec(&future_body).unwrap();
    let envelope = SearchOutOfCoreManifestEnvelope {
        body: future_body,
        checksum: checksum_bytes(&body_bytes),
    };
    std::fs::write(&selector_path, serde_json::to_vec(&envelope).unwrap()).unwrap();
    let future_err = open_migrated(
        &dir.0,
        &SearchStorageMigrationOptions::new(
            SearchOutOfCoreStorageFormat::CompactDeduplicated,
            true,
        ),
    )
    .unwrap_err();
    assert!(
        matches!(future_err, HawDBError::UnsupportedStorageFormat(_)),
        "startup migration over future selector must return UnsupportedStorageFormat, got {future_err:?}"
    );
}

#[test]
fn migration_reports_committed_generation_even_when_n_plus_2_publishes_after_commit() {
    let docs = sample_documents(12, 16);

    // Case 1: Count-changing write publishes N+2 immediately after migration
    // commits N+1 and releases the publication lease. Migration must succeed
    // and report all fields strictly from committed generation N+1 (never fail
    // with a spurious Storage count mismatch against N+2).
    {
        let dir = TempDir::new("mig-post-commit-count-change");
        build_projection(
            &dir.0,
            &docs,
            SearchOutOfCoreStorageFormat::Compatible,
            None,
        );
        let reader = SearchOutOfCoreReader::open(&dir.0).unwrap();
        let gen_n = reader.manifest.generation;
        drop(reader);

        let root_for_hook = dir.0.clone();
        let observed_n_plus_1 = std::sync::Arc::new(std::sync::Mutex::new(None::<(u64, u64)>));
        let observed_n_plus_1_hook = std::sync::Arc::clone(&observed_n_plus_1);
        set_after_publish_hook(move || {
            let committed = SearchOutOfCoreReader::open(&root_for_hook)?;
            *observed_n_plus_1_hook.lock().unwrap() = Some((
                committed.manifest.generation,
                manifest_artifact_bytes(&committed.manifest),
            ));
            let extra_docs: Vec<SearchDocument> = (0..2)
                .map(|i| SearchDocument {
                    id: format!("memory:910{i}"),
                    title: format!("Concurrent Extra {i}"),
                    content: format!("concurrent post-migration document {i}"),
                    embedding: Some(vec![0.125; 16]),
                    metadata: BTreeMap::from([
                        ("kind".into(), "memory".into()),
                        ("external_id".into(), format!("910{i}")),
                        ("space_id".into(), "alpha".into()),
                    ]),
                })
                .collect();
            SearchOutOfCoreGenerationWriter::prepare_delta(
                &committed,
                crate::SearchProjectionDelta {
                    upserts: extra_docs.iter().map(doc_to_row).collect(),
                    source_graph_commit_epoch: Some(30),
                    ..Default::default()
                },
                SearchOutOfCoreGenerationBuildOptions {
                    vector_backend: None,
                    ..Default::default()
                },
            )?
            .finish()?;
            Ok(())
        });

        let (_, report) = open_migrated(
            &dir.0,
            &SearchStorageMigrationOptions::new(
                SearchOutOfCoreStorageFormat::CompactDeduplicated,
                true,
            ),
        )
        .expect("committed migration N+1 must succeed even when N+2 changes document count");
        let (n_plus_1_gen, n_plus_1_bytes) = observed_n_plus_1
            .lock()
            .unwrap()
            .expect("after-publish hook must have observed N+1");
        assert_eq!(n_plus_1_gen, gen_n + 1);
        assert!(report.migrated);
        assert_eq!(report.previous_generation, gen_n);
        assert_eq!(report.new_generation, n_plus_1_gen);
        assert_eq!(report.document_count, docs.len());
        assert_eq!(
            report.new_min_reader_version,
            manifest_version::COMPACT_VECTOR_STORAGE_VERSION
        );
        assert_eq!(report.new_disk_bytes, n_plus_1_bytes);

        let latest = SearchOutOfCoreReader::open(&dir.0).unwrap();
        assert_eq!(latest.manifest.generation, gen_n + 2);
        assert_eq!(latest.manifest.document_count, docs.len() + 2);
        assert_ne!(
            manifest_artifact_bytes(&latest.manifest),
            report.new_disk_bytes
        );
    }

    // Case 2: Equal-count write publishes N+2 (with a higher format version v6
    // and different disk footprint) immediately after v3 -> v5 migration
    // commits N+1. Report must keep N+1's generation, v5 min_reader_version,
    // and N+1's disk bytes instead of mixing N+1 and N+2 fields.
    {
        let dir = TempDir::new("mig-post-commit-equal-count");
        build_projection(
            &dir.0,
            &docs,
            SearchOutOfCoreStorageFormat::Compatible,
            None,
        );
        let reader = SearchOutOfCoreReader::open(&dir.0).unwrap();
        let gen_n = reader.manifest.generation;
        drop(reader);

        let root_for_hook = dir.0.clone();
        let docs_for_hook = docs.clone();
        let observed_n_plus_1 = std::sync::Arc::new(std::sync::Mutex::new(None::<(u64, u64)>));
        let observed_n_plus_1_hook = std::sync::Arc::clone(&observed_n_plus_1);
        set_after_publish_hook(move || {
            let committed = SearchOutOfCoreReader::open(&root_for_hook)?;
            *observed_n_plus_1_hook.lock().unwrap() = Some((
                committed.manifest.generation,
                manifest_artifact_bytes(&committed.manifest),
            ));
            drop(committed);
            let mut writer = SearchOutOfCoreGenerationWriter::create(
                &root_for_hook,
                SearchOutOfCoreGenerationBuildOptions {
                    vector_backend: None,
                    source_graph_commit_epoch: Some(30),
                    ..Default::default()
                },
            )?
            .with_storage_format(SearchOutOfCoreStorageFormat::CompactDeduplicated);
            for doc in &docs_for_hook {
                writer.push(doc.clone())?;
            }
            writer.finish()?;
            Ok(())
        });

        let (_, report) = open_migrated(
            &dir.0,
            &SearchStorageMigrationOptions::new(SearchOutOfCoreStorageFormat::MetadataBlocks, true),
        )
        .expect("committed v3 -> v5 migration N+1 must report N+1 consistently");
        let (n_plus_1_gen, n_plus_1_bytes) = observed_n_plus_1
            .lock()
            .unwrap()
            .expect("after-publish hook must have observed N+1");
        assert_eq!(n_plus_1_gen, gen_n + 1);
        assert!(report.migrated);
        assert_eq!(report.previous_generation, gen_n);
        assert_eq!(report.new_generation, n_plus_1_gen);
        assert_eq!(report.document_count, docs.len());
        assert_eq!(
            report.new_min_reader_version,
            manifest_version::METADATA_BLOCKS_VERSION,
            "report must keep N+1's v5 min_reader_version rather than N+2's v6"
        );
        assert_eq!(
            report.new_disk_bytes, n_plus_1_bytes,
            "report must keep N+1's disk bytes rather than N+2's disk bytes"
        );

        let latest = SearchOutOfCoreReader::open(&dir.0).unwrap();
        assert_eq!(latest.manifest.generation, gen_n + 2);
        assert_eq!(latest.manifest.document_count, docs.len());
        assert_eq!(
            latest.manifest.min_reader_version,
            manifest_version::COMPACT_VECTOR_STORAGE_VERSION
        );
    }
}

#[test]
fn startup_migration_failure_before_swap_leaves_latest_generation_intact_and_retries() {
    let mut docs = sample_documents(24, 32);
    let dir = TempDir::new("mig-interrupt-retry");
    build_projection(
        &dir.0,
        &docs,
        SearchOutOfCoreStorageFormat::Compatible,
        None,
    );

    let initial = SearchOutOfCoreReader::open(&dir.0).unwrap();
    let gen_n = initial.manifest.generation;

    let mut updated_doc = docs[0].clone();
    updated_doc.title = "Updated Title Gen N+1".to_string();
    updated_doc.content = "Updated content committed to generation N+1".to_string();
    {
        let mut mutator = SearchOutOfCoreGenerationWriter::prepare_streamed_delta(
            &initial,
            SearchOutOfCoreGenerationBuildOptions::default(),
        )
        .unwrap();
        upsert_document(&mut mutator, updated_doc.clone()).unwrap();
        mutator.finish().unwrap();
    }
    drop(initial);
    docs[0] = updated_doc;
    let all_ids: Vec<String> = docs.iter().map(|d| d.id.clone()).collect();

    // 1. Failure before selector swap leaves generation N+1 intact and cleans
    //    up its private staging directory.
    let before_interrupt_entries: Vec<String> = root_entry_names(&dir.0)
        .into_iter()
        .filter(|name| name != ".search_projection.publish.lock")
        .collect();
    inject_fail_before_publish(true);
    let interrupt_err = open_migrated(
        &dir.0,
        &SearchStorageMigrationOptions::new(
            SearchOutOfCoreStorageFormat::CompactDeduplicated,
            true,
        ),
    )
    .unwrap_err();
    assert!(interrupt_err.to_string().contains("injected migration"));
    let after_interrupt_entries: Vec<String> = root_entry_names(&dir.0)
        .into_iter()
        .filter(|name| name != ".search_projection.publish.lock")
        .collect();
    assert_eq!(after_interrupt_entries, before_interrupt_entries);

    // 2. Retrying startup migration succeeds and preserves the equal-count
    //    update in the migrated generation.
    let (final_reader, report) = open_migrated(
        &dir.0,
        &SearchStorageMigrationOptions::new(
            SearchOutOfCoreStorageFormat::CompactDeduplicated,
            true,
        ),
    )
    .unwrap();
    assert!(report.migrated);
    assert_eq!(report.previous_generation, gen_n + 1);
    assert_eq!(report.new_generation, gen_n + 2);
    assert_eq!(report.document_count, docs.len());
    assert_documents_bit_exact(
        &final_reader.hydrate_documents(&all_ids).unwrap().documents,
        &docs,
    );
}

#[test]
fn compact_build_and_migration_enforce_admitted_memory_and_clean_up_for_retry() {
    let docs = sample_documents(32, 64);

    // 1. Compact MetadataBlocks build under a tiny task memory reservation must
    //    refuse via ResourceBudgetExceeded, clean up staging, and succeed on retry.
    let build_dir = TempDir::new("compact-mem-budget");
    let tiny_task = RuntimeTaskContext::default()
        .with_memory_reservation(RuntimeMemoryReservation::new(64 * 1024, 0));
    let build_result = (|| -> Result<()> {
        let mut writer = SearchOutOfCoreGenerationWriter::create_with_context(
            &build_dir.0,
            SearchOutOfCoreGenerationBuildOptions {
                vector_backend: None,
                ..Default::default()
            },
            tiny_task,
        )?
        .with_storage_format(SearchOutOfCoreStorageFormat::MetadataBlocks);
        for doc in &docs {
            writer.push(doc.clone())?;
        }
        writer.finish()?;
        Ok(())
    })();
    assert!(
        matches!(
            build_result,
            Err(HawDBError::ResourceBudgetExceeded(_)) | Err(HawDBError::Execution(_))
        ),
        "tight budget compact build must refuse cleanly, got: {build_result:?}"
    );
    assert!(
        !build_dir.0.join(OUT_OF_CORE_MANIFEST_FILE).exists(),
        "failed compact build must not publish a selector"
    );
    assert!(
        root_entry_names(&build_dir.0).is_empty(),
        "failed compact build must clean up its private staging directory: {:?}",
        root_entry_names(&build_dir.0)
    );

    // Retry with an adequate budget succeeds.
    let ok_task = RuntimeTaskContext::default()
        .with_memory_reservation(RuntimeMemoryReservation::new(32 * 1024 * 1024, 0));
    let mut writer = SearchOutOfCoreGenerationWriter::create_with_context(
        &build_dir.0,
        SearchOutOfCoreGenerationBuildOptions {
            vector_backend: None,
            ..Default::default()
        },
        ok_task,
    )
    .unwrap()
    .with_storage_format(SearchOutOfCoreStorageFormat::MetadataBlocks);
    for doc in &docs {
        writer.push(doc.clone()).unwrap();
    }
    writer.finish().unwrap();
    let built = SearchOutOfCoreReader::open(&build_dir.0).unwrap();
    assert_eq!(built.manifest.document_count, docs.len());

    // 2. Startup migration runs before readiness with uncapped streaming
    //    memory: it succeeds without a caller memory reservation, reports
    //    observable `peak_working_memory_bytes`, preserves all documents
    //    bit-for-bit, and still cleans up staging cleanly on failure.
    let mig_dir = TempDir::new("mig-mem-budget");
    build_projection(
        &mig_dir.0,
        &docs,
        SearchOutOfCoreStorageFormat::Compatible,
        None,
    );
    let before_entries = root_entry_names(&mig_dir.0);
    let before_selector = std::fs::read(mig_dir.0.join(OUT_OF_CORE_MANIFEST_FILE)).unwrap();

    inject_fail_before_publish(true);
    let mig_err = open_migrated(
        &mig_dir.0,
        &SearchStorageMigrationOptions::new(
            SearchOutOfCoreStorageFormat::CompactDeduplicated,
            true,
        ),
    )
    .unwrap_err();
    assert!(
        mig_err.to_string().contains("injected migration"),
        "expected injected migration interruption, got: {mig_err:?}"
    );
    assert_eq!(
        std::fs::read(mig_dir.0.join(OUT_OF_CORE_MANIFEST_FILE)).unwrap(),
        before_selector
    );
    assert_eq!(
        root_entry_names(&mig_dir.0),
        before_entries,
        "failed migration must remove its private stage directory"
    );

    // Retry succeeds, records peak working memory, and preserves all documents bit-for-bit.
    let (migrated, report) = open_migrated(
        &mig_dir.0,
        &SearchStorageMigrationOptions::new(
            SearchOutOfCoreStorageFormat::CompactDeduplicated,
            true,
        ),
    )
    .unwrap();
    assert!(report.migrated);
    assert!(
        report.peak_working_memory_bytes > 0,
        "startup migration must report observable peak_working_memory_bytes"
    );
    let all_ids: Vec<String> = docs.iter().map(|d| d.id.clone()).collect();
    assert_documents_bit_exact(
        &migrated.hydrate_documents(&all_ids).unwrap().documents,
        &docs,
    );
    drop(migrated);

    // Idempotent second run performs no rewrite and reports 0 peak working bytes.
    let (_noop_reader, noop_report) = open_migrated(
        &mig_dir.0,
        &SearchStorageMigrationOptions::new(
            SearchOutOfCoreStorageFormat::CompactDeduplicated,
            true,
        ),
    )
    .unwrap();
    assert!(!noop_report.migrated);
    assert_eq!(noop_report.peak_working_memory_bytes, 0);
}

fn sample_memory_documents(count: usize, dim: usize) -> Vec<SearchDocument> {
    sample_documents(count, dim)
        .into_iter()
        .enumerate()
        .map(|(i, mut doc)| {
            let ext_id = format!("{i:04}");
            doc.id = format!("memory:{ext_id}");
            doc.metadata
                .insert("kind".to_string(), "memory".to_string());
            doc.metadata.insert("external_id".to_string(), ext_id);
            doc
        })
        .collect()
}

fn doc_to_row(doc: &SearchDocument) -> crate::SearchProjectionRow {
    crate::SearchProjectionRow {
        kind: crate::SearchProjectionKind::Memory,
        external_id: doc
            .id
            .strip_prefix("memory:")
            .expect("memory document id")
            .to_string(),
        title: doc.title.clone(),
        body: doc.content.clone(),
        embedding: doc.embedding.clone(),
        source_id: None,
        metadata: doc.metadata.clone(),
    }
}

fn assert_all_segments_use_format(
    reader: &SearchOutOfCoreReader,
    expected: SearchOutOfCoreStorageFormat,
    context: &str,
) {
    assert_eq!(
        reader.manifest.min_reader_version,
        expected.min_reader_version(),
        "{context}: selector min_reader_version drifted"
    );
    assert!(
        !reader.manifest.segments.is_empty(),
        "{context}: expected non-empty segment list"
    );
    for segment in &reader.manifest.segments {
        assert_eq!(
            segment.metadata_encoding,
            expected.metadata_encoding(),
            "{context}: segment {} metadata_encoding drifted",
            segment.segment_id
        );
        assert_eq!(
            segment.vector_storage,
            expected.vector_storage_mode(),
            "{context}: segment {} vector_storage drifted",
            segment.segment_id
        );
    }
}

#[test]
fn upgraded_v6_and_v5_profiles_survive_ordinary_writes_compaction_and_reopen() {
    let all_docs = sample_memory_documents(32, 64);
    let backend = if cfg!(feature = "vector-search") {
        Some(hawdb_core::VectorIndexBackend::default())
    } else {
        None
    };

    for (label, target) in [
        (
            "v6-lifecycle",
            SearchOutOfCoreStorageFormat::CompactDeduplicated,
        ),
        ("v5-lifecycle", SearchOutOfCoreStorageFormat::MetadataBlocks),
    ] {
        let dir = TempDir::new(label);
        let initial_docs = all_docs[..16].to_vec();
        build_projection(
            &dir.0,
            &initial_docs,
            SearchOutOfCoreStorageFormat::Compatible,
            backend,
        );

        // 1. Authorized startup migration upgrades legacy v3 -> target (v5 or v6).
        let (reader, migrated_report) =
            open_migrated(&dir.0, &SearchStorageMigrationOptions::new(target, true)).unwrap();
        assert!(migrated_report.migrated);
        assert_all_segments_use_format(&reader, target, "after migration");

        // 2. Ordinary incremental delta append (`prepare_delta` with default
        //    options, no explicit format override) must inherit the upgraded
        //    profile on the new segment and selector.
        let append_docs = all_docs[16..24].to_vec();
        SearchOutOfCoreGenerationWriter::prepare_delta(
            &reader,
            crate::SearchProjectionDelta {
                upserts: append_docs.iter().map(doc_to_row).collect(),
                source_graph_commit_epoch: Some(11),
                ..Default::default()
            },
            SearchOutOfCoreGenerationBuildOptions {
                vector_backend: backend,
                ..Default::default()
            },
        )
        .unwrap()
        .finish()
        .unwrap();

        let after_delta = SearchOutOfCoreReader::open(&dir.0).unwrap();
        assert_eq!(after_delta.manifest.segments.len(), 2);
        assert_all_segments_use_format(&after_delta, target, "after prepare_delta");

        // 3. Ordinary streamed mutation (upsert + delete + append using default
        //    options) must also inherit the upgraded profile.
        let mut expected_docs: Vec<SearchDocument> = all_docs[..24].to_vec();
        let mut edited = expected_docs[2].clone();
        edited.title = format!("Edited Title {label}");
        edited.content = format!(
            "HawDB embedded search edited document testing upgraded profile preservation {label}."
        );
        expected_docs[2] = edited.clone();
        let deleted_id = expected_docs[5].id.clone();
        expected_docs.remove(5);
        let extra_doc = all_docs[24].clone();
        expected_docs.push(extra_doc.clone());

        {
            let mut mutator = SearchOutOfCoreGenerationWriter::prepare_streamed_delta(
                &after_delta,
                SearchOutOfCoreGenerationBuildOptions {
                    vector_backend: backend,
                    source_graph_commit_epoch: Some(12),
                    ..Default::default()
                },
            )
            .unwrap();
            upsert_document(&mut mutator, edited).unwrap();
            mutator.delete(&deleted_id).unwrap();
            upsert_document(&mut mutator, extra_doc).unwrap();
            mutator.finish().unwrap();
        }

        let after_mutation = SearchOutOfCoreReader::open(&dir.0).unwrap();
        assert_eq!(after_mutation.manifest.segments.len(), 3);
        assert!(!after_mutation.manifest.mutation_runs.is_empty());
        assert_all_segments_use_format(&after_mutation, target, "after streamed mutation");

        // 4. Ordinary segment compaction (default options) rewrites all active
        //    segments into a single compacted segment; it must keep the
        //    upgraded profile and never silently downgrade min_reader_version.
        let compaction_policy = crate::SearchOutOfCoreSegmentCompactionPolicy::new(
            std::num::NonZeroUsize::new(2).unwrap(),
            std::num::NonZeroU64::new(256 * 1024 * 1024).unwrap(),
        )
        .unwrap();
        let compacted_report = SearchOutOfCoreGenerationWriter::compact_segments(
            &after_mutation,
            compaction_policy,
            SearchOutOfCoreGenerationBuildOptions {
                vector_backend: backend,
                ..Default::default()
            },
        )
        .unwrap()
        .expect("compaction must run across 3 segments");
        assert!(compacted_report.source_segment_count() >= 2);

        let after_compaction = SearchOutOfCoreReader::open(&dir.0).unwrap();
        assert_eq!(after_compaction.manifest.segments.len(), 1);
        assert!(after_compaction.manifest.mutation_runs.is_empty());
        assert_all_segments_use_format(&after_compaction, target, "after compaction");

        // Verify bit-exact hydration and query results across the compacted
        // upgraded projection.
        let expected_ids: Vec<String> = expected_docs.iter().map(|d| d.id.clone()).collect();
        assert_documents_bit_exact(
            &after_compaction
                .hydrate_documents(&expected_ids)
                .unwrap()
                .documents,
            &expected_docs,
        );
        #[cfg(feature = "full-text-search")]
        {
            let hits = after_compaction
                .search_hits(
                    "preservation",
                    None,
                    SearchMode::Text,
                    query_options(10, BTreeMap::new()),
                    SearchOutOfCoreExecutionContext::default(),
                    SearchHitHydration::Metadata,
                )
                .unwrap();
            assert!(hits.result.hits.iter().any(|h| h.id == all_docs[2].id));
        }
        #[cfg(feature = "vector-search")]
        {
            let query_vec = expected_docs[0].embedding.as_deref().unwrap();
            let hits = after_compaction
                .search_hits(
                    "",
                    Some(query_vec),
                    SearchMode::Vector,
                    query_options(5, BTreeMap::new()),
                    exact_execution(),
                    SearchHitHydration::Metadata,
                )
                .unwrap();
            assert_eq!(hits.result.hits[0].id, expected_docs[0].id);
        }

        // 5. Metadata-only epoch advance preserves min_reader_version.
        after_compaction
            .advance_source_graph_commit_epoch(20)
            .unwrap();
        let after_epoch = SearchOutOfCoreReader::open(&dir.0).unwrap();
        assert_all_segments_use_format(&after_epoch, target, "after epoch advance");

        // 6. Standalone full-replacement rebuild on the upgraded root without
        //    explicit `with_storage_format` must also keep the upgraded profile.
        let mut rebuild = SearchOutOfCoreGenerationWriter::create(
            &dir.0,
            SearchOutOfCoreGenerationBuildOptions {
                vector_backend: backend,
                source_graph_commit_epoch: Some(21),
                ..Default::default()
            },
        )
        .unwrap();
        for doc in &expected_docs {
            rebuild.push(doc.clone()).unwrap();
        }
        rebuild.finish().unwrap();

        let after_rebuild = SearchOutOfCoreReader::open(&dir.0).unwrap();
        assert_all_segments_use_format(&after_rebuild, target, "after full replacement");
        assert_documents_bit_exact(
            &after_rebuild
                .hydrate_documents(&expected_ids)
                .unwrap()
                .documents,
            &expected_docs,
        );
    }
}

#[cfg(feature = "vector-search")]
#[test]
fn compact_deduplicated_diskann_mutations_reclaim_superseded_generations() {
    let dir = TempDir::new("compact-dedup-cleanup");
    let docs = sample_memory_documents(32, 64);
    let backend = Some(hawdb_core::VectorIndexBackend::default());

    let mut initial = SearchOutOfCoreGenerationWriter::create(
        &dir.0,
        SearchOutOfCoreGenerationBuildOptions {
            vector_backend: backend,
            source_graph_commit_epoch: Some(1),
            ..Default::default()
        },
    )
    .unwrap()
    .with_storage_format(SearchOutOfCoreStorageFormat::CompactDeduplicated);
    for doc in &docs[..24] {
        initial.push(doc.clone()).unwrap();
    }
    initial.finish().unwrap();

    // Create a mutation run targeting segment 0 (which stores embeddings only in
    // HDANN002 + ID-only HDVSEG03), then compact and publish another delta so
    // previous/superseded generations trigger full cleanup verification.
    let reader = SearchOutOfCoreReader::open(&dir.0).unwrap();
    let mut updated = docs[3].clone();
    updated.content = "Updated content for CompactDeduplicated DiskANN cleanup test".into();
    let mut delta = SearchOutOfCoreGenerationWriter::prepare_streamed_delta(
        &reader,
        SearchOutOfCoreGenerationBuildOptions {
            vector_backend: backend,
            source_graph_commit_epoch: Some(2),
            ..Default::default()
        },
    )
    .unwrap();
    upsert_document(&mut delta, updated).unwrap();
    delta.delete(&docs[7].id).unwrap();
    upsert_document(&mut delta, docs[24].clone()).unwrap();
    delta.finish().unwrap();
    drop(reader);

    let after_delta = SearchOutOfCoreReader::open(&dir.0).unwrap();
    assert!(!after_delta.manifest.mutation_runs.is_empty());
    let policy = crate::SearchOutOfCoreSegmentCompactionPolicy::new(
        std::num::NonZeroUsize::new(2).unwrap(),
        std::num::NonZeroU64::new(256 * 1024 * 1024).unwrap(),
    )
    .unwrap();
    let compact_report = SearchOutOfCoreGenerationWriter::compact_segments(
        &after_delta,
        policy,
        SearchOutOfCoreGenerationBuildOptions {
            vector_backend: backend,
            ..Default::default()
        },
    )
    .unwrap()
    .expect("compaction must merge initial + delta segments");
    drop(after_delta);
    let compact_cleanup = compact_report.build().cleanup_outcome();
    assert!(
        !compact_cleanup.closure_unverified,
        "compaction cleanup failed verification: {compact_cleanup:?}"
    );

    // One more write pushes generations 1 and 2 older than `current - 1`,
    // forcing cleanup to verify `previous` (which still carries mutation runs)
    // and reclaim superseded generations on disk.
    let reader2 = SearchOutOfCoreReader::open(&dir.0).unwrap();
    let mut delta2 = SearchOutOfCoreGenerationWriter::prepare_streamed_delta(
        &reader2,
        SearchOutOfCoreGenerationBuildOptions {
            vector_backend: backend,
            source_graph_commit_epoch: Some(3),
            ..Default::default()
        },
    )
    .unwrap();
    let mut updated2 = docs[5].clone();
    updated2.content = "Second update after compaction".into();
    upsert_document(&mut delta2, updated2).unwrap();
    upsert_document(&mut delta2, docs[25].clone()).unwrap();
    let (_, build2, _) = delta2.finish().unwrap();
    drop(reader2);
    let cleanup2 = build2.cleanup_outcome();

    assert!(
        !cleanup2.closure_unverified,
        "post-compaction cleanup must verify closure with mutation runs: {cleanup2:?}"
    );
    assert!(
        !cleanup2.retry_required,
        "post-compaction cleanup must complete without retry: {cleanup2:?}"
    );
    assert!(
        cleanup2.deleted_files > 0,
        "superseded generation files must be deleted: {cleanup2:?}"
    );

    // Explicitly verify a second cleanup pass under a lease succeeds with 0
    // unverified failures even while mutation runs remain active.
    let reader3 = SearchOutOfCoreReader::open(&dir.0).unwrap();
    assert!(!reader3.manifest.mutation_runs.is_empty());
    drop(reader3);
    let reader4 = SearchOutOfCoreReader::open(&dir.0).unwrap();
    let mut extra_delta = SearchOutOfCoreGenerationWriter::prepare_streamed_delta(
        &reader4,
        SearchOutOfCoreGenerationBuildOptions {
            vector_backend: backend,
            source_graph_commit_epoch: Some(4),
            ..Default::default()
        },
    )
    .unwrap();
    upsert_document(&mut extra_delta, docs[26].clone()).unwrap();
    let (_, build3, _) = extra_delta.finish().unwrap();
    drop(reader4);
    let cleanup3 = build3.cleanup_outcome();
    assert!(!cleanup3.closure_unverified, "{cleanup3:?}");
}

#[test]
fn compact_deduplicated_migration_retires_legacy_resident_snapshot() {
    let docs = sample_documents(24, 64);
    let ids: Vec<String> = docs.iter().map(|d| d.id.clone()).collect();
    let dir = TempDir::new("compact-dedup-retire-snapshot");
    let mut index = crate::SearchIndex::open(&dir.0).unwrap();
    for doc in &docs {
        index.upsert(doc.clone()).unwrap();
    }
    index.checkpoint().unwrap();
    drop(index);

    let before_reader = SearchOutOfCoreReader::open(&dir.0).unwrap();
    let _before_snapshot = before_reader
        .manifest
        .resident_snapshot
        .expect("checkpointed search projection must carry a legacy resident_snapshot");
    let before_generation = before_reader.manifest.generation;
    let before_snapshot_file = crate::resident_snapshot_file(before_generation);
    assert!(!before_reader.manifest.resident_snapshot_absent);
    for alias in crate::out_of_core::RESIDENT_COMPATIBILITY_ALIASES {
        assert!(
            dir.0.join(alias).exists(),
            "expected v1 resident compatibility alias {alias} before migration"
        );
    }
    assert!(dir.0.join(&before_snapshot_file).exists());
    drop(before_reader);

    let dir_bytes = |path: &Path| -> u64 {
        std::fs::read_dir(path)
            .unwrap()
            .filter_map(|entry| entry.ok())
            .filter_map(|entry| entry.metadata().ok())
            .filter(|meta| meta.is_file())
            .map(|meta| meta.len())
            .sum()
    };
    let before_bytes = dir_bytes(&dir.0);

    // Pre-publish failure leaves the legacy snapshot, aliases, and selector intact.
    inject_fail_before_publish(true);
    let failed = open_migrated(
        &dir.0,
        &SearchStorageMigrationOptions::new(
            SearchOutOfCoreStorageFormat::CompactDeduplicated,
            true,
        ),
    );
    assert!(failed.is_err());
    for alias in crate::out_of_core::RESIDENT_COMPATIBILITY_ALIASES {
        assert!(
            dir.0.join(alias).exists(),
            "pre-publish failure must keep v1 alias {alias}"
        );
    }
    assert!(dir.0.join(&before_snapshot_file).exists());

    // Migration to CompactDeduplicated drops resident_snapshot and reclaims all
    // unsuffixed v1 compatibility aliases as well as the old generation's files.
    let (after_reader, report) = open_migrated(
        &dir.0,
        &SearchStorageMigrationOptions::new(
            SearchOutOfCoreStorageFormat::CompactDeduplicated,
            true,
        ),
    )
    .unwrap();
    assert!(report.migrated);
    assert_eq!(report.document_count, docs.len());
    assert!(after_reader.manifest.resident_snapshot.is_none());
    assert!(after_reader.manifest.resident_snapshot_absent);
    for alias in crate::out_of_core::RESIDENT_COMPATIBILITY_ALIASES {
        assert!(
            !dir.0.join(alias).exists(),
            "migrated root must not leave orphan v1 alias {alias}"
        );
    }
    assert!(!dir.0.join(&before_snapshot_file).exists());
    assert!(
        !dir.0
            .join(format!(
                "search_projection_segment_payloads.{before_generation}.hawdb"
            ))
            .exists(),
        "old generation segment payload must be cleaned up"
    );
    let after_bytes = dir_bytes(&dir.0);
    assert!(
        after_bytes < before_bytes,
        "migrated directory must shrink on disk after retiring resident_snapshot: before={before_bytes}, after={after_bytes}"
    );
    assert_documents_bit_exact(
        &after_reader.hydrate_documents(&ids).unwrap().documents,
        &docs,
    );
    drop(after_reader);

    // Reopening from scratch reads all documents losslessly without any unnumbered alias.
    let reopened = SearchOutOfCoreReader::open(&dir.0).unwrap();
    assert_documents_bit_exact(&reopened.hydrate_documents(&ids).unwrap().documents, &docs);
    drop(reopened);

    // Re-running migration is now an idempotent no-op.
    let (_, noop) = open_migrated(
        &dir.0,
        &SearchStorageMigrationOptions::new(
            SearchOutOfCoreStorageFormat::CompactDeduplicated,
            true,
        ),
    )
    .unwrap();
    assert!(!noop.migrated);
}

#[test]
fn unnumbered_v1_aliases_preserved_until_active_and_fallbacks_retire_resident_state() {
    use crate::generation_cleanup::{
        once::PreparedCleanup, SearchProjectionCleanupOptions, SearchProjectionCleanupState,
    };

    let docs = sample_documents(16, 32);
    let ids: Vec<String> = docs.iter().map(|d| d.id.clone()).collect();
    let dir = TempDir::new("v1-aliases-cleanup-guard");
    let mut index = crate::SearchIndex::open(&dir.0).unwrap();
    for doc in &docs {
        index.upsert(doc.clone()).unwrap();
    }
    index.checkpoint().unwrap();
    drop(index);

    let v1_manifest_bytes = std::fs::read(dir.0.join(OUT_OF_CORE_MANIFEST_FILE)).unwrap();

    // Negative check 1: while still on v1 Compatible (FullResidencyMaintenance),
    // cleanup passes must never delete any of the four unnumbered aliases.
    {
        let publication = SearchProjectionPublishLease::acquire_for_cleanup(&dir.0).unwrap();
        assert!(!captured_selectors_allow_retiring_resident_aliases(
            &publication
        ));
        let task = RuntimeTaskContext::default();
        let memory = crate::build_memory::BuildMemory::new(&task).unwrap();
        let once_report = PreparedCleanup::prepare(&dir.0, &memory, &task)
            .unwrap()
            .run_under_publication(
                &dir.0,
                SearchProjectionCleanupOptions::default(),
                &task,
                &publication,
                &Default::default(),
                None,
            );
        assert_eq!(once_report.deleted_files, 0);
        let retry_report = SearchProjectionCleanupState::default().run_under_publication(
            &dir.0,
            SearchProjectionCleanupOptions::default(),
            &publication,
            &Default::default(),
            None,
        );
        assert_eq!(retry_report.deleted_files, 0);
    }
    for alias in crate::out_of_core::RESIDENT_COMPATIBILITY_ALIASES {
        assert!(
            dir.0.join(alias).exists(),
            "v1 Compatible root must keep {alias}"
        );
    }
    // Reopening via SearchIndex still reads all documents cleanly.
    let reopened_v1 = crate::SearchIndex::open(&dir.0).unwrap();
    assert_eq!(reopened_v1.document_count(), docs.len());
    drop(reopened_v1);

    // Migrate to CompactDeduplicated, then simulate leftover orphan aliases from
    // an older binary alongside a retained v1 fallback selector (.prev / .synced).
    let (migrated_reader, report) = open_migrated(
        &dir.0,
        &SearchStorageMigrationOptions::new(
            SearchOutOfCoreStorageFormat::CompactDeduplicated,
            true,
        ),
    )
    .unwrap();
    assert!(report.migrated);
    drop(migrated_reader);
    for alias in crate::out_of_core::RESIDENT_COMPATIBILITY_ALIASES {
        assert!(!dir.0.join(alias).exists(), "migration must retire {alias}");
    }

    // Simulate the three non-snapshot compatibility aliases left orphaned by
    // pre-#2485 binaries that unlinked only `search_projection.hawdb`.
    let orphan_aliases = [
        crate::SEARCH_SEGMENT_PAYLOAD_FILE,
        crate::SEARCH_SEGMENT_DESCRIPTOR_FILE,
        crate::lexical_projection::MANIFEST_FILE,
    ];
    for alias in orphan_aliases {
        std::fs::write(dir.0.join(alias), b"legacy alias bytes").unwrap();
    }

    // Negative check 2: if a fallback selector (.prev or .synced) still points
    // to a v1 generation, cleanup must preserve all unnumbered aliases.
    for fallback in [PREVIOUS_MANIFEST_FILE, SYNCED_MANIFEST_FILE] {
        std::fs::write(dir.0.join(fallback), &v1_manifest_bytes).unwrap();
        let publication = SearchProjectionPublishLease::acquire_for_cleanup(&dir.0).unwrap();
        assert!(!captured_selectors_allow_retiring_resident_aliases(
            &publication
        ));
        let retry_report = SearchProjectionCleanupState::default().run_under_publication(
            &dir.0,
            SearchProjectionCleanupOptions::default(),
            &publication,
            &Default::default(),
            None,
        );
        assert_eq!(retry_report.deleted_files, 0);
        for alias in orphan_aliases {
            assert!(
                dir.0.join(alias).exists(),
                "fallback {fallback} referencing v1 must keep {alias}"
            );
        }
        std::fs::remove_file(dir.0.join(fallback)).unwrap();
    }

    // Negative check 3: even when all selectors are CompactDeduplicated, an open
    // governed/admitted reader (`has_readers() == true`) defers alias deletion.
    let governor = crate::build_memory::read::tests::governor();
    let permit = governor
        .try_admit(
            hawdb_qos::RuntimeWorkRequest::background_maintenance(8 << 20).with_io_wave_slots(1),
        )
        .unwrap();
    let task = permit.bind_task_context(Default::default());
    let memory = crate::build_memory::BuildMemory::new(&task).unwrap();
    let admission = crate::build_memory::read::ReadAdmission {
        memory: &memory,
        task: &task,
        permit: crate::build_memory::read::ReadPermit::Governed(&permit),
    };
    let project = hawdb_storage::file_descriptors::ProjectFileDescriptors::acquire(
        &dir.0,
        hawdb_storage::file_descriptors::DEFAULT_MAX_OPEN_FILES,
    )
    .unwrap();
    let live_reader =
        crate::out_of_core::admitted_root::open(crate::out_of_core::admitted_root::OpenContext {
            root: &dir.0,
            config: SearchOutOfCoreConfig::default(),
            analyzer_lexicon: crate::SearchAnalyzerLexicon::default(),
            lexical_term_policy: crate::SearchLexicalTermPolicy::default(),
            lexical_source_policy: crate::SearchLexicalSourcePolicy::default(),
            admission: Some(&admission),
            project: Some(&project),
            max_artifact_read_bytes: 32 << 20,
            publication: None,
            stationary: None,
            expected_stationary_manifest: None,
            allow_under_exclusive_migration: false,
        })
        .unwrap();
    {
        let publication = SearchProjectionPublishLease::acquire_for_cleanup(&dir.0).unwrap();
        assert!(publication.has_readers());
        assert!(!captured_selectors_allow_retiring_resident_aliases(
            &publication
        ));
        let retry_report = SearchProjectionCleanupState::default().run_under_publication(
            &dir.0,
            SearchProjectionCleanupOptions::default(),
            &publication,
            &Default::default(),
            None,
        );
        assert_eq!(retry_report.deleted_files, 0);
        for alias in orphan_aliases {
            assert!(dir.0.join(alias).exists());
        }
    }
    drop(live_reader);
    drop(memory);
    drop(task);
    drop(permit);
    drop(project);
    drop(governor);

    // Negative check 4: if an active CompactDeduplicated manifest explicitly
    // references an unnumbered alias in its segment list, keep all aliases.
    let active_bytes = std::fs::read(dir.0.join(OUT_OF_CORE_MANIFEST_FILE)).unwrap();
    let mut patched = SearchOutOfCoreManifestBody::decode(&active_bytes).unwrap();
    let original_payload_file = patched.segments[0].payload_file.clone();
    patched.segments[0].payload_file = crate::SEARCH_SEGMENT_PAYLOAD_FILE.to_string();
    assert!(!crate::out_of_core::manifest_allows_retiring_resident_aliases(&patched));
    patched.segments[0].payload_file = original_payload_file;
    assert!(crate::out_of_core::manifest_allows_retiring_resident_aliases(&patched));

    // Positive check: once all selectors are CompactDeduplicated (no v1 fallback)
    // and no readers hold the root, cleanup reclaims all leftover orphan aliases.
    {
        let publication = SearchProjectionPublishLease::acquire_for_cleanup(&dir.0).unwrap();
        assert!(captured_selectors_allow_retiring_resident_aliases(
            &publication
        ));
        let retry_report = SearchProjectionCleanupState::default().run_under_publication(
            &dir.0,
            SearchProjectionCleanupOptions::default(),
            &publication,
            &Default::default(),
            None,
        );
        assert_eq!(
            retry_report.deleted_files, 3,
            "retry_report={retry_report:?}"
        );
        assert!(
            !retry_report.retry_required,
            "unexpected retry_required: {retry_report:?}"
        );
    }
    for alias in crate::out_of_core::RESIDENT_COMPATIBILITY_ALIASES {
        assert!(
            !dir.0.join(alias).exists(),
            "orphan alias {alias} must be reclaimed once safe"
        );
    }
    let reopened = SearchOutOfCoreReader::open(&dir.0).unwrap();
    assert_documents_bit_exact(&reopened.hydrate_documents(&ids).unwrap().documents, &docs);
}

#[test]
fn mixed_legacy_and_upgraded_segments_preserve_profile_through_writes_and_compaction() {
    let all_docs = sample_memory_documents(24, 64);
    let backend = if cfg!(feature = "vector-search") {
        Some(hawdb_core::VectorIndexBackend::default())
    } else {
        None
    };

    for (label, target) in [
        (
            "mixed-v3-v6",
            SearchOutOfCoreStorageFormat::CompactDeduplicated,
        ),
        ("mixed-v3-v5", SearchOutOfCoreStorageFormat::MetadataBlocks),
    ] {
        let dir = TempDir::new(label);
        // Segment 0: legacy Compatible (v3).
        build_projection(
            &dir.0,
            &all_docs[..8],
            SearchOutOfCoreStorageFormat::Compatible,
            backend,
        );
        let v3_reader = SearchOutOfCoreReader::open(&dir.0).unwrap();
        assert_eq!(
            v3_reader.manifest.min_reader_version,
            manifest_version::CONTENT_BLOCKS_VERSION
        );

        // Segment 1: upgraded (v5 or v6), forming a real mixed old+new closure.
        {
            let mut mutator = SearchOutOfCoreGenerationWriter::prepare_streamed_delta(
                &v3_reader,
                SearchOutOfCoreGenerationBuildOptions {
                    vector_backend: backend,
                    source_graph_commit_epoch: Some(11),
                    ..Default::default()
                },
            )
            .unwrap();
            mutator.set_storage_format_for_tests(target);
            for doc in &all_docs[8..16] {
                upsert_document(&mut mutator, doc.clone()).unwrap();
            }
            mutator.finish().unwrap();
        }

        let mixed = SearchOutOfCoreReader::open(&dir.0).unwrap();
        assert_eq!(mixed.manifest.segments.len(), 2);
        assert_eq!(
            mixed.manifest.segments[0].metadata_encoding,
            metadata_blocks::MetadataEncoding::Stream1
        );
        assert_eq!(
            mixed.manifest.segments[1].metadata_encoding,
            target.metadata_encoding()
        );
        assert_eq!(
            mixed.manifest.segments[1].vector_storage,
            target.vector_storage_mode()
        );
        assert_eq!(
            mixed.manifest.min_reader_version,
            target.min_reader_version()
        );

        // Ordinary incremental write on the mixed closure inherits the highest
        // active profile (`target`) for Segment 2.
        SearchOutOfCoreGenerationWriter::prepare_delta(
            &mixed,
            crate::SearchProjectionDelta {
                upserts: all_docs[16..24].iter().map(doc_to_row).collect(),
                source_graph_commit_epoch: Some(12),
                ..Default::default()
            },
            SearchOutOfCoreGenerationBuildOptions {
                vector_backend: backend,
                ..Default::default()
            },
        )
        .unwrap()
        .finish()
        .unwrap();

        let after_append = SearchOutOfCoreReader::open(&dir.0).unwrap();
        assert_eq!(after_append.manifest.segments.len(), 3);
        assert_eq!(
            after_append.manifest.segments[2].metadata_encoding,
            target.metadata_encoding()
        );
        assert_eq!(
            after_append.manifest.segments[2].vector_storage,
            target.vector_storage_mode()
        );
        assert_eq!(
            after_append.manifest.min_reader_version,
            target.min_reader_version()
        );

        // Pairwise compaction merges legacy Segment 0 + upgraded Segment 1 into
        // an upgraded segment, keeping Segment 2 upgraded.
        let pairwise = crate::SearchOutOfCoreSegmentCompactionPolicy::new(
            std::num::NonZeroUsize::new(2).unwrap(),
            std::num::NonZeroU64::new(256 * 1024 * 1024).unwrap(),
        )
        .unwrap()
        .with_max_merge_segments(std::num::NonZeroUsize::new(2).unwrap())
        .unwrap();
        SearchOutOfCoreGenerationWriter::compact_segments(
            &after_append,
            pairwise,
            SearchOutOfCoreGenerationBuildOptions {
                vector_backend: backend,
                ..Default::default()
            },
        )
        .unwrap()
        .expect("pairwise compaction over mixed segments");

        let after_compact = SearchOutOfCoreReader::open(&dir.0).unwrap();
        assert_eq!(after_compact.manifest.segments.len(), 2);
        assert_all_segments_use_format(&after_compact, target, "after mixed-segment compaction");

        let all_ids: Vec<String> = all_docs.iter().map(|d| d.id.clone()).collect();
        assert_documents_bit_exact(
            &after_compact.hydrate_documents(&all_ids).unwrap().documents,
            &all_docs,
        );
        #[cfg(feature = "vector-search")]
        {
            // Query vectors originating from both the legacy segment (doc 0)
            // and the upgraded segment (doc 12).
            for idx in [0usize, 12usize, 20usize] {
                let query_vec = all_docs[idx].embedding.as_deref().unwrap();
                let hits = after_compact
                    .search_hits(
                        "",
                        Some(query_vec),
                        SearchMode::Vector,
                        query_options(5, BTreeMap::new()),
                        exact_execution(),
                        SearchHitHydration::Metadata,
                    )
                    .unwrap();
                assert_eq!(hits.result.hits[0].id, all_docs[idx].id);
            }
        }
    }
}

/// Local reproducible paired CPU, memory, and disk comparison at embedded
/// corpus scale (2,048 documents x 768-dim embeddings with DiskANN).
///
/// Replay in release mode:
/// `cargo test --release --locked -p hawdb-search --all-features --lib realistic_paired_format_measurement -- --ignored --nocapture`
#[cfg(all(feature = "full-text-search", feature = "vector-search"))]
#[test]
#[ignore = "local release-profile paired measurement"]
fn realistic_paired_format_measurement() {
    use std::time::Instant;

    let doc_count = 2_048usize;
    let dim = 768usize;
    let docs = sample_documents(doc_count, dim);
    let query_vec = docs[42].embedding.as_deref().unwrap();
    let sample_ids: Vec<String> = (0..20)
        .map(|i| docs[i * 97 % doc_count].id.clone())
        .collect();
    let mut filters = BTreeMap::new();
    filters.insert("space_id".to_string(), "alpha".to_string());
    filters.insert("tag".to_string(), "topic-00".to_string());

    for (label, format) in [
        ("compatible_v3", SearchOutOfCoreStorageFormat::Compatible),
        (
            "metadata_blocks_v5",
            SearchOutOfCoreStorageFormat::MetadataBlocks,
        ),
        (
            "compact_deduplicated_v6",
            SearchOutOfCoreStorageFormat::CompactDeduplicated,
        ),
    ] {
        let dir = TempDir::new(label);
        let build_start = Instant::now();
        let mut options = SearchOutOfCoreGenerationBuildOptions {
            vector_backend: Some(hawdb_core::VectorIndexBackend::default()),
            ..Default::default()
        };
        options.source_graph_commit_epoch = Some(10);
        let mut writer = SearchOutOfCoreGenerationWriter::create(&dir.0, options)
            .unwrap()
            .with_storage_format(format);
        for doc in &docs {
            writer.push(doc.clone()).unwrap();
        }
        let build_report = writer.finish().unwrap();
        let build_ms = build_start.elapsed().as_secs_f64() * 1000.0;

        let reader = SearchOutOfCoreReader::open(&dir.0).unwrap();
        let total_bytes = manifest_artifact_bytes(&reader.manifest);
        let content_bytes: u64 = reader.manifest.segments.iter().map(|s| s.payload_len).sum();
        let metadata_bytes: u64 = reader
            .manifest
            .segments
            .iter()
            .map(|s| s.metadata_payload_len)
            .sum();
        let vector_sidecar_bytes: u64 = reader
            .manifest
            .segments
            .iter()
            .map(|s| s.vector_payload_len)
            .sum();
        let vector_index_bytes: u64 = reader
            .manifest
            .segments
            .iter()
            .map(|s| s.rabitq_artifact_len.unwrap_or(0))
            .sum();

        // Warmup
        let _ = reader.hydrate_documents(&sample_ids).unwrap();
        let _ = reader
            .search_hits(
                "compression stability",
                None,
                SearchMode::Text,
                query_options(20, filters.clone()),
                SearchOutOfCoreExecutionContext::default(),
                SearchHitHydration::Metadata,
            )
            .unwrap();
        let _ = reader
            .search_hits(
                "",
                Some(query_vec),
                SearchMode::Vector,
                query_options(10, BTreeMap::new()),
                SearchOutOfCoreExecutionContext::default(),
                SearchHitHydration::Metadata,
            )
            .unwrap();

        let hydrate_start = Instant::now();
        let hydrate_iters = 30;
        for _ in 0..hydrate_iters {
            let out = reader.hydrate_documents(&sample_ids).unwrap();
            assert_eq!(out.documents.len(), sample_ids.len());
        }
        let hydrate_ms = hydrate_start.elapsed().as_secs_f64() * 1000.0 / hydrate_iters as f64;

        let text_start = Instant::now();
        let text_iters = 50;
        let mut text_meta_read = 0u64;
        for _ in 0..text_iters {
            let out = reader
                .search_hits(
                    "compression stability",
                    None,
                    SearchMode::Text,
                    query_options(20, filters.clone()),
                    SearchOutOfCoreExecutionContext::default(),
                    SearchHitHydration::Metadata,
                )
                .unwrap();
            text_meta_read = out.metrics.metadata_segment_bytes_read;
            assert!(!out.result.hits.is_empty());
        }
        let text_ms = text_start.elapsed().as_secs_f64() * 1000.0 / text_iters as f64;

        let vec_start = Instant::now();
        let vec_iters = 50;
        for _ in 0..vec_iters {
            let out = reader
                .search_hits(
                    "",
                    Some(query_vec),
                    SearchMode::Vector,
                    query_options(10, BTreeMap::new()),
                    SearchOutOfCoreExecutionContext::default(),
                    SearchHitHydration::Metadata,
                )
                .unwrap();
            assert_eq!(out.result.hits[0].id, docs[42].id);
        }
        let vec_ms = vec_start.elapsed().as_secs_f64() * 1000.0 / vec_iters as f64;

        let exact_start = Instant::now();
        let exact_iters = 10;
        for _ in 0..exact_iters {
            let out = reader
                .search_hits(
                    "",
                    Some(query_vec),
                    SearchMode::Vector,
                    query_options(10, BTreeMap::new()),
                    exact_execution(),
                    SearchHitHydration::Metadata,
                )
                .unwrap();
            assert_eq!(out.result.hits[0].id, docs[42].id);
        }
        let exact_ms = exact_start.elapsed().as_secs_f64() * 1000.0 / exact_iters as f64;

        eprintln!(
            "PHASE_C_MEASURE format={label} docs={doc_count} dim={dim} \
             total_bytes={total_bytes} content_bytes={content_bytes} \
             metadata_bytes={metadata_bytes} vector_sidecar_bytes={vector_sidecar_bytes} \
             vector_index_bytes={vector_index_bytes} build_ms={build_ms:.2} \
             rabitq_peak_working_bytes={} hydrate20_ms={hydrate_ms:.3} \
             text_filtered_ms={text_ms:.3} text_meta_bytes_read={text_meta_read} \
             diskann_vec_ms={vec_ms:.3} exact_vec_ms={exact_ms:.3}",
            build_report.rabitq_peak_build_working_bytes
        );

        if format == SearchOutOfCoreStorageFormat::Compatible {
            drop(reader);
            let mig_start = Instant::now();
            let (_, mig_report) = open_migrated(
                &dir.0,
                &SearchStorageMigrationOptions::new(
                    SearchOutOfCoreStorageFormat::CompactDeduplicated,
                    true,
                ),
            )
            .unwrap();
            let mig_ms = mig_start.elapsed().as_secs_f64() * 1000.0;
            eprintln!(
                "PHASE_C_MIGRATION docs={doc_count} dim={dim} \
                 before_bytes={} after_bytes={} peak_working_memory_bytes={} mig_ms={mig_ms:.2}",
                mig_report.previous_disk_bytes,
                mig_report.new_disk_bytes,
                mig_report.peak_working_memory_bytes
            );
        }
    }
}

#[test]
fn metadata_index_admits_prefetch_frame_and_retained_boundary_ids() {
    use hawdb_executor::{QueryMemoryClass, QueryMemoryLedger};
    let dir = TempDir::new("metadata-index-lease");
    let mut docs = sample_documents(1, 4);
    docs[0].id = "long-boundary".repeat(400);
    build_projection(
        &dir.0,
        &docs,
        SearchOutOfCoreStorageFormat::MetadataBlocks,
        None,
    );
    let reader = SearchOutOfCoreReader::open(&dir.0).unwrap();
    let artifact = &reader.segments[0];
    let segment = &artifact.descriptor.segments[0];
    let range = SearchOutOfCoreReader::artifact_layout_range(artifact, segment.segment_id)
        .unwrap()
        .metadata;
    // Bound the prefetch, frame growth, and coexistence of the frame and decoded IDs.
    for bytes in [1, 8192, 16384, 65536] {
        let limit = std::num::NonZeroUsize::new(bytes).unwrap();
        let ledger = QueryMemoryLedger::new(limit);
        let account = ledger.account(QueryMemoryClass::ExternalRead, "metadata index", limit);
        let result = metadata_blocks::read_index(
            artifact,
            segment,
            range,
            &mut SearchOutOfCoreMetrics::default(),
            Some(&account),
            None,
        );
        if bytes < 65536 {
            assert!(
                matches!(result, Err(HawDBError::ResourceBudgetExceeded(_))),
                "unexpected index admission at {bytes} bytes"
            );
        } else {
            let index = result.unwrap();
            assert_eq!(index.find_block_by_id(&docs[0].id), Some(0));
            let retained = size_of::<metadata_blocks::BlockEntry>() + 2 * docs[0].id.len();
            assert_eq!(bytes - account.available_bytes(), retained);
        }
        assert_eq!(account.available_bytes(), bytes);
    }
}

#[test]
fn text_seed_cache_retains_the_decoded_metadata_charge() {
    use hawdb_executor::{QueryMemoryClass, QueryMemoryLedger};
    let dir = TempDir::new("text-seed-cache-lease");
    let mut docs = sample_documents(2, 4);
    for doc in &mut docs {
        doc.metadata = (0..12).map(|i| (format!("k{i}"), "v".into())).collect();
    }
    build_projection(
        &dir.0,
        &docs,
        SearchOutOfCoreStorageFormat::MetadataBlocks,
        None,
    );
    let reader = SearchOutOfCoreReader::open(&dir.0).unwrap();
    let artifact = &reader.segments[0];
    let segment = &artifact.descriptor.segments[0];
    let layout =
        SearchOutOfCoreReader::artifact_layout_range(artifact, segment.segment_id).unwrap();
    let target = metadata_blocks::SegmentRef {
        artifact,
        segment,
        layout,
        max_uncompressed_bytes: u64::MAX,
    };
    let expected_bytes = docs
        .iter()
        .map(|doc| {
            size_of::<SearchMetadataDocument>()
                + doc.id.len()
                + doc
                    .metadata
                    .iter()
                    .map(|(key, value)| {
                        crate::build_memory::MAP_ENTRY_BYTES + key.len() + value.len()
                    })
                    .sum::<usize>()
        })
        .sum::<usize>();
    for bytes in [expected_bytes * 2, expected_bytes - 1] {
        let limit = std::num::NonZeroUsize::new(bytes).unwrap();
        let account = QueryMemoryLedger::new(limit).account(
            QueryMemoryClass::ExternalRead,
            "text seed",
            limit,
        );
        let result = metadata_blocks::read_block_for_id(
            target,
            &docs[0].id,
            &mut SearchOutOfCoreMetrics::default(),
            &account,
            &RuntimeTaskContext::default(),
        );
        if bytes >= expected_bytes {
            let (_, cached, charge) = result.unwrap();
            assert_eq!(cached.len(), docs.len());
            assert_eq!(charge.bytes(), expected_bytes);
            assert_eq!(bytes - account.available_bytes(), expected_bytes);
        } else {
            assert!(matches!(result, Err(HawDBError::ResourceBudgetExceeded(_))));
        }
        assert_eq!(account.available_bytes(), bytes);
    }
}

#[test]
fn metadata_block_remains_charged_until_consumed() {
    use hawdb_executor::{QueryMemoryClass, QueryMemoryLedger};
    let dir = TempDir::new("metadata-block-lease");
    build_projection(
        &dir.0,
        &sample_documents(12, 4),
        SearchOutOfCoreStorageFormat::MetadataBlocks,
        None,
    );
    let reader = SearchOutOfCoreReader::open(&dir.0).unwrap();
    let artifact = &reader.segments[0];
    let segment = &artifact.descriptor.segments[0];
    let range = SearchOutOfCoreReader::artifact_layout_range(artifact, segment.segment_id)
        .unwrap()
        .metadata;
    let mut metrics = SearchOutOfCoreMetrics::default();
    let index =
        metadata_blocks::read_index(artifact, segment, range, &mut metrics, None, None).unwrap();
    let entry = &index.entries[0];
    let limit = std::num::NonZeroUsize::new(1024 * 1024).unwrap();
    let ledger = QueryMemoryLedger::new(limit);
    let account = ledger.account(QueryMemoryClass::ExternalRead, "metadata block", limit);
    let block = metadata_blocks::read_block(
        artifact,
        range,
        entry,
        limit.get() as u64,
        &mut metrics,
        Some(&account),
        None,
    )
    .unwrap();
    assert_eq!(
        limit.get() - account.available_bytes(),
        entry.uncompressed_len as usize
    );
    drop(block);
    assert_eq!(account.available_bytes(), limit.get());
}

#[test]
fn metadata_read_documents_by_ids_skips_unmatched_records_and_budgets() {
    use hawdb_executor::{QueryMemoryClass, QueryMemoryLedger};
    let dir = TempDir::new("metadata-read-by-ids-filter");
    let mut docs = sample_documents(2, 4);
    // Give the unmatched sibling record a large metadata payload so decoding
    // it would clearly exceed the tight budget reserved for the matched ID.
    docs[1]
        .metadata
        .insert("large_unmatched".to_string(), "x".repeat(4096));
    build_projection(
        &dir.0,
        &docs,
        SearchOutOfCoreStorageFormat::MetadataBlocks,
        None,
    );
    let reader = SearchOutOfCoreReader::open(&dir.0).unwrap();
    let artifact = &reader.segments[0];
    let segment = &artifact.descriptor.segments[0];
    let layout =
        SearchOutOfCoreReader::artifact_layout_range(artifact, segment.segment_id).unwrap();
    let target = metadata_blocks::SegmentRef {
        artifact,
        segment,
        layout,
        max_uncompressed_bytes: u64::MAX,
    };
    let all = metadata_blocks::read_all_documents(
        target,
        None,
        &mut SearchOutOfCoreMetrics::default(),
        None,
        None,
    )
    .unwrap();
    let index = metadata_blocks::read_index(
        artifact,
        segment,
        layout.metadata,
        &mut SearchOutOfCoreMetrics::default(),
        None,
        None,
    )
    .unwrap();
    let entry = &index.entries[0];
    assert_eq!(entry.document_count, 2);
    let wanted: BTreeSet<&str> = [all[0].id.as_str()].into_iter().collect();
    let doc_bytes = |doc: &SearchMetadataDocument| {
        size_of::<SearchMetadataDocument>()
            + doc.id.len()
            + doc
                .metadata
                .iter()
                .map(|(k, v)| crate::build_memory::MAP_ENTRY_BYTES + k.len() + v.len())
                .sum::<usize>()
    };
    let index_bytes = index.entries.len() * size_of::<metadata_blocks::BlockEntry>()
        + index
            .entries
            .as_slice()
            .iter()
            .map(|e| index.first_id(e).len() + index.last_id(e).len())
            .sum::<usize>();
    let matched_bytes = doc_bytes(&all[0]);
    let all_block_bytes: usize = all.iter().map(doc_bytes).sum();
    let tight_budget = index_bytes + entry.uncompressed_len as usize + matched_bytes + 512;
    assert!(
        tight_budget < index_bytes + entry.uncompressed_len as usize + all_block_bytes,
        "tight budget {tight_budget} must stay below full-block materialization"
    );
    let limit = std::num::NonZeroUsize::new(tight_budget).unwrap();
    let account = QueryMemoryLedger::new(limit).account(
        QueryMemoryClass::ExternalRead,
        "metadata read by ids",
        limit,
    );
    let mut got = Vec::new();
    metadata_blocks::read_documents_by_ids(
        target,
        &wanted,
        &mut SearchOutOfCoreMetrics::default(),
        Some(&account),
        None,
        |doc| {
            got.push((doc.id.clone(), doc.vector_ordinal, doc.metadata.clone()));
            Ok(())
        },
    )
    .unwrap();
    let expected: Vec<_> = all
        .iter()
        .take(1)
        .map(|doc| (doc.id.clone(), doc.vector_ordinal, doc.metadata.clone()))
        .collect();
    assert_eq!(got, expected);
    assert_eq!(account.available_bytes(), limit.get());

    // Missing ID in an otherwise valid block still fails closed.
    let missing: BTreeSet<&str> = ["__missing_id__"].into_iter().collect();
    assert!(metadata_blocks::read_documents_by_ids(
        target,
        &missing,
        &mut SearchOutOfCoreMetrics::default(),
        None,
        None,
        |_| Ok(()),
    )
    .is_err());
}

#[test]
fn metadata_index_heap_fallback_and_read_by_ids_parity() {
    use hawdb_executor::{QueryMemoryClass, QueryMemoryLedger};

    // Part 1: Single-block segment (2 docs in cfg(test)) uses inline entries + inline ID arena.
    let small_dir = TempDir::new("metadata-index-inline");
    let mut small_docs = sample_documents(2, 4);
    for (i, doc) in small_docs.iter_mut().enumerate() {
        doc.id = format!("doc_{:02}", i * 2); // doc_00, doc_02
    }
    build_projection(
        &small_dir.0,
        &small_docs,
        SearchOutOfCoreStorageFormat::MetadataBlocks,
        None,
    );
    let small_reader = SearchOutOfCoreReader::open(&small_dir.0).unwrap();
    let small_artifact = &small_reader.segments[0];
    let small_segment = &small_artifact.descriptor.segments[0];
    assert_eq!(small_segment.document_count, 2);
    let small_layout =
        SearchOutOfCoreReader::artifact_layout_range(small_artifact, small_segment.segment_id)
            .unwrap();
    let small_target = metadata_blocks::SegmentRef {
        artifact: small_artifact,
        segment: small_segment,
        layout: small_layout,
        max_uncompressed_bytes: u64::MAX,
    };
    let mut small_metrics = SearchOutOfCoreMetrics::default();
    let small_index = metadata_blocks::read_index(
        small_artifact,
        small_segment,
        small_layout.metadata,
        &mut small_metrics,
        None,
        None,
    )
    .unwrap();
    assert!(small_index.is_single_entry());
    assert!(!small_index.uses_heap_id_arena());
    assert_eq!(small_metrics.segment_range_reads, 1);

    let mut scratch = metadata_blocks::MetadataBlockScratch::default();
    let mut read_ids = |target: metadata_blocks::SegmentRef<'_>, wanted: &[&str]| {
        let set: BTreeSet<&str> = wanted.iter().copied().collect();
        let mut out = Vec::new();
        metadata_blocks::read_owned_documents_by_ids(
            target,
            &set,
            &mut SearchOutOfCoreMetrics::default(),
            None,
            None,
            &mut scratch,
            |doc| {
                out.push(doc.id);
                Ok(())
            },
        )
        .map(|()| out)
    };
    // Single-block fast path: hit, multi-hit with duplicate, out-of-range miss, in-range miss.
    assert_eq!(
        read_ids(small_target, &["doc_00"]).unwrap(),
        vec!["doc_00".to_string()]
    );
    assert_eq!(
        read_ids(small_target, &["doc_02", "doc_00", "doc_02"]).unwrap(),
        vec!["doc_00".to_string(), "doc_02".to_string()]
    );
    let oob_err = read_ids(small_target, &["doc_99"]).unwrap_err().to_string();
    assert!(oob_err.contains("metadata index"), "{oob_err}");
    let gap_err = read_ids(small_target, &["doc_01"]).unwrap_err().to_string();
    assert!(gap_err.contains("metadata block"), "{gap_err}");

    // Part 2: 2-doc multi-block segment with 2,100 B IDs exceeds both the 256 B inline ID arena
    // and the 4,160 B stack index prefetch buffer, exercising heap fallback + OOM safety.
    let big_dir = TempDir::new("metadata-index-heap");
    let mut big_docs = sample_documents(2, 4);
    for (i, doc) in big_docs.iter_mut().enumerate() {
        doc.id = format!("long-{:02}-{}", i * 2, "a".repeat(2100));
        doc.metadata
            .insert("pad".to_string(), format!("{i:04}{}", "x".repeat(17_000)));
    }
    build_projection(
        &big_dir.0,
        &big_docs,
        SearchOutOfCoreStorageFormat::MetadataBlocks,
        None,
    );
    let big_reader = SearchOutOfCoreReader::open(&big_dir.0).unwrap();
    let big_artifact = &big_reader.segments[0];
    let big_segment = &big_artifact.descriptor.segments[0];
    let big_layout =
        SearchOutOfCoreReader::artifact_layout_range(big_artifact, big_segment.segment_id).unwrap();
    let big_target = metadata_blocks::SegmentRef {
        artifact: big_artifact,
        segment: big_segment,
        layout: big_layout,
        max_uncompressed_bytes: u64::MAX,
    };
    let big_limit = std::num::NonZeroUsize::new(1024 * 1024).unwrap();
    let big_ledger = QueryMemoryLedger::new(big_limit);
    let big_account = big_ledger.account(QueryMemoryClass::ExternalRead, "big index", big_limit);
    let mut big_metrics = SearchOutOfCoreMetrics::default();
    let big_index = metadata_blocks::read_index(
        big_artifact,
        big_segment,
        big_layout.metadata,
        &mut big_metrics,
        Some(&big_account),
        None,
    )
    .unwrap();
    assert!(!big_index.is_single_entry());
    assert!(big_index.uses_heap_id_arena());
    assert!(
        big_metrics.segment_range_reads >= 2,
        "expected heap tail read beyond 4,160 B stack buffer, got {}",
        big_metrics.segment_range_reads
    );
    drop(big_index);
    assert_eq!(big_ledger.snapshot().used_bytes, 0);

    // Tight ledger budget fails closed with ResourceBudgetExceeded on heap fallback.
    let tiny_limit = std::num::NonZeroUsize::new(4096).unwrap();
    let tiny_ledger = QueryMemoryLedger::new(tiny_limit);
    let tiny_account =
        tiny_ledger.account(QueryMemoryClass::ExternalRead, "tiny index", tiny_limit);
    assert!(matches!(
        metadata_blocks::read_index(
            big_artifact,
            big_segment,
            big_layout.metadata,
            &mut SearchOutOfCoreMetrics::default(),
            Some(&tiny_account),
            None,
        ),
        Err(HawDBError::ResourceBudgetExceeded(_))
    ));
    assert_eq!(tiny_ledger.snapshot().used_bytes, 0);

    // Multi-block read_owned_documents_by_ids: single-ID fast path, multi-ID across blocks,
    // duplicates, out-of-range miss, and in-range missing ID.
    let first_id = big_docs[0].id.as_str();
    let last_id = big_docs[big_docs.len() - 1].id.as_str();
    assert_eq!(
        read_ids(big_target, &[last_id]).unwrap(),
        vec![last_id.to_string()]
    );
    assert_eq!(
        read_ids(big_target, &[last_id, first_id, last_id]).unwrap(),
        vec![first_id.to_string(), last_id.to_string()]
    );
    let gap_id = format!("long-01-{}", "a".repeat(2100));
    let oob_id = format!("long-99-{}", "a".repeat(2100));
    assert!(read_ids(big_target, &[oob_id.as_str()])
        .unwrap_err()
        .to_string()
        .contains("metadata index"));
    assert!(read_ids(big_target, &[gap_id.as_str()]).is_err());
}

#[cfg(unix)]
#[test]
fn legacy_read_only_reader_holds_native_migration_exclusion_and_allows_publication() {
    use std::os::unix::fs::PermissionsExt;

    let dir = TempDir::new("read-only-serving-lock");
    build_projection(
        &dir.0,
        &sample_documents(1, 2),
        SearchOutOfCoreStorageFormat::Compatible,
        None,
    );
    let permissions = std::fs::metadata(&dir.0).unwrap().permissions();
    std::fs::set_permissions(&dir.0, std::fs::Permissions::from_mode(0o555)).unwrap();
    let reader = SearchOutOfCoreReader::open(&dir.0);
    std::fs::set_permissions(&dir.0, permissions).unwrap();
    let reader = reader.unwrap();
    assert!(!dir.0.join(".search_projection.access.lock").exists());
    // An independent file description bypasses the process-local readers table,
    // as a writer accessing the same inode through a writable mount would.
    let writer = std::fs::File::open(&dir.0).unwrap();
    assert!(matches!(
        writer.try_lock(),
        Err(std::fs::TryLockError::WouldBlock)
    ));
    drop(SearchProjectionPublishLease::acquire(&dir.0).unwrap());
    drop(reader);
    writer.try_lock().unwrap();
    assert!(matches!(
        SearchOutOfCoreReader::open(&dir.0),
        Err(HawDBError::ProjectionBusy)
    ));
    writer.unlock().unwrap();
    SearchOutOfCoreReader::open(&dir.0).unwrap();
}

#[test]
fn startup_migration_refuses_live_admitted_reader() {
    use crate::build_memory::{
        read::{tests::governor, ReadAdmission, ReadPermit},
        BuildMemory,
    };
    use crate::out_of_core::admitted_root::{self, OpenContext};

    let dir = TempDir::new("admitted-serving-lock");
    let project = hawdb_storage::file_descriptors::ProjectFileDescriptors::acquire(
        &dir.0,
        hawdb_storage::file_descriptors::DEFAULT_MAX_OPEN_FILES,
    )
    .unwrap();
    build_projection(
        &dir.0,
        &sample_documents(1, 2),
        SearchOutOfCoreStorageFormat::Compatible,
        None,
    );
    let governor = governor();
    let permit = governor
        .try_admit(
            hawdb_qos::RuntimeWorkRequest::background_maintenance(16 << 20).with_io_wave_slots(1),
        )
        .unwrap();
    let task = permit.bind_task_context(Default::default());
    let memory = BuildMemory::new(&task).unwrap();
    let admission = ReadAdmission {
        memory: &memory,
        task: &task,
        permit: ReadPermit::Governed(&permit),
    };
    let reader = admitted_root::open(OpenContext {
        root: &dir.0,
        publication: None,
        stationary: None,
        expected_stationary_manifest: None,
        config: Default::default(),
        analyzer_lexicon: Default::default(),
        lexical_term_policy: Default::default(),
        lexical_source_policy: Default::default(),
        admission: Some(&admission),
        project: Some(&project),
        max_artifact_read_bytes: 32 << 20,
        allow_under_exclusive_migration: false,
    })
    .unwrap();
    let options =
        SearchStorageMigrationOptions::new(SearchOutOfCoreStorageFormat::CompactDeduplicated, true);
    assert!(matches!(
        open_migrated(&dir.0, &options),
        Err(HawDBError::ProjectionBusy)
    ));
    drop(reader);
    assert!(open_migrated(&dir.0, &options).unwrap().1.migrated);
}

#[cfg(windows)]
#[test]
fn read_only_legacy_windows_reader_holds_the_publication_lock_until_close() {
    use std::process::Command;

    let dir = TempDir::new("windows-read-only-serving-lock");
    build_projection(
        &dir.0,
        &sample_documents(1, 2),
        SearchOutOfCoreStorageFormat::Compatible,
        None,
    );
    let access = dir.0.join(".search_projection.access.lock");
    if access.exists() {
        // A pre-access-lock legacy generation predates this coordination file.
        std::fs::remove_file(&access).unwrap();
    }
    // Restrict file creation on this directory only. Existing projection and
    // lock files retain their ACLs. The well-known SID is language-independent.
    let deny = Command::new("icacls")
        .arg(&dir.0)
        .args(["/deny", "*S-1-1-0:(WD)"])
        .output()
        .unwrap();
    assert!(deny.status.success(), "{deny:?}");
    let reader = SearchOutOfCoreReader::open(&dir.0);
    let restore = Command::new("icacls")
        .arg(&dir.0)
        .args(["/remove:d", "*S-1-1-0"])
        .output()
        .unwrap();
    assert!(restore.status.success(), "{restore:?}");
    let reader = reader.unwrap();
    assert!(!access.exists());
    // A separate writer now has a writable view of the very same directory.
    assert!(matches!(
        SearchProjectionPublishLease::acquire(&dir.0),
        Err(HawDBError::ProjectionBusy)
    ));
    drop(reader);
    let reader = SearchOutOfCoreReader::open(&dir.0).unwrap();
    assert!(access.is_file());
    drop(SearchProjectionPublishLease::acquire(&dir.0).unwrap());
    drop(reader);
}

#[test]
fn startup_migration_refuses_legacy_without_branch_head_and_same_directory_replacement() {
    use hawdb_storage::file_io::SourceDirectory;
    use hawdb_storage::ownership::DatabaseDirectoryLease;
    use std::sync::Arc;

    let dir = TempDir::new("same-dir-replacement");
    let graph_dir = paired_graph_dir(&dir.0);
    let docs = sample_documents(8, 4);
    build_projection(
        &dir.0,
        &docs,
        SearchOutOfCoreStorageFormat::Compatible,
        None,
    );
    let selector_path = dir.0.join(OUT_OF_CORE_MANIFEST_FILE);
    let binding_path = dir
        .0
        .join(crate::projection_ownership::GRAPH_BINDING_MARKER);
    let before_selector = std::fs::read(&selector_path).unwrap();
    let before_binding = std::fs::read(&binding_path).unwrap();
    let before_entries = root_entry_names(&dir.0);
    let original_dir_identity = SourceDirectory::capture_for_path(&graph_dir)
        .unwrap()
        .identity();
    let original_branch_head = std::fs::read(graph_dir.join("branch.head")).unwrap();

    // 1. Replace graph A's files inside the SAME retained directory with
    //    legacy single-root markers (no `branch.head`): must refuse before
    //    staging or mutating the projection.
    std::fs::remove_file(graph_dir.join("branch.head")).unwrap();
    std::fs::write(graph_dir.join("manifest.hawdb"), b"hawdb-storage-v1\n").unwrap();
    assert_eq!(
        SourceDirectory::capture_for_path(&graph_dir)
            .unwrap()
            .identity(),
        original_dir_identity
    );
    {
        let lease = Arc::new(DatabaseDirectoryLease::acquire(&graph_dir).unwrap());
        let err = StartupMigrationOwnership::from_database_lease(&lease)
            .err()
            .expect("legacy directory without branch.head must be refused");
        assert!(matches!(err, HawDBError::Semantic(_)), "{err:?}");
    }
    assert_eq!(std::fs::read(&selector_path).unwrap(), before_selector);
    assert_eq!(std::fs::read(&binding_path).unwrap(), before_binding);
    assert_eq!(root_entry_names(&dir.0), before_entries);

    // 2. Replace graph A's files inside the SAME retained directory with
    //    different graph B's `branch.head`: must refuse with unrelated graph
    //    lease before staging or mutating the projection.
    let _owner_b = seed_test_branch_head(&graph_dir);
    assert_eq!(
        SourceDirectory::capture_for_path(&graph_dir)
            .unwrap()
            .identity(),
        original_dir_identity
    );
    {
        let lease_b = Arc::new(DatabaseDirectoryLease::acquire(&graph_dir).unwrap());
        let ownership_b = StartupMigrationOwnership::from_database_lease(&lease_b).unwrap();
        let err = preflight_startup_storage_migration(
            &dir.0,
            SearchOutOfCoreConfig::default(),
            crate::SearchAnalyzerLexicon::default(),
            crate::SearchLexicalSourcePolicy::default(),
            &SearchStorageMigrationOptions::new(SearchOutOfCoreStorageFormat::MetadataBlocks, true),
            ownership_b,
        )
        .err()
        .expect("same-directory graph B must be refused against graph A's projection");
        assert!(
            err.to_string().contains("unrelated graph lease"),
            "expected unrelated graph lease refusal, got {err:?}"
        );
    }
    assert_eq!(std::fs::read(&selector_path).unwrap(), before_selector);
    assert_eq!(std::fs::read(&binding_path).unwrap(), before_binding);
    assert_eq!(root_entry_names(&dir.0), before_entries);

    // 3. Restoring original graph A's `branch.head` succeeds cleanly on reopen
    //    and migrates to v5.
    std::fs::write(graph_dir.join("branch.head"), &original_branch_head).unwrap();
    let (reader, report) = open_migrated(
        &dir.0,
        &SearchStorageMigrationOptions::new(SearchOutOfCoreStorageFormat::MetadataBlocks, true),
    )
    .unwrap();
    assert!(report.migrated);
    assert_eq!(report.new_min_reader_version, 5);
    assert_eq!(reader.manifest.document_count, docs.len());
}

#[test]
fn empty_compatible_projection_requires_authorization_upgrades_floor_and_preserves_profile_on_writes(
) {
    for (label, target, expected_version) in [
        (
            "empty-v5",
            SearchOutOfCoreStorageFormat::MetadataBlocks,
            manifest_version::METADATA_BLOCKS_VERSION,
        ),
        (
            "empty-v6",
            SearchOutOfCoreStorageFormat::CompactDeduplicated,
            manifest_version::COMPACT_VECTOR_STORAGE_VERSION,
        ),
    ] {
        let dir = TempDir::new(label);
        build_projection(&dir.0, &[], SearchOutOfCoreStorageFormat::Compatible, None);

        let initial = SearchOutOfCoreReader::open(&dir.0).unwrap();
        assert_eq!(initial.manifest.document_count, 0);
        assert!(initial.manifest.mutation_runs.is_empty());
        let initial_version = initial.manifest.min_reader_version;
        let initial_gen = initial.manifest.generation;
        assert!(initial_version < expected_version);
        drop(initial);

        let selector_path = dir.0.join(OUT_OF_CORE_MANIFEST_FILE);
        let before_selector = std::fs::read(&selector_path).unwrap();

        // 1. Same-profile Compatible migration on an empty Compatible projection
        //    stays an idempotent no-op without modifying the selector.
        let (compat_reader, compat_report) = open_migrated(
            &dir.0,
            &SearchStorageMigrationOptions::new(SearchOutOfCoreStorageFormat::Compatible, false),
        )
        .unwrap();
        assert!(!compat_report.migrated);
        assert_eq!(compat_report.new_generation, initial_gen);
        assert_eq!(compat_report.new_min_reader_version, initial_version);
        assert_eq!(std::fs::read(&selector_path).unwrap(), before_selector);
        drop(compat_reader);

        // 2. Upgrading an empty Compatible projection to v5/v6 WITHOUT
        //    authorization must be refused before staging or mutating disk.
        let unauth_err =
            open_migrated(&dir.0, &SearchStorageMigrationOptions::new(target, false)).unwrap_err();
        assert!(
            unauth_err.to_string().contains("authorize_one_way_upgrade"),
            "{label}: expected authorization refusal on empty projection, got: {unauth_err:?}"
        );
        assert_eq!(std::fs::read(&selector_path).unwrap(), before_selector);

        // 3. Authorized upgrade advances the empty projection's selector floor
        //    to v5/v6.
        let (upgraded_reader, upgraded_report) =
            open_migrated(&dir.0, &SearchStorageMigrationOptions::new(target, true)).unwrap();
        assert!(
            upgraded_report.migrated,
            "{label}: empty Compatible -> {target:?} must rewrite and stamp floor v{expected_version}"
        );
        assert_eq!(upgraded_report.previous_min_reader_version, initial_version);
        assert_eq!(upgraded_report.new_min_reader_version, expected_version);
        assert_eq!(upgraded_report.previous_generation, initial_gen);
        assert!(upgraded_report.new_generation > initial_gen);
        assert_eq!(upgraded_report.document_count, 0);
        assert_eq!(
            upgraded_reader.manifest.min_reader_version,
            expected_version
        );
        let upgraded_gen = upgraded_report.new_generation;
        drop(upgraded_reader);

        // 4. Subsequent migration with the same target is an idempotent no-op,
        //    and downgrading the empty upgraded projection to Compatible is refused.
        let selector_after_upgrade = std::fs::read(&selector_path).unwrap();
        let (noop_reader, noop_report) =
            open_migrated(&dir.0, &SearchStorageMigrationOptions::new(target, false)).unwrap();
        assert!(!noop_report.migrated);
        assert_eq!(noop_report.previous_generation, upgraded_gen);
        assert_eq!(noop_report.new_generation, upgraded_gen);
        assert_eq!(noop_report.new_min_reader_version, expected_version);
        assert_eq!(
            std::fs::read(&selector_path).unwrap(),
            selector_after_upgrade
        );
        drop(noop_reader);

        let downgrade_err = open_migrated(
            &dir.0,
            &SearchStorageMigrationOptions::new(SearchOutOfCoreStorageFormat::Compatible, true),
        )
        .unwrap_err();
        assert!(
            downgrade_err.to_string().contains("cannot downgrade"),
            "{label}: expected downgrade refusal on empty upgraded projection, got: {downgrade_err:?}"
        );
        assert_eq!(
            std::fs::read(&selector_path).unwrap(),
            selector_after_upgrade
        );

        // 5. Ordinary delta write after upgrading the empty projection inherits
        //    the upgraded v5/v6 profile instead of falling back to Compatible.
        let docs = sample_documents(6, 16);
        let reader_before_write = SearchOutOfCoreReader::open(&dir.0).unwrap();
        let mut mutator = SearchOutOfCoreGenerationWriter::prepare_streamed_delta(
            &reader_before_write,
            SearchOutOfCoreGenerationBuildOptions {
                vector_backend: None,
                source_graph_commit_epoch: Some(5),
                ..Default::default()
            },
        )
        .unwrap();
        for doc in &docs {
            upsert_document(&mut mutator, doc.clone()).unwrap();
        }
        mutator.finish().unwrap();
        drop(reader_before_write);

        let after_write = SearchOutOfCoreReader::open(&dir.0).unwrap();
        assert_eq!(after_write.manifest.document_count, docs.len());
        assert_eq!(after_write.manifest.min_reader_version, expected_version);
        assert!(!after_write.manifest.segments.is_empty());
        assert!(
            after_write.manifest.segments.iter().all(|segment| {
                segment.metadata_encoding == target.metadata_encoding()
                    && segment.vector_storage == target.vector_storage_mode()
            }),
            "{label}: ordinary write after empty upgrade must inherit {target:?}"
        );
        let ids: Vec<String> = docs.iter().map(|doc| doc.id.clone()).collect();
        assert_documents_bit_exact(
            &after_write.hydrate_documents(&ids).unwrap().documents,
            &docs,
        );
    }
}

#[cfg(feature = "vector-search")]
fn exact_cosine_top_k(
    docs: &[SearchDocument],
    query: &[f32],
    limit: usize,
    filters: &BTreeMap<String, String>,
) -> Vec<String> {
    let q_norm: f64 = query
        .iter()
        .map(|&v| f64::from(v) * f64::from(v))
        .sum::<f64>()
        .sqrt();
    let mut scored: Vec<(f64, &str)> = docs
        .iter()
        .filter(|doc| filters.iter().all(|(k, v)| doc.metadata.get(k) == Some(v)))
        .filter_map(|doc| {
            let emb = doc.embedding.as_deref()?;
            let d_norm: f64 = emb
                .iter()
                .map(|&v| f64::from(v) * f64::from(v))
                .sum::<f64>()
                .sqrt();
            let dot: f64 = emb
                .iter()
                .zip(query.iter())
                .map(|(&a, &b)| f64::from(a) * f64::from(b))
                .sum();
            let sim = if q_norm > 0.0 && d_norm > 0.0 {
                dot / (q_norm * d_norm)
            } else {
                0.0
            };
            Some((sim, doc.id.as_str()))
        })
        .collect();
    scored.sort_by(|a, b| b.0.total_cmp(&a.0).then_with(|| a.1.cmp(b.1)));
    scored
        .into_iter()
        .take(limit)
        .map(|(_, id)| id.to_string())
        .collect()
}

#[cfg(feature = "vector-search")]
fn recall_at_k(actual_ids: &[String], exact_ids: &[String]) -> f64 {
    assert!(!exact_ids.is_empty());
    let actual_set: BTreeSet<&str> = actual_ids.iter().map(String::as_str).collect();
    let hits = exact_ids
        .iter()
        .filter(|id| actual_set.contains(id.as_str()))
        .count();
    hits as f64 / exact_ids.len() as f64
}

#[cfg(feature = "vector-search")]
fn test_diskann_backend() -> hawdb_core::VectorIndexBackend {
    hawdb_core::VectorIndexBackend::DiskAnn {
        max_degree: 16,
        build_beam: 32,
        alpha_milli: 1200,
        lsg: None,
    }
}

#[cfg(feature = "vector-search")]
#[test]
fn v6_to_v7_to_v8_monotonic_migration_rejects_downgrades_and_unowned_format() {
    let dir = TempDir::new("quant_monotonic_migration");
    let docs = sample_documents(120, 64);
    let ids: Vec<String> = docs.iter().map(|doc| doc.id.clone()).collect();

    // 1. Compatible format must fail closed on quantized upgrade.
    build_projection(
        &dir.0,
        &docs,
        SearchOutOfCoreStorageFormat::Compatible,
        Some(test_diskann_backend()),
    );
    let incompatible_err = open_migrated(
        &dir.0,
        &SearchStorageMigrationOptions::new(SearchOutOfCoreStorageFormat::Compatible, true)
            .with_vector_quantization(SearchVectorQuantizationMode::Float16DiskAnnRaBitQ),
    )
    .expect_err("Compatible format cannot host Float16DiskAnnRaBitQ");
    assert!(matches!(incompatible_err, HawDBError::Semantic(_)));

    // 2. Build CompactDeduplicated (v6), then upgrade to v7 Float16DiskAnnRaBitQ.
    let dir_v7 = TempDir::new("quant_monotonic_v7_v8");
    build_projection(
        &dir_v7.0,
        &docs,
        SearchOutOfCoreStorageFormat::CompactDeduplicated,
        Some(test_diskann_backend()),
    );
    let (v7_reader, v7_report) = open_migrated(
        &dir_v7.0,
        &SearchStorageMigrationOptions::new(
            SearchOutOfCoreStorageFormat::CompactDeduplicated,
            true,
        )
        .with_vector_quantization(SearchVectorQuantizationMode::Float16DiskAnnRaBitQ),
    )
    .unwrap();
    assert!(v7_report.migrated);
    assert_eq!(
        v7_reader.manifest.min_reader_version,
        manifest_version::QUANTIZED_F16_DISKANN_RABITQ_VERSION
    );
    assert_eq!(
        v7_reader.manifest.vector_quantization,
        SearchVectorQuantizationMode::Float16DiskAnnRaBitQ
    );
    assert!(v7_reader
        .manifest
        .segments
        .iter()
        .all(
            |s| s.vector_quantization == SearchVectorQuantizationMode::Float16DiskAnnRaBitQ
                && s.diskann_source_digest.is_some()
        ));
    let hydrated_v7 = v7_reader.hydrate_documents(&ids).unwrap().documents;
    assert_eq!(hydrated_v7.len(), docs.len());
    for (actual, expected) in hydrated_v7.iter().zip(docs.iter()) {
        assert_eq!(actual.id, expected.id);
        assert_eq!(actual.title, expected.title);
        assert_eq!(actual.content, expected.content);
        assert_eq!(actual.metadata, expected.metadata);
        let actual_emb = actual.embedding.as_deref().unwrap();
        let expected_emb = expected.embedding.as_deref().unwrap();
        assert_eq!(actual_emb.len(), expected_emb.len());
        for (a, b) in actual_emb.iter().zip(expected_emb.iter()) {
            assert!((a - b).abs() < 2e-3, "f16 diff too large: {a} vs {b}");
        }
    }
    drop(v7_reader);

    // 3. Downgrading v7 -> Float32 fails closed.
    let downgrade_err = open_migrated(
        &dir_v7.0,
        &SearchStorageMigrationOptions::new(
            SearchOutOfCoreStorageFormat::CompactDeduplicated,
            true,
        )
        .with_vector_quantization(SearchVectorQuantizationMode::Float32),
    )
    .expect_err("downgrade Float16DiskAnnRaBitQ -> Float32 must fail");
    assert!(matches!(downgrade_err, HawDBError::Semantic(_)));

    // 4. Upgrading v7 -> v8 without authorize_lossy_vector_drop fails closed.
    let lossy_guard_err = open_migrated(
        &dir_v7.0,
        &SearchStorageMigrationOptions::new(
            SearchOutOfCoreStorageFormat::CompactDeduplicated,
            true,
        )
        .with_vector_quantization(SearchVectorQuantizationMode::RaBitQ4BitOnly),
    )
    .expect_err("RaBitQ4BitOnly without authorize_lossy_vector_drop must fail");
    assert!(matches!(lossy_guard_err, HawDBError::Semantic(_)));

    // 5. Upgrading v7 -> v8 with authorize_lossy_vector_drop succeeds and drops DiskANN/raw vectors.
    let (v8_reader, v8_report) = open_migrated(
        &dir_v7.0,
        &SearchStorageMigrationOptions::new(
            SearchOutOfCoreStorageFormat::CompactDeduplicated,
            true,
        )
        .with_vector_quantization(SearchVectorQuantizationMode::RaBitQ4BitOnly)
        .with_authorize_lossy_vector_drop(true),
    )
    .unwrap();
    assert!(v8_report.migrated);
    assert_eq!(
        v8_reader.manifest.min_reader_version,
        manifest_version::QUANTIZED_RABITQ_4BIT_ONLY_VERSION
    );
    assert_eq!(
        v8_reader.manifest.vector_quantization,
        SearchVectorQuantizationMode::RaBitQ4BitOnly
    );
    assert!(v8_reader.manifest.segments.iter().all(|s| {
        s.vector_quantization == SearchVectorQuantizationMode::RaBitQ4BitOnly
            && s.vector_storage.is_deduplicated()
            && s.diskann_source_digest.is_none()
            && s.rabitq_artifact_file.is_some()
    }));
    let hydrated_v8 = v8_reader.hydrate_documents(&ids).unwrap().documents;
    assert_eq!(hydrated_v8.len(), docs.len());
    for (actual, expected) in hydrated_v8.iter().zip(docs.iter()) {
        assert_eq!(actual.id, expected.id);
        assert_eq!(actual.content, expected.content);
        assert_eq!(actual.metadata, expected.metadata);
        assert!(actual.embedding.is_none());
    }
    drop(v8_reader);

    // 6. Downgrading v8 -> v7 fails closed even with authorize_one_way_upgrade=true.
    let downgrade_v8_err = open_migrated(
        &dir_v7.0,
        &SearchStorageMigrationOptions::new(
            SearchOutOfCoreStorageFormat::CompactDeduplicated,
            true,
        )
        .with_vector_quantization(SearchVectorQuantizationMode::Float16DiskAnnRaBitQ),
    )
    .expect_err("downgrade RaBitQ4BitOnly -> Float16DiskAnnRaBitQ must fail");
    assert!(matches!(downgrade_v8_err, HawDBError::Semantic(_)));
}

#[cfg(all(feature = "full-text-search", feature = "vector-search"))]
#[test]
fn float16_diskann_rabitq_queries_compact_delta_and_recall() {
    let dir = TempDir::new("quant_f16_queries_compact");
    let mut docs = sample_documents(336, 64);
    docs[0].content = "f16beaconunique body content".to_string();
    // Force doc[0] perpendicular to the hybrid query vector so it arrives via text-only hit.
    docs[0].embedding = Some((0..64).map(|d| if d == 63 { 1.0 } else { 0.0 }).collect());

    let initial = &docs[..320];
    let mut build_options = SearchOutOfCoreGenerationBuildOptions {
        vector_backend: Some(test_diskann_backend()),
        vector_quantization: SearchVectorQuantizationMode::Float16DiskAnnRaBitQ,
        source_graph_commit_epoch: Some(10),
        ..Default::default()
    };
    let mut writer = SearchOutOfCoreGenerationWriter::create(&dir.0, build_options.clone())
        .unwrap()
        .with_storage_format(SearchOutOfCoreStorageFormat::CompactDeduplicated)
        .with_vector_quantization(SearchVectorQuantizationMode::Float16DiskAnnRaBitQ);
    for doc in initial {
        writer.push(doc.clone()).unwrap();
    }
    writer.finish().unwrap();

    let reader = SearchOutOfCoreReader::open(&dir.0).unwrap();
    assert_eq!(
        reader.manifest.min_reader_version,
        manifest_version::QUANTIZED_F16_DISKANN_RABITQ_VERSION
    );
    crate::out_of_core::vector_reader::reset_f16_tier_calls_for_tests();

    let query_vec = initial[17].embedding.clone().unwrap();
    // Unfiltered top-10 (320 > candidate_limit=256 and <= 65536 -> coarse 4-bit RaBitQ + f16 pread rerank).
    let unfiltered = reader
        .search_hits(
            "",
            Some(&query_vec),
            SearchMode::Vector,
            query_options(10, BTreeMap::new()),
            SearchOutOfCoreExecutionContext::default(),
            SearchHitHydration::Metadata,
        )
        .unwrap();
    let exact_unfiltered = exact_cosine_top_k(initial, &query_vec, 10, &BTreeMap::new());
    let actual_unfiltered: Vec<String> = unfiltered
        .result
        .hits
        .iter()
        .map(|h| h.id.clone())
        .collect();
    assert!(
        recall_at_k(&actual_unfiltered, &exact_unfiltered) >= 0.9,
        "f16 unfiltered R@10 too low: actual={actual_unfiltered:?} exact={exact_unfiltered:?}"
    );

    // Filtered with eligible <= top_k (80 alpha docs <= limit 100 -> direct f16 pread tier).
    let alpha_filter = BTreeMap::from([("space_id".to_string(), "alpha".to_string())]);
    let direct_hits = reader
        .search_hits(
            "",
            Some(&query_vec),
            SearchMode::Vector,
            query_options(100, alpha_filter.clone()),
            SearchOutOfCoreExecutionContext::default(),
            SearchHitHydration::Metadata,
        )
        .unwrap();
    let exact_alpha = exact_cosine_top_k(initial, &query_vec, 10, &alpha_filter);
    let actual_alpha_top10: Vec<String> = direct_hits
        .result
        .hits
        .iter()
        .take(10)
        .map(|h| h.id.clone())
        .collect();
    assert!(
        recall_at_k(&actual_alpha_top10, &exact_alpha) >= 0.9,
        "f16 direct pread R@10 too low: actual={actual_alpha_top10:?} exact={exact_alpha:?}"
    );

    // Filtered with top_k < eligible <= 65536 (120 memory docs, limit 5 -> coarse 4-bit RaBitQ + f16 rerank).
    let kind_filter = BTreeMap::from([("kind".to_string(), "memory".to_string())]);
    let coarse_hits = reader
        .search_hits(
            "",
            Some(&query_vec),
            SearchMode::Vector,
            query_options(5, kind_filter.clone()),
            SearchOutOfCoreExecutionContext::default(),
            SearchHitHydration::Metadata,
        )
        .unwrap();
    let exact_kind = exact_cosine_top_k(initial, &query_vec, 5, &kind_filter);
    let actual_kind: Vec<String> = coarse_hits
        .result
        .hits
        .iter()
        .map(|h| h.id.clone())
        .collect();
    assert!(
        recall_at_k(&actual_kind, &exact_kind) >= 0.8,
        "f16 filtered coarse+rerank R@5 too low: actual={actual_kind:?} exact={exact_kind:?}"
    );
    let (direct_calls, coarse_calls, graph_calls) =
        crate::out_of_core::vector_reader::f16_tier_calls_for_tests();
    assert_eq!(
        direct_calls, 2,
        "alpha (~107) and memory (160) <= 256 hit direct pread"
    );
    assert_eq!(
        coarse_calls, 1,
        "unfiltered 320 > 256 hit coarse RaBitQ + f16 rerank"
    );
    assert_eq!(graph_calls, 0);

    // Hybrid query where doc[0] matches only by text -> tests on-demand f16 pread during hybrid fusion.
    let hybrid_query_vec: Vec<f32> = (0..64).map(|d| if d == 0 { 1.0 } else { 0.0 }).collect();
    let hybrid = reader
        .search_hits(
            "f16beaconunique",
            Some(&hybrid_query_vec),
            SearchMode::Hybrid,
            query_options(10, BTreeMap::new()),
            SearchOutOfCoreExecutionContext::default(),
            SearchHitHydration::Metadata,
        )
        .unwrap();
    assert!(hybrid.result.hits.iter().any(|h| h.id == docs[0].id));

    // Streamed delta upserts + deletes + reopen + compact_segments (strictly ascending IDs).
    let deleted_ids = [docs[5].id.clone(), docs[9].id.clone(), docs[15].id.clone()];
    {
        build_options.source_graph_commit_epoch = Some(11);
        let mut mutator =
            SearchOutOfCoreGenerationWriter::prepare_streamed_delta(&reader, build_options.clone())
                .unwrap();
        for id in &deleted_ids {
            mutator.delete(id).unwrap();
        }
        for doc in &docs[320..] {
            upsert_document(&mut mutator, doc.clone()).unwrap();
        }
        mutator.finish().unwrap();
    }

    let after_delta = SearchOutOfCoreReader::open(&dir.0).unwrap();
    assert_eq!(after_delta.manifest.segments.len(), 2);
    assert_eq!(
        after_delta.manifest.min_reader_version,
        manifest_version::QUANTIZED_F16_DISKANN_RABITQ_VERSION
    );

    let policy = crate::SearchOutOfCoreSegmentCompactionPolicy::new(
        std::num::NonZeroUsize::new(2).unwrap(),
        std::num::NonZeroU64::new(256 * 1024 * 1024).unwrap(),
    )
    .unwrap();
    let compacted = SearchOutOfCoreGenerationWriter::compact_segments(
        &after_delta,
        policy,
        SearchOutOfCoreGenerationBuildOptions {
            vector_backend: Some(test_diskann_backend()),
            vector_quantization: SearchVectorQuantizationMode::Float16DiskAnnRaBitQ,
            ..Default::default()
        },
    )
    .unwrap()
    .expect("f16 segments must compact");
    assert_eq!(compacted.source_segment_count(), 2);

    let reopened = SearchOutOfCoreReader::open(&dir.0).unwrap();
    assert_eq!(reopened.manifest.segments.len(), 1);
    assert_eq!(
        reopened.manifest.min_reader_version,
        manifest_version::QUANTIZED_F16_DISKANN_RABITQ_VERSION
    );
    let expected_live: Vec<SearchDocument> = docs
        .iter()
        .filter(|d| !deleted_ids.contains(&d.id))
        .cloned()
        .collect();
    let after_query = docs[325].embedding.clone().unwrap();
    let after_hits = reopened
        .search_hits(
            "",
            Some(&after_query),
            SearchMode::Vector,
            query_options(10, BTreeMap::new()),
            SearchOutOfCoreExecutionContext::default(),
            SearchHitHydration::Metadata,
        )
        .unwrap();
    let exact_after = exact_cosine_top_k(&expected_live, &after_query, 10, &BTreeMap::new());
    let actual_after: Vec<String> = after_hits
        .result
        .hits
        .iter()
        .map(|h| h.id.clone())
        .collect();
    assert!(
        recall_at_k(&actual_after, &exact_after) >= 0.9,
        "f16 post-compact R@10 too low: actual={actual_after:?} exact={exact_after:?}"
    );
}

#[cfg(all(feature = "full-text-search", feature = "vector-search"))]
#[test]
fn float16_diskann_rabitq_graph_traversal_tier_above_coarse_limit_preserves_recall() {
    let dir = TempDir::new("quant_f16_graph_tier");
    let mut docs = sample_documents(600, 64);
    docs[0].content = "f16graphtierbeacon body content".to_string();
    docs[0].embedding = Some((0..64).map(|d| if d == 63 { 1.0 } else { 0.0 }).collect());
    let build_options = SearchOutOfCoreGenerationBuildOptions {
        vector_backend: Some(test_diskann_backend()),
        vector_quantization: SearchVectorQuantizationMode::Float16DiskAnnRaBitQ,
        source_graph_commit_epoch: Some(10),
        ..Default::default()
    };
    let mut writer = SearchOutOfCoreGenerationWriter::create(&dir.0, build_options)
        .unwrap()
        .with_storage_format(SearchOutOfCoreStorageFormat::CompactDeduplicated)
        .with_vector_quantization(SearchVectorQuantizationMode::Float16DiskAnnRaBitQ);
    for doc in &docs {
        writer.push(doc.clone()).unwrap();
    }
    writer.finish().unwrap();

    let reader = SearchOutOfCoreReader::open(&dir.0).unwrap();
    let _guard =
        crate::out_of_core::vector_reader::override_f16_coarse_linear_max_eligible_for_tests(280);
    let query_vec = docs[19].embedding.clone().unwrap();

    // Unfiltered (600 > 280 > candidate_limit=256 -> DiskAnnRaBitQView traversal + f16 pread rerank).
    let hits_unfiltered = reader
        .search_hits(
            "",
            Some(&query_vec),
            SearchMode::Vector,
            query_options(10, BTreeMap::new()),
            SearchOutOfCoreExecutionContext::default(),
            SearchHitHydration::Metadata,
        )
        .unwrap();
    let exact_unfiltered = exact_cosine_top_k(&docs, &query_vec, 10, &BTreeMap::new());
    let actual_unfiltered: Vec<String> = hits_unfiltered
        .result
        .hits
        .iter()
        .map(|h| h.id.clone())
        .collect();
    assert!(
        recall_at_k(&actual_unfiltered, &exact_unfiltered) >= 0.9,
        "f16 graph-tier unfiltered R@10 too low: actual={actual_unfiltered:?} exact={exact_unfiltered:?}"
    );

    // Filtered (300 memory docs > 280 -> filtered DiskAnnRaBitQView + f16 pread rerank).
    let kind_filter = BTreeMap::from([("kind".to_string(), "memory".to_string())]);
    let hits_filtered = reader
        .search_hits(
            "",
            Some(&query_vec),
            SearchMode::Vector,
            query_options(10, kind_filter.clone()),
            SearchOutOfCoreExecutionContext::default(),
            SearchHitHydration::Metadata,
        )
        .unwrap();
    let exact_filtered = exact_cosine_top_k(&docs, &query_vec, 10, &kind_filter);
    let actual_filtered: Vec<String> = hits_filtered
        .result
        .hits
        .iter()
        .map(|h| h.id.clone())
        .collect();
    assert!(
        recall_at_k(&actual_filtered, &exact_filtered) >= 0.9,
        "f16 graph-tier filtered R@10 too low: actual={actual_filtered:?} exact={exact_filtered:?}"
    );

    // Hybrid query over > coarse limit exercises DiskAnnRaBitQView + on-demand f16 text-leg rerank.
    let hybrid_query_vec: Vec<f32> = (0..64).map(|d| if d == 0 { 1.0 } else { 0.0 }).collect();
    let hybrid = reader
        .search_hits(
            "f16graphtierbeacon",
            Some(&hybrid_query_vec),
            SearchMode::Hybrid,
            query_options(10, BTreeMap::new()),
            SearchOutOfCoreExecutionContext::default(),
            SearchHitHydration::Metadata,
        )
        .unwrap();
    assert!(hybrid.result.hits.iter().any(|h| h.id == docs[0].id));
    assert_eq!(
        crate::out_of_core::vector_reader::f16_tier_calls_for_tests(),
        (0, 0, 3)
    );
}

#[cfg(all(feature = "full-text-search", feature = "vector-search"))]
#[test]
fn rabitq_4bit_only_queries_delta_compaction_partitioned_and_recall() {
    let dir = TempDir::new("quant_rabitq4_only");
    let mut docs = sample_documents(96, 64);
    docs[0].content = "rabitq4beaconunique body".to_string();
    docs[0].embedding = Some((0..64).map(|d| if d == 63 { 1.0 } else { 0.0 }).collect());

    // Build partitioned initial generation (max_content_documents = 24 -> 3 partitions across 72 docs).
    let mut build_options = SearchOutOfCoreGenerationBuildOptions {
        max_content_documents: std::num::NonZeroUsize::new(24).unwrap(),
        vector_backend: Some(test_diskann_backend()),
        vector_quantization: SearchVectorQuantizationMode::RaBitQ4BitOnly,
        source_graph_commit_epoch: Some(10),
        ..Default::default()
    };
    let mut writer = SearchOutOfCoreGenerationWriter::create(&dir.0, build_options.clone())
        .unwrap()
        .with_storage_format(SearchOutOfCoreStorageFormat::CompactDeduplicated)
        .with_vector_quantization(SearchVectorQuantizationMode::RaBitQ4BitOnly);
    for doc in &docs[..72] {
        writer.push(doc.clone()).unwrap();
    }
    writer.finish().unwrap();

    let base_reader = SearchOutOfCoreReader::open(&dir.0).unwrap();
    assert_eq!(
        base_reader.manifest.min_reader_version,
        manifest_version::QUANTIZED_RABITQ_4BIT_ONLY_VERSION
    );
    assert_eq!(base_reader.manifest.segments.len(), 3);
    assert!(base_reader.manifest.segments.iter().all(|s| {
        s.vector_quantization == SearchVectorQuantizationMode::RaBitQ4BitOnly
            && s.diskann_source_digest.is_none()
            && s.rabitq_artifact_file.is_some()
    }));

    // Exact search execution fails closed when raw vectors were dropped.
    let exact_refused = base_reader.search_hits(
        "",
        Some(docs[10].embedding.as_deref().unwrap()),
        SearchMode::Vector,
        query_options(10, BTreeMap::new()),
        exact_execution(),
        SearchHitHydration::Metadata,
    );
    assert!(exact_refused.is_err());

    // Stream two overlapping deltas (upsert + edit + delete) so merge.rs compaction copies raw quantized codes losslessly.
    let deleted_ids = [docs[4].id.clone(), docs[19].id.clone(), docs[41].id.clone()];
    let mut edited_doc = docs[12].clone();
    edited_doc.content = "edited_rabitq4_content".to_string();
    edited_doc.embedding = Some((0..64).map(|d| if d == 1 { 1.0 } else { 0.05 }).collect());

    {
        build_options.source_graph_commit_epoch = Some(11);
        let mut mutator = SearchOutOfCoreGenerationWriter::prepare_streamed_delta(
            &base_reader,
            build_options.clone(),
        )
        .unwrap();
        mutator.delete(&deleted_ids[0]).unwrap();
        for doc in &docs[72..84] {
            upsert_document(&mut mutator, doc.clone()).unwrap();
        }
        mutator.finish().unwrap();
    }
    let after_d1 = SearchOutOfCoreReader::open(&dir.0).unwrap();
    {
        build_options.source_graph_commit_epoch = Some(12);
        let mut mutator = SearchOutOfCoreGenerationWriter::prepare_streamed_delta(
            &after_d1,
            build_options.clone(),
        )
        .unwrap();
        upsert_document(&mut mutator, edited_doc.clone()).unwrap();
        mutator.delete(&deleted_ids[1]).unwrap();
        mutator.delete(&deleted_ids[2]).unwrap();
        for doc in &docs[84..96] {
            upsert_document(&mut mutator, doc.clone()).unwrap();
        }
        mutator.finish().unwrap();
    }
    let after_d2 = SearchOutOfCoreReader::open(&dir.0).unwrap();
    assert_eq!(after_d2.manifest.segments.len(), 5);

    // Compact segments across all 5 segments (ordered partitions + overlapping mutation deltas).
    let policy = crate::SearchOutOfCoreSegmentCompactionPolicy::new(
        std::num::NonZeroUsize::new(2).unwrap(),
        std::num::NonZeroU64::new(256 * 1024 * 1024).unwrap(),
    )
    .unwrap();
    let compacted = SearchOutOfCoreGenerationWriter::compact_segments(
        &after_d2,
        policy,
        SearchOutOfCoreGenerationBuildOptions {
            vector_quantization: SearchVectorQuantizationMode::RaBitQ4BitOnly,
            ..Default::default()
        },
    )
    .unwrap()
    .expect("rabitq4 segments must compact cleanly");
    assert!(compacted.source_segment_count() >= 2);

    let reopened = SearchOutOfCoreReader::open(&dir.0).unwrap();
    assert_eq!(
        reopened.manifest.min_reader_version,
        manifest_version::QUANTIZED_RABITQ_4BIT_ONLY_VERSION
    );

    let expected_live: Vec<SearchDocument> = docs
        .iter()
        .filter(|d| !deleted_ids.contains(&d.id))
        .map(|d| {
            if d.id == edited_doc.id {
                edited_doc.clone()
            } else {
                d.clone()
            }
        })
        .collect();

    // Unfiltered vector recall.
    let q_unfiltered = docs[77].embedding.clone().unwrap();
    let hits_unfiltered = reopened
        .search_hits(
            "",
            Some(&q_unfiltered),
            SearchMode::Vector,
            query_options(10, BTreeMap::new()),
            SearchOutOfCoreExecutionContext::default(),
            SearchHitHydration::Metadata,
        )
        .unwrap();
    let exact_unfiltered = exact_cosine_top_k(&expected_live, &q_unfiltered, 10, &BTreeMap::new());
    let actual_unfiltered: Vec<String> = hits_unfiltered
        .result
        .hits
        .iter()
        .map(|h| h.id.clone())
        .collect();
    assert!(
        recall_at_k(&actual_unfiltered, &exact_unfiltered) >= 0.7,
        "rabitq4 unfiltered R@10 too low: actual={actual_unfiltered:?} exact={exact_unfiltered:?}"
    );
    assert!(!actual_unfiltered.iter().any(|id| deleted_ids.contains(id)));

    // Filtered vector recall.
    let alpha_filter = BTreeMap::from([("space_id".to_string(), "alpha".to_string())]);
    let hits_filtered = reopened
        .search_hits(
            "",
            Some(&q_unfiltered),
            SearchMode::Vector,
            query_options(10, alpha_filter.clone()),
            SearchOutOfCoreExecutionContext::default(),
            SearchHitHydration::Metadata,
        )
        .unwrap();
    let exact_filtered = exact_cosine_top_k(&expected_live, &q_unfiltered, 10, &alpha_filter);
    let actual_filtered: Vec<String> = hits_filtered
        .result
        .hits
        .iter()
        .map(|h| h.id.clone())
        .collect();
    assert!(
        recall_at_k(&actual_filtered, &exact_filtered) >= 0.7,
        "rabitq4 filtered R@10 too low: actual={actual_filtered:?} exact={exact_filtered:?}"
    );

    // Hybrid query scoring a text-only hit via score_quantized_candidate_by_id.
    let q_hybrid: Vec<f32> = (0..64).map(|d| if d == 0 { 1.0 } else { 0.0 }).collect();
    let hybrid_hits = reopened
        .search_hits(
            "rabitq4beaconunique",
            Some(&q_hybrid),
            SearchMode::Hybrid,
            query_options(10, BTreeMap::new()),
            SearchOutOfCoreExecutionContext::default(),
            SearchHitHydration::Metadata,
        )
        .unwrap();
    assert!(hybrid_hits.result.hits.iter().any(|h| h.id == docs[0].id));
}

#[test]
fn lexical_analyzer_mode_v3_with_mutation_run_migration_and_guards() {
    use crate::{SearchAnalyzerLexicon, SearchLexicalAnalyzerMode};

    let dir = TempDir::new("v3-to-v4-analyzer");
    let docs = vec![
        SearchDocument {
            id: "doc:0".into(),
            title: "Vertrag verlängern".into(),
            content: "Berliner Straße".into(),
            embedding: None,
            metadata: BTreeMap::from([("kind".into(), "memory".into())]),
        },
        SearchDocument {
            id: "doc:1".into(),
            title: "Frist verla\u{0308}ngern".into(),
            content: "Hauptstrasse".into(),
            embedding: None,
            metadata: BTreeMap::from([("kind".into(), "memory".into())]),
        },
        SearchDocument {
            id: "doc:2".into(),
            title: "Zurückziehen".into(),
            content: "Retracted v3 document".into(),
            embedding: None,
            metadata: BTreeMap::from([("kind".into(), "memory".into())]),
        },
    ];
    build_projection(
        &dir.0,
        &docs,
        SearchOutOfCoreStorageFormat::Compatible,
        None,
    );
    // Add an active mutation run retracting doc:2 and inserting doc:3 under v3.
    {
        let base = SearchOutOfCoreReader::open(&dir.0).unwrap();
        let mut mutator = SearchOutOfCoreGenerationWriter::prepare_streamed_delta(
            &base,
            SearchOutOfCoreGenerationBuildOptions::default(),
        )
        .unwrap();
        mutator.delete("doc:2").unwrap();
        upsert_document(
            &mut mutator,
            SearchDocument {
                id: "doc:3".into(),
                title: "Café öffnen".into(),
                content: "Added in v3 mutation run".into(),
                embedding: None,
                metadata: BTreeMap::from([("kind".into(), "memory".into())]),
            },
        )
        .unwrap();
        mutator.finish().unwrap();
    }

    // 1. Default reader (Legacy v3) reopens the published segment and mutation run cleanly.
    let v3_reader = SearchOutOfCoreReader::open(&dir.0).unwrap();
    assert_eq!(
        v3_reader.lexical_analyzer_mode(),
        SearchLexicalAnalyzerMode::Legacy
    );
    assert!(!v3_reader.manifest.mutation_runs.is_empty());
    assert_eq!(v3_reader.document_count(), 3);
    drop(v3_reader);

    let v3_entries = root_entry_names(&dir.0);
    let v3_selector = std::fs::read(dir.0.join(OUT_OF_CORE_MANIFEST_FILE)).unwrap();

    // 2. Opening a v3 directory with UnicodeFold without migration fails closed
    //    with HawDBError::Semantic and leaves disk untouched.
    let v4_lexicon = SearchAnalyzerLexicon::default().with_unicode_folding(true);
    let mismatch = SearchOutOfCoreReader::open_with_config_and_analyzer(
        &dir.0,
        SearchOutOfCoreConfig::default(),
        v4_lexicon.clone(),
    )
    .unwrap_err();
    assert!(matches!(mismatch, HawDBError::Semantic(_)), "{mismatch:?}");
    assert_eq!(root_entry_names(&dir.0), v3_entries);
    assert_eq!(
        std::fs::read(dir.0.join(OUT_OF_CORE_MANIFEST_FILE)).unwrap(),
        v3_selector
    );

    // 2b. Passing a UnicodeFold lexicon with `lexical_analyzer_mode: None`
    //     against a v3 directory fails closed instead of silently staying on Legacy.
    {
        let graph_dir = paired_graph_dir(&dir.0);
        let graph_lease =
            hawdb_storage::ownership::DatabaseDirectoryLease::acquire(&graph_dir).unwrap();
        let ownership =
            StartupMigrationOwnership::from_database_lease(&std::sync::Arc::new(graph_lease))
                .unwrap();
        let implicit_opts = SearchStorageMigrationOptions::new(
            SearchOutOfCoreStorageFormat::CompactDeduplicated,
            true,
        );
        let implicit_err = match preflight_startup_storage_migration(
            &dir.0,
            SearchOutOfCoreConfig::default(),
            v4_lexicon.clone(),
            crate::SearchLexicalSourcePolicy::default(),
            &implicit_opts,
            ownership,
        ) {
            Ok(_) => panic!("expected Semantic error for implicit UnicodeFold mismatch"),
            Err(err) => err,
        };
        assert!(
            matches!(implicit_err, HawDBError::Semantic(_)),
            "{implicit_err:?}"
        );
        assert_eq!(root_entry_names(&dir.0), v3_entries);
        assert_eq!(
            std::fs::read(dir.0.join(OUT_OF_CORE_MANIFEST_FILE)).unwrap(),
            v3_selector
        );
    }

    // 3. Unauthorized v3 -> v4 migration fails closed and preserves v3 + mutation run.
    let unauth_opts =
        SearchStorageMigrationOptions::new(SearchOutOfCoreStorageFormat::Compatible, false)
            .with_unicode_folding(true);
    let unauth_err = open_migrated(&dir.0, &unauth_opts).unwrap_err();
    assert!(
        unauth_err.to_string().contains("authorize_one_way_upgrade"),
        "{unauth_err:?}"
    );
    assert_eq!(root_entry_names(&dir.0), v3_entries);
    assert_eq!(
        std::fs::read(dir.0.join(OUT_OF_CORE_MANIFEST_FILE)).unwrap(),
        v3_selector
    );

    // 4. Failure before atomic publish preserves the v3 generation + mutation run.
    let auth_opts =
        SearchStorageMigrationOptions::new(SearchOutOfCoreStorageFormat::Compatible, true)
            .with_unicode_folding(true);
    inject_fail_before_publish(true);
    let fail_err = open_migrated(&dir.0, &auth_opts).unwrap_err();
    assert!(
        fail_err.to_string().contains("injected migration"),
        "{fail_err:?}"
    );
    assert_eq!(
        std::fs::read(dir.0.join(OUT_OF_CORE_MANIFEST_FILE)).unwrap(),
        v3_selector
    );
    let still_v3 = SearchOutOfCoreReader::open(&dir.0).unwrap();
    assert_eq!(
        still_v3.lexical_analyzer_mode(),
        SearchLexicalAnalyzerMode::Legacy
    );
    assert!(!still_v3.manifest.mutation_runs.is_empty());
    drop(still_v3);

    // 5. Authorized v3 -> v4 retry succeeds, bumps selector to v9, and keeps retractions.
    let (v4_reader, report) = open_migrated(&dir.0, &auth_opts).unwrap();
    assert!(report.migrated);
    assert_eq!(
        report.new_min_reader_version,
        manifest_version::UNICODE_FOLD_ANALYZER_VERSION
    );
    assert_eq!(
        v4_reader.lexical_analyzer_mode(),
        SearchLexicalAnalyzerMode::UnicodeFold
    );
    assert!(v4_reader.manifest.mutation_runs.is_empty());
    assert_eq!(v4_reader.document_count(), 3);
    assert_eq!(
        source_storage_format(&v4_reader.manifest),
        SearchOutOfCoreStorageFormat::Compatible
    );
    assert_eq!(
        source_vector_quantization(&v4_reader.manifest),
        SearchVectorQuantizationMode::Float32
    );
    // Simulated v8 reader refuses the v9 selector with UnsupportedStorageFormat.
    let v4_selector = std::fs::read(dir.0.join(OUT_OF_CORE_MANIFEST_FILE)).unwrap();
    let older_err = SearchOutOfCoreManifestBody::decode_for_reader_version(
        &v4_selector,
        None,
        manifest_version::QUANTIZED_RABITQ_4BIT_ONLY_VERSION,
    )
    .unwrap_err();
    assert_eq!(
        older_err,
        HawDBError::UnsupportedStorageFormat(StorageFormatError::UnsupportedVersion {
            format: hawdb_core::SEARCH_PROJECTION_MANIFEST_FORMAT,
            found: manifest_version::UNICODE_FOLD_ANALYZER_VERSION,
            supported: manifest_version::QUANTIZED_RABITQ_4BIT_ONLY_VERSION,
        })
    );
    #[cfg(feature = "full-text-search")]
    {
        for (query, expected_ids) in [
            ("verlangern", vec!["doc:0", "doc:1"]),
            ("strasse", vec!["doc:0"]),
            ("cafe", vec!["doc:3"]),
            ("zuruckziehen", vec![]),
        ] {
            let hits = v4_reader
                .search_hits(
                    query,
                    None,
                    SearchMode::Text,
                    query_options(10, BTreeMap::new()),
                    SearchOutOfCoreExecutionContext::default(),
                    SearchHitHydration::Metadata,
                )
                .unwrap();
            let mut ids: Vec<&str> = hits.result.hits.iter().map(|h| h.id.as_str()).collect();
            ids.sort();
            assert_eq!(ids, expected_ids, "query={query:?}");
        }
    }
    drop(v4_reader);

    // 6. Opening a v4 directory with default Legacy reader fails closed.
    let legacy_err = SearchOutOfCoreReader::open(&dir.0).unwrap_err();
    assert!(
        matches!(legacy_err, HawDBError::Semantic(_)),
        "{legacy_err:?}"
    );

    // 7. Repeat migration is an idempotent no-op, and `lexical_analyzer_mode: None`
    //    preserves UnicodeFold without misclassifying Compatible/Float32.
    let (noop_reader, noop_report) = open_migrated(&dir.0, &auth_opts).unwrap();
    assert!(!noop_report.migrated);
    assert_eq!(
        noop_reader.lexical_analyzer_mode(),
        SearchLexicalAnalyzerMode::UnicodeFold
    );
    drop(noop_reader);

    let preserve_opts =
        SearchStorageMigrationOptions::new(SearchOutOfCoreStorageFormat::Compatible, true);
    let (preserved_reader, preserved_report) = open_migrated(&dir.0, &preserve_opts).unwrap();
    assert!(!preserved_report.migrated);
    assert_eq!(
        preserved_reader.lexical_analyzer_mode(),
        SearchLexicalAnalyzerMode::UnicodeFold
    );
    drop(preserved_reader);

    // 8. Downgrade v4 -> v3 is refused before mutating disk.
    let downgrade_opts =
        SearchStorageMigrationOptions::new(SearchOutOfCoreStorageFormat::Compatible, true)
            .with_lexical_analyzer_mode(SearchLexicalAnalyzerMode::Legacy);
    let downgrade_err = open_migrated(&dir.0, &downgrade_opts).unwrap_err();
    assert!(
        matches!(downgrade_err, HawDBError::Semantic(_)),
        "{downgrade_err:?}"
    );
    assert_eq!(
        std::fs::read(dir.0.join(OUT_OF_CORE_MANIFEST_FILE)).unwrap(),
        v4_selector
    );

    let v4_entries = root_entry_names(&dir.0);

    // 9. A v9 UnicodeFold selector must not mask an unauthorized Compatible ->
    //    CompactDeduplicated storage upgrade when authorize_one_way_upgrade=false.
    let unauth_compact_opts = SearchStorageMigrationOptions::new(
        SearchOutOfCoreStorageFormat::CompactDeduplicated,
        false,
    );
    let unauth_compact_err = open_migrated(&dir.0, &unauth_compact_opts).unwrap_err();
    assert!(
        matches!(unauth_compact_err, HawDBError::Execution(_))
            && unauth_compact_err
                .to_string()
                .contains("authorize_one_way_upgrade"),
        "{unauth_compact_err:?}"
    );
    assert_eq!(root_entry_names(&dir.0), v4_entries);
    assert_eq!(
        std::fs::read(dir.0.join(OUT_OF_CORE_MANIFEST_FILE)).unwrap(),
        v4_selector
    );
    let still_compatible = SearchOutOfCoreReader::open_with_config_and_analyzer(
        &dir.0,
        SearchOutOfCoreConfig::default(),
        v4_lexicon.clone(),
    )
    .unwrap();
    assert_eq!(
        source_storage_format(&still_compatible.manifest),
        SearchOutOfCoreStorageFormat::Compatible
    );
    assert_eq!(
        source_vector_quantization(&still_compatible.manifest),
        SearchVectorQuantizationMode::Float32
    );
    assert_eq!(
        still_compatible.lexical_analyzer_mode(),
        SearchLexicalAnalyzerMode::UnicodeFold
    );
    assert_eq!(still_compatible.document_count(), 3);
    let hydrated_compatible = still_compatible
        .hydrate_documents(&["doc:0".into(), "doc:1".into(), "doc:3".into()])
        .unwrap()
        .documents;
    assert_eq!(
        hydrated_compatible
            .iter()
            .map(|doc| doc.id.as_str())
            .collect::<Vec<_>>(),
        vec!["doc:0", "doc:1", "doc:3"]
    );
    drop(still_compatible);

    // 10. Same-profile compaction on v9 Compatible + Float32 + UnicodeFold
    //     succeeds without authorize_one_way_upgrade=true.
    {
        let base = SearchOutOfCoreReader::open_with_config_and_analyzer(
            &dir.0,
            SearchOutOfCoreConfig::default(),
            v4_lexicon.clone(),
        )
        .unwrap();
        let build_opts = SearchOutOfCoreGenerationBuildOptions {
            analyzer_lexicon: v4_lexicon.clone(),
            ..Default::default()
        };
        let mut mutator =
            SearchOutOfCoreGenerationWriter::prepare_streamed_delta(&base, build_opts).unwrap();
        mutator.delete("doc:3").unwrap();
        upsert_document(
            &mut mutator,
            SearchDocument {
                id: "doc:4".into(),
                title: "Änderung".into(),
                content: "Große Prüfung".into(),
                embedding: None,
                metadata: BTreeMap::from([("kind".into(), "memory".into())]),
            },
        )
        .unwrap();
        mutator.finish().unwrap();
    }
    let with_doc4 = SearchOutOfCoreReader::open_with_config_and_analyzer(
        &dir.0,
        SearchOutOfCoreConfig::default(),
        v4_lexicon.clone(),
    )
    .unwrap();
    assert!(!with_doc4.manifest.mutation_runs.is_empty());
    assert_eq!(with_doc4.document_count(), 3);
    drop(with_doc4);

    let compact_same_compatible =
        SearchStorageMigrationOptions::new(SearchOutOfCoreStorageFormat::Compatible, false);
    let (compacted_compatible, compacted_compatible_report) =
        compact_migrated(&dir.0, &compact_same_compatible).unwrap();
    assert!(compacted_compatible_report.migrated);
    assert_eq!(
        compacted_compatible_report.new_min_reader_version,
        manifest_version::UNICODE_FOLD_ANALYZER_VERSION
    );
    assert!(compacted_compatible.manifest.mutation_runs.is_empty());
    assert_eq!(
        source_storage_format(&compacted_compatible.manifest),
        SearchOutOfCoreStorageFormat::Compatible
    );
    assert_eq!(
        source_vector_quantization(&compacted_compatible.manifest),
        SearchVectorQuantizationMode::Float32
    );
    assert_eq!(
        compacted_compatible.lexical_analyzer_mode(),
        SearchLexicalAnalyzerMode::UnicodeFold
    );
    assert_eq!(compacted_compatible.document_count(), 3);
    #[cfg(feature = "full-text-search")]
    {
        for (query, expected_ids) in [
            ("anderung", vec!["doc:4"]),
            ("grosse", vec!["doc:4"]),
            ("cafe", vec![]),
        ] {
            let hits = compacted_compatible
                .search_hits(
                    query,
                    None,
                    SearchMode::Text,
                    query_options(10, BTreeMap::new()),
                    SearchOutOfCoreExecutionContext::default(),
                    SearchHitHydration::Metadata,
                )
                .unwrap();
            let ids: Vec<&str> = hits.result.hits.iter().map(|h| h.id.as_str()).collect();
            assert_eq!(ids, expected_ids, "query={query:?}");
        }
    }
    drop(compacted_compatible);

    // 11. Authorized Compatible -> CompactDeduplicated upgrade on v9 succeeds
    //     and preserves UnicodeFold, selector v9, and all documents.
    let auth_compact_opts =
        SearchStorageMigrationOptions::new(SearchOutOfCoreStorageFormat::CompactDeduplicated, true);
    let (compact_v9, compact_v9_report) = open_migrated(&dir.0, &auth_compact_opts).unwrap();
    assert!(compact_v9_report.migrated);
    assert_eq!(
        compact_v9_report.new_min_reader_version,
        manifest_version::UNICODE_FOLD_ANALYZER_VERSION
    );
    assert_eq!(
        source_storage_format(&compact_v9.manifest),
        SearchOutOfCoreStorageFormat::CompactDeduplicated
    );
    assert_eq!(
        source_vector_quantization(&compact_v9.manifest),
        SearchVectorQuantizationMode::Float32
    );
    assert_eq!(
        compact_v9.lexical_analyzer_mode(),
        SearchLexicalAnalyzerMode::UnicodeFold
    );
    assert_eq!(compact_v9.document_count(), 3);
    let hydrated_compact = compact_v9
        .hydrate_documents(&["doc:0".into(), "doc:1".into(), "doc:4".into()])
        .unwrap()
        .documents;
    assert_eq!(
        hydrated_compact
            .iter()
            .map(|doc| doc.id.as_str())
            .collect::<Vec<_>>(),
        vec!["doc:0", "doc:1", "doc:4"]
    );
    #[cfg(feature = "full-text-search")]
    {
        for (query, expected_ids) in [
            ("verlangern", vec!["doc:0", "doc:1"]),
            ("anderung", vec!["doc:4"]),
        ] {
            let hits = compact_v9
                .search_hits(
                    query,
                    None,
                    SearchMode::Text,
                    query_options(10, BTreeMap::new()),
                    SearchOutOfCoreExecutionContext::default(),
                    SearchHitHydration::Metadata,
                )
                .unwrap();
            let mut ids: Vec<&str> = hits.result.hits.iter().map(|h| h.id.as_str()).collect();
            ids.sort();
            assert_eq!(ids, expected_ids, "query={query:?}");
        }
    }
    drop(compact_v9);

    // 12. Same-profile compaction on compact v9 succeeds without
    //     authorize_one_way_upgrade=true.
    {
        let base = SearchOutOfCoreReader::open_with_config_and_analyzer(
            &dir.0,
            SearchOutOfCoreConfig::default(),
            v4_lexicon.clone(),
        )
        .unwrap();
        let build_opts = SearchOutOfCoreGenerationBuildOptions {
            analyzer_lexicon: v4_lexicon.clone(),
            ..Default::default()
        };
        let mut mutator =
            SearchOutOfCoreGenerationWriter::prepare_streamed_delta(&base, build_opts).unwrap();
        mutator.delete("doc:4").unwrap();
        upsert_document(
            &mut mutator,
            SearchDocument {
                id: "doc:5".into(),
                title: "Übersicht".into(),
                content: "Kompakt Prüfung".into(),
                embedding: None,
                metadata: BTreeMap::from([("kind".into(), "memory".into())]),
            },
        )
        .unwrap();
        mutator.finish().unwrap();
    }
    let with_doc5 = SearchOutOfCoreReader::open_with_config_and_analyzer(
        &dir.0,
        SearchOutOfCoreConfig::default(),
        v4_lexicon.clone(),
    )
    .unwrap();
    assert!(!with_doc5.manifest.mutation_runs.is_empty());
    assert_eq!(with_doc5.document_count(), 3);
    drop(with_doc5);
    let compact_same_opts = SearchStorageMigrationOptions::new(
        SearchOutOfCoreStorageFormat::CompactDeduplicated,
        false,
    );
    let (compacted_v9, compacted_v9_report) = compact_migrated(&dir.0, &compact_same_opts).unwrap();
    assert!(compacted_v9_report.migrated);
    assert!(compacted_v9.manifest.mutation_runs.is_empty());
    assert_eq!(
        compacted_v9.manifest.min_reader_version,
        manifest_version::UNICODE_FOLD_ANALYZER_VERSION
    );
    assert_eq!(
        source_storage_format(&compacted_v9.manifest),
        SearchOutOfCoreStorageFormat::CompactDeduplicated
    );
    assert_eq!(
        source_vector_quantization(&compacted_v9.manifest),
        SearchVectorQuantizationMode::Float32
    );
    assert_eq!(
        compacted_v9.lexical_analyzer_mode(),
        SearchLexicalAnalyzerMode::UnicodeFold
    );
    assert_eq!(compacted_v9.document_count(), 3);
    drop(compacted_v9);

    let compact_v9_entries = root_entry_names(&dir.0);
    let compact_v9_selector = std::fs::read(dir.0.join(OUT_OF_CORE_MANIFEST_FILE)).unwrap();

    // 13. A v9 compact selector must not mask an unauthorized Float32 ->
    //     Float16DiskAnnRaBitQ quantization upgrade.
    let unauth_quant_opts = SearchStorageMigrationOptions::new(
        SearchOutOfCoreStorageFormat::CompactDeduplicated,
        false,
    )
    .with_vector_quantization(SearchVectorQuantizationMode::Float16DiskAnnRaBitQ);
    let unauth_quant_err = open_migrated(&dir.0, &unauth_quant_opts).unwrap_err();
    assert!(
        matches!(unauth_quant_err, HawDBError::Execution(_))
            && unauth_quant_err
                .to_string()
                .contains("authorize_one_way_upgrade"),
        "{unauth_quant_err:?}"
    );
    assert_eq!(root_entry_names(&dir.0), compact_v9_entries);
    assert_eq!(
        std::fs::read(dir.0.join(OUT_OF_CORE_MANIFEST_FILE)).unwrap(),
        compact_v9_selector
    );
    let still_float32 = SearchOutOfCoreReader::open_with_config_and_analyzer(
        &dir.0,
        SearchOutOfCoreConfig::default(),
        v4_lexicon.clone(),
    )
    .unwrap();
    assert_eq!(
        source_vector_quantization(&still_float32.manifest),
        SearchVectorQuantizationMode::Float32
    );
    assert_eq!(still_float32.document_count(), 3);
    drop(still_float32);

    let auth_quant_opts =
        SearchStorageMigrationOptions::new(SearchOutOfCoreStorageFormat::CompactDeduplicated, true)
            .with_vector_quantization(SearchVectorQuantizationMode::Float16DiskAnnRaBitQ);
    let (quant_v9, quant_v9_report) = open_migrated(&dir.0, &auth_quant_opts).unwrap();
    assert!(quant_v9_report.migrated);
    assert_eq!(
        quant_v9_report.new_min_reader_version,
        manifest_version::UNICODE_FOLD_ANALYZER_VERSION
    );
    assert_eq!(
        source_storage_format(&quant_v9.manifest),
        SearchOutOfCoreStorageFormat::CompactDeduplicated
    );
    assert_eq!(
        source_vector_quantization(&quant_v9.manifest),
        SearchVectorQuantizationMode::Float16DiskAnnRaBitQ
    );
    assert_eq!(
        quant_v9.lexical_analyzer_mode(),
        SearchLexicalAnalyzerMode::UnicodeFold
    );
    assert_eq!(quant_v9.document_count(), 3);
    let hydrated_quant = quant_v9
        .hydrate_documents(&["doc:0".into(), "doc:1".into(), "doc:5".into()])
        .unwrap()
        .documents;
    assert_eq!(
        hydrated_quant
            .iter()
            .map(|doc| doc.id.as_str())
            .collect::<Vec<_>>(),
        vec!["doc:0", "doc:1", "doc:5"]
    );
    #[cfg(feature = "full-text-search")]
    {
        for (query, expected_ids) in [
            ("verlangern", vec!["doc:0", "doc:1"]),
            ("ubersicht", vec!["doc:5"]),
            ("anderung", vec![]),
        ] {
            let hits = quant_v9
                .search_hits(
                    query,
                    None,
                    SearchMode::Text,
                    query_options(10, BTreeMap::new()),
                    SearchOutOfCoreExecutionContext::default(),
                    SearchHitHydration::Metadata,
                )
                .unwrap();
            let mut ids: Vec<&str> = hits.result.hits.iter().map(|h| h.id.as_str()).collect();
            ids.sort();
            assert_eq!(ids, expected_ids, "query={query:?}");
        }
    }
}

#[test]
fn analyzer_language_v12_migration_lateral_switch_and_guards() {
    use crate::{SearchAnalyzerLexicon, SearchLanguage, SearchLexicalAnalyzerMode};

    let dir = TempDir::new("v3-to-v12-lang");
    let docs = vec![
        SearchDocument {
            id: "doc:0".into(),
            title: "Rechnungen verlängern".into(),
            content: "Berliner Straße invoices".into(),
            embedding: None,
            metadata: BTreeMap::from([("kind".into(), "memory".into())]),
        },
        SearchDocument {
            id: "doc:1".into(),
            title: "Frist verla\u{0308}ngern".into(),
            content: "Hauptstrasse".into(),
            embedding: None,
            metadata: BTreeMap::from([("kind".into(), "memory".into())]),
        },
        SearchDocument {
            id: "doc:2".into(),
            title: "Zurückziehen".into(),
            content: "Retracted v3 document".into(),
            embedding: None,
            metadata: BTreeMap::from([("kind".into(), "memory".into())]),
        },
    ];
    build_projection(
        &dir.0,
        &docs,
        SearchOutOfCoreStorageFormat::Compatible,
        None,
    );
    {
        let base = SearchOutOfCoreReader::open(&dir.0).unwrap();
        let mut mutator = SearchOutOfCoreGenerationWriter::prepare_streamed_delta(
            &base,
            SearchOutOfCoreGenerationBuildOptions::default(),
        )
        .unwrap();
        mutator.delete("doc:2").unwrap();
        upsert_document(
            &mut mutator,
            SearchDocument {
                id: "doc:3".into(),
                title: "Café öffnen".into(),
                content: "Added in v3 mutation".into(),
                embedding: None,
                metadata: BTreeMap::from([("kind".into(), "memory".into())]),
            },
        )
        .unwrap();
        mutator.finish().unwrap();
    }

    let v3_entries = root_entry_names(&dir.0);
    let v3_selector = std::fs::read(dir.0.join(OUT_OF_CORE_MANIFEST_FILE)).unwrap();
    let de_lexicon =
        SearchAnalyzerLexicon::default().with_analyzer_language(SearchLanguage::German);
    let en_lexicon =
        SearchAnalyzerLexicon::default().with_analyzer_language(SearchLanguage::English);

    // 1. Direct open with German fails closed and leaves disk untouched.
    let mismatch = SearchOutOfCoreReader::open_with_config_and_analyzer(
        &dir.0,
        SearchOutOfCoreConfig::default(),
        de_lexicon.clone(),
    )
    .unwrap_err();
    assert!(matches!(mismatch, HawDBError::Semantic(_)), "{mismatch:?}");
    assert_eq!(
        std::fs::read(dir.0.join(OUT_OF_CORE_MANIFEST_FILE)).unwrap(),
        v3_selector
    );

    // 2. Conflicting (Legacy, Some(German)) migration fails closed.
    let mut bad_opts =
        SearchStorageMigrationOptions::new(SearchOutOfCoreStorageFormat::Compatible, true);
    bad_opts.lexical_analyzer_mode = Some(SearchLexicalAnalyzerMode::Legacy);
    bad_opts.analyzer_language = Some(SearchLanguage::German);
    let bad_err = open_migrated(&dir.0, &bad_opts).unwrap_err();
    assert!(matches!(bad_err, HawDBError::Semantic(_)), "{bad_err:?}");
    assert_eq!(root_entry_names(&dir.0), v3_entries);

    // 3. Implicit German lexicon with `analyzer_language: None` fails closed.
    {
        let graph_dir = paired_graph_dir(&dir.0);
        let graph_lease =
            hawdb_storage::ownership::DatabaseDirectoryLease::acquire(&graph_dir).unwrap();
        let ownership =
            StartupMigrationOwnership::from_database_lease(&std::sync::Arc::new(graph_lease))
                .unwrap();
        let implicit_opts = SearchStorageMigrationOptions::new(
            SearchOutOfCoreStorageFormat::CompactDeduplicated,
            true,
        );
        let err = match preflight_startup_storage_migration(
            &dir.0,
            SearchOutOfCoreConfig::default(),
            de_lexicon.clone(),
            crate::SearchLexicalSourcePolicy::default(),
            &implicit_opts,
            ownership,
        ) {
            Ok(_) => panic!("expected Semantic error for implicit German mismatch"),
            Err(err) => err,
        };
        assert!(matches!(err, HawDBError::Semantic(_)), "{err:?}");
    }

    // 4. Unauthorized v3 -> v12 German migration fails closed.
    let unauth_de =
        SearchStorageMigrationOptions::new(SearchOutOfCoreStorageFormat::Compatible, false)
            .with_analyzer_language(SearchLanguage::German);
    let unauth_err = open_migrated(&dir.0, &unauth_de).unwrap_err();
    assert!(
        unauth_err.to_string().contains("authorize_one_way_upgrade"),
        "{unauth_err:?}"
    );
    assert_eq!(
        std::fs::read(dir.0.join(OUT_OF_CORE_MANIFEST_FILE)).unwrap(),
        v3_selector
    );

    // 5. Pre-publish failure leaves v3 intact; retry succeeds and stamps v12.
    let auth_de =
        SearchStorageMigrationOptions::new(SearchOutOfCoreStorageFormat::Compatible, true)
            .with_analyzer_language(SearchLanguage::German);
    inject_fail_before_publish(true);
    let fail_err = open_migrated(&dir.0, &auth_de).unwrap_err();
    assert!(
        fail_err.to_string().contains("injected migration"),
        "{fail_err:?}"
    );
    assert_eq!(
        std::fs::read(dir.0.join(OUT_OF_CORE_MANIFEST_FILE)).unwrap(),
        v3_selector
    );

    let (de_reader, de_report) = open_migrated(&dir.0, &auth_de).unwrap();
    assert!(de_report.migrated);
    assert_eq!(
        de_report.new_min_reader_version,
        manifest_version::LANGUAGE_ANALYZER_VERSION
    );
    assert_eq!(
        de_reader.lexical_analyzer_mode(),
        SearchLexicalAnalyzerMode::UnicodeFold
    );
    assert_eq!(de_reader.analyzer_language(), Some(SearchLanguage::German));
    assert_eq!(de_reader.document_count(), 3);

    // Simulated v9 and typed-only v10 readers refuse the v12 selector with
    // UnsupportedStorageFormat.
    let v12_selector = std::fs::read(dir.0.join(OUT_OF_CORE_MANIFEST_FILE)).unwrap();
    for older_supported in [
        manifest_version::UNICODE_FOLD_ANALYZER_VERSION,
        manifest_version::TYPED_METADATA_SYNOPSIS_VERSION,
    ] {
        let older_err = SearchOutOfCoreManifestBody::decode_for_reader_version(
            &v12_selector,
            None,
            older_supported,
        )
        .unwrap_err();
        assert_eq!(
            older_err,
            HawDBError::UnsupportedStorageFormat(StorageFormatError::UnsupportedVersion {
                format: hawdb_core::SEARCH_PROJECTION_MANIFEST_FORMAT,
                found: manifest_version::LANGUAGE_ANALYZER_VERSION,
                supported: older_supported,
            })
        );
    }
    #[cfg(feature = "full-text-search")]
    for (query, expected_ids) in [
        ("Rechnung", vec!["doc:0"]),
        ("verlaengern", vec!["doc:0", "doc:1"]),
        ("strasse", vec!["doc:0"]),
        ("cafe", vec!["doc:3"]),
        ("zuruckziehen", vec![]),
    ] {
        let hits = de_reader
            .search_hits(
                query,
                None,
                SearchMode::Text,
                query_options(10, BTreeMap::new()),
                SearchOutOfCoreExecutionContext::default(),
                SearchHitHydration::Metadata,
            )
            .unwrap();
        let mut ids: Vec<&str> = hits.result.hits.iter().map(|h| h.id.as_str()).collect();
        ids.sort();
        assert_eq!(ids, expected_ids, "query={query:?}");
    }
    drop(de_reader);

    // 6. Repeat migration & `analyzer_language: None` preserve German as no-op.
    let (_, noop) = open_migrated(&dir.0, &auth_de).unwrap();
    assert!(!noop.migrated);
    let preserve =
        SearchStorageMigrationOptions::new(SearchOutOfCoreStorageFormat::Compatible, true);
    let (preserved, preserved_report) = open_migrated(&dir.0, &preserve).unwrap();
    assert!(!preserved_report.migrated);
    assert_eq!(preserved.analyzer_language(), Some(SearchLanguage::German));
    drop(preserved);

    // 7. v12 must not mask unauthorized Compatible -> CompactDeduplicated upgrade.
    let unauth_compact = SearchStorageMigrationOptions::new(
        SearchOutOfCoreStorageFormat::CompactDeduplicated,
        false,
    );
    let unauth_compact_err = open_migrated(&dir.0, &unauth_compact).unwrap_err();
    assert!(
        unauth_compact_err
            .to_string()
            .contains("authorize_one_way_upgrade"),
        "{unauth_compact_err:?}"
    );
    let auth_compact =
        SearchStorageMigrationOptions::new(SearchOutOfCoreStorageFormat::CompactDeduplicated, true);
    let (compact_de, compact_report) = open_migrated(&dir.0, &auth_compact).unwrap();
    assert!(compact_report.migrated);
    assert_eq!(
        compact_report.new_min_reader_version,
        manifest_version::LANGUAGE_ANALYZER_VERSION
    );
    assert_eq!(
        source_storage_format(&compact_de.manifest),
        SearchOutOfCoreStorageFormat::CompactDeduplicated
    );
    assert_eq!(compact_de.analyzer_language(), Some(SearchLanguage::German));
    drop(compact_de);

    // 8. v12 must not mask unauthorized Float32 -> Float16DiskAnnRaBitQ upgrade.
    let unauth_quant = SearchStorageMigrationOptions::new(
        SearchOutOfCoreStorageFormat::CompactDeduplicated,
        false,
    )
    .with_vector_quantization(SearchVectorQuantizationMode::Float16DiskAnnRaBitQ);
    let unauth_quant_err = open_migrated(&dir.0, &unauth_quant).unwrap_err();
    assert!(
        unauth_quant_err
            .to_string()
            .contains("authorize_one_way_upgrade"),
        "{unauth_quant_err:?}"
    );
    let auth_quant =
        SearchStorageMigrationOptions::new(SearchOutOfCoreStorageFormat::CompactDeduplicated, true)
            .with_vector_quantization(SearchVectorQuantizationMode::Float16DiskAnnRaBitQ);
    let (quant_de, quant_report) = open_migrated(&dir.0, &auth_quant).unwrap();
    assert!(quant_report.migrated);
    assert_eq!(
        quant_report.new_min_reader_version,
        manifest_version::LANGUAGE_ANALYZER_VERSION
    );
    assert_eq!(quant_de.analyzer_language(), Some(SearchLanguage::German));
    drop(quant_de);

    // 9. Lateral German -> English switch at v12 rewrites without requiring
    //    authorize_one_way_upgrade=true and preserves v12 + quantization.
    let switch_en = SearchStorageMigrationOptions::new(
        SearchOutOfCoreStorageFormat::CompactDeduplicated,
        false,
    )
    .with_vector_quantization(SearchVectorQuantizationMode::Float16DiskAnnRaBitQ)
    .with_analyzer_language(SearchLanguage::English);
    let (en_reader, en_report) = open_migrated(&dir.0, &switch_en).unwrap();
    assert!(en_report.migrated);
    assert_eq!(
        en_report.new_min_reader_version,
        manifest_version::LANGUAGE_ANALYZER_VERSION
    );
    assert_eq!(en_reader.analyzer_language(), Some(SearchLanguage::English));
    #[cfg(feature = "full-text-search")]
    {
        let hits = en_reader
            .search_hits(
                "invoice",
                None,
                SearchMode::Text,
                query_options(10, BTreeMap::new()),
                SearchOutOfCoreExecutionContext::default(),
                SearchHitHydration::Metadata,
            )
            .unwrap();
        assert_eq!(
            hits.result
                .hits
                .iter()
                .map(|h| h.id.as_str())
                .collect::<Vec<_>>(),
            vec!["doc:0"]
        );
    }
    drop(en_reader);

    // Reopening with German lexicon after switching to English fails closed.
    let stale_de = SearchOutOfCoreReader::open_with_config_and_analyzer(
        &dir.0,
        SearchOutOfCoreConfig::default(),
        de_lexicon,
    )
    .unwrap_err();
    assert!(matches!(stale_de, HawDBError::Semantic(_)), "{stale_de:?}");
    let ok_en = SearchOutOfCoreReader::open_with_config_and_analyzer(
        &dir.0,
        SearchOutOfCoreConfig::default(),
        en_lexicon,
    )
    .unwrap();
    assert_eq!(ok_en.analyzer_language(), Some(SearchLanguage::English));
}

#[test]
fn typed_synopsis_v10_migration_preserves_v5_and_upgrades_to_v12_combined() {
    use crate::{
        IntervalBoundMode, MissingStartPolicy, SearchLanguage, SearchLexicalAnalyzerMode,
        TypedSearchPredicate, TypedSearchPredicateSet,
    };

    let dir = TempDir::new("v10-typed-to-v12-combined");
    let mut writer = SearchOutOfCoreGenerationWriter::create(
        &dir.0,
        SearchOutOfCoreGenerationBuildOptions::default(),
    )
    .unwrap()
    .with_storage_format(SearchOutOfCoreStorageFormat::Compatible)
    .with_typed_metadata_synopsis(true);
    writer
        .push(SearchDocument {
            id: "doc:0".into(),
            title: "Rechnungen verlängern".into(),
            content: "Berliner Straße".into(),
            embedding: None,
            metadata: BTreeMap::from([
                ("kind".into(), "memory".into()),
                ("valid_from".into(), "100".into()),
                ("valid_to".into(), "200".into()),
            ]),
        })
        .unwrap();
    writer.finish().unwrap();

    // Typed-only selector stays at v10: v10 reads it, v9 refuses it.
    let v10_selector = std::fs::read(dir.0.join(OUT_OF_CORE_MANIFEST_FILE)).unwrap();
    let v10_manifest = SearchOutOfCoreManifestBody::decode_for_reader_version(
        &v10_selector,
        None,
        manifest_version::TYPED_METADATA_SYNOPSIS_VERSION,
    )
    .unwrap();
    assert_eq!(
        v10_manifest.min_reader_version,
        manifest_version::TYPED_METADATA_SYNOPSIS_VERSION
    );
    assert_eq!(v10_manifest.analyzer_language, None);
    assert!(v10_manifest
        .segments
        .iter()
        .all(|s| s.descriptor_version == Some(TYPED_SYNOPSIS_DESCRIPTOR_VERSION)));
    assert_eq!(
        SearchOutOfCoreManifestBody::decode_for_reader_version(
            &v10_selector,
            None,
            manifest_version::UNICODE_FOLD_ANALYZER_VERSION,
        )
        .unwrap_err(),
        HawDBError::UnsupportedStorageFormat(StorageFormatError::UnsupportedVersion {
            format: hawdb_core::SEARCH_PROJECTION_MANIFEST_FORMAT,
            found: manifest_version::TYPED_METADATA_SYNOPSIS_VERSION,
            supported: manifest_version::UNICODE_FOLD_ANALYZER_VERSION,
        })
    );

    // 1. Migrating typed-only v10 -> CompactDeduplicated preserves V5 descriptors
    //    and never regresses min_reader_version below v10.
    let unauth_compact = SearchStorageMigrationOptions::new(
        SearchOutOfCoreStorageFormat::CompactDeduplicated,
        false,
    );
    assert!(open_migrated(&dir.0, &unauth_compact)
        .unwrap_err()
        .to_string()
        .contains("authorize_one_way_upgrade"));
    let auth_compact =
        SearchStorageMigrationOptions::new(SearchOutOfCoreStorageFormat::CompactDeduplicated, true);
    let (compact_v10, compact_report) = open_migrated(&dir.0, &auth_compact).unwrap();
    assert!(compact_report.migrated);
    assert_eq!(
        compact_report.new_min_reader_version,
        manifest_version::TYPED_METADATA_SYNOPSIS_VERSION
    );
    assert_eq!(compact_v10.analyzer_language(), None);
    assert!(compact_v10
        .manifest
        .segments
        .iter()
        .all(|s| s.descriptor_version == Some(TYPED_SYNOPSIS_DESCRIPTOR_VERSION)));
    drop(compact_v10);

    // 2. Upgrading typed-only v10 -> German language requires authorization and
    //    produces a combined v12 selector preserving V5 typed synopses.
    let unauth_de = SearchStorageMigrationOptions::new(
        SearchOutOfCoreStorageFormat::CompactDeduplicated,
        false,
    )
    .with_analyzer_language(SearchLanguage::German);
    assert!(open_migrated(&dir.0, &unauth_de)
        .unwrap_err()
        .to_string()
        .contains("authorize_one_way_upgrade"));

    let auth_de =
        SearchStorageMigrationOptions::new(SearchOutOfCoreStorageFormat::CompactDeduplicated, true)
            .with_analyzer_language(SearchLanguage::German);
    let (combined_reader, combined_report) = open_migrated(&dir.0, &auth_de).unwrap();
    assert!(combined_report.migrated);
    assert_eq!(
        combined_report.new_min_reader_version,
        manifest_version::LANGUAGE_ANALYZER_VERSION
    );
    assert_eq!(
        combined_reader.lexical_analyzer_mode(),
        SearchLexicalAnalyzerMode::UnicodeFold
    );
    assert_eq!(
        combined_reader.analyzer_language(),
        Some(SearchLanguage::German)
    );
    assert!(combined_reader
        .manifest
        .segments
        .iter()
        .all(|s| s.descriptor_version == Some(TYPED_SYNOPSIS_DESCRIPTOR_VERSION)));

    // Combined v12 selector is refused by both v9 and typed-only v10 readers.
    let v12_selector = std::fs::read(dir.0.join(OUT_OF_CORE_MANIFEST_FILE)).unwrap();
    for older_supported in [
        manifest_version::UNICODE_FOLD_ANALYZER_VERSION,
        manifest_version::TYPED_METADATA_SYNOPSIS_VERSION,
    ] {
        assert_eq!(
            SearchOutOfCoreManifestBody::decode_for_reader_version(
                &v12_selector,
                None,
                older_supported,
            )
            .unwrap_err(),
            HawDBError::UnsupportedStorageFormat(StorageFormatError::UnsupportedVersion {
                format: hawdb_core::SEARCH_PROJECTION_MANIFEST_FORMAT,
                found: manifest_version::LANGUAGE_ANALYZER_VERSION,
                supported: older_supported,
            })
        );
    }

    // Both German stemming and V5 typed synopsis pruning remain active.
    #[cfg(feature = "full-text-search")]
    {
        let matched = combined_reader
            .search_with_typed_options_detailed(
                "Rechnung",
                None,
                SearchMode::Text,
                query_options(10, BTreeMap::new()).with_typed_predicates(
                    TypedSearchPredicateSet::new(vec![TypedSearchPredicate::interval_overlaps(
                        "valid_from",
                        "valid_to",
                        Some(150),
                        Some(250),
                        IntervalBoundMode::HalfOpen,
                        MissingStartPolicy::Exclude,
                    )]),
                ),
            )
            .unwrap();
        assert_eq!(
            matched
                .output()
                .result
                .hits
                .iter()
                .map(|h| h.id.as_str())
                .collect::<Vec<_>>(),
            vec!["doc:0"]
        );
        assert!(matched.typed_predicate_report().typed_synopsis_used);

        let pruned = combined_reader
            .search_with_typed_options_detailed(
                "Rechnung",
                None,
                SearchMode::Text,
                query_options(10, BTreeMap::new()).with_typed_predicates(
                    TypedSearchPredicateSet::new(vec![TypedSearchPredicate::interval_overlaps(
                        "valid_from",
                        "valid_to",
                        Some(200),
                        Some(300),
                        IntervalBoundMode::HalfOpen,
                        MissingStartPolicy::Exclude,
                    )]),
                ),
            )
            .unwrap();
        assert!(pruned.output().result.hits.is_empty());
        assert!(pruned.typed_predicate_report().typed_synopsis_used);
        assert_eq!(
            pruned.typed_predicate_report().typed_pruned_segment_count,
            1
        );
    }
}

#[test]
fn compact_deduplicated_with_pending_mutation_runs_skips_rewrite_by_default() {
    let dir = TempDir::new("compact-pending-mutation-runs-noop");
    let docs = (0..3)
        .map(|i| SearchDocument {
            id: format!("doc:{i}"),
            title: format!("Title {i}"),
            content: format!("original body {i}"),
            embedding: None,
            metadata: BTreeMap::from([("kind".into(), "memory".into())]),
        })
        .collect::<Vec<_>>();
    build_projection(
        &dir.0,
        &docs,
        SearchOutOfCoreStorageFormat::CompactDeduplicated,
        None,
    );
    let base = SearchOutOfCoreReader::open(&dir.0).unwrap();
    {
        let mut mutator = SearchOutOfCoreGenerationWriter::prepare_streamed_delta(
            &base,
            SearchOutOfCoreGenerationBuildOptions::default(),
        )
        .unwrap();
        upsert_document(
            &mut mutator,
            SearchDocument {
                id: "doc:0".into(),
                title: "Title 0".into(),
                content: "updated body 0".into(),
                embedding: None,
                metadata: BTreeMap::from([("kind".into(), "memory".into())]),
            },
        )
        .unwrap();
        mutator.delete("doc:1").unwrap();
        upsert_document(
            &mut mutator,
            SearchDocument {
                id: "doc:3".into(),
                title: "Title 3".into(),
                content: "inserted body 3".into(),
                embedding: None,
                metadata: BTreeMap::from([("kind".into(), "memory".into())]),
            },
        )
        .unwrap();
        mutator.finish().unwrap();
    }
    drop(base);

    let mutated = SearchOutOfCoreReader::open(&dir.0).unwrap();
    assert!(!mutated.manifest.mutation_runs.is_empty());
    let mutated_generation = mutated.manifest.generation;
    drop(mutated);
    let before_selector = std::fs::read(dir.0.join(OUT_OF_CORE_MANIFEST_FILE)).unwrap();

    // Default migration options (used by EmbeddedStore::open on startup/recovery)
    // must be a no-op when format, selector floor, quantization, analyzer, and
    // resident-snapshot cleanup already match target.
    let default_opts =
        SearchStorageMigrationOptions::new(SearchOutOfCoreStorageFormat::CompactDeduplicated, true);
    let (reopened, report) = {
        let lease =
            hawdb_storage::ownership::DatabaseDirectoryLease::acquire(&paired_graph_dir(&dir.0))
                .unwrap();
        let ownership =
            StartupMigrationOwnership::from_database_lease(&std::sync::Arc::new(lease)).unwrap();
        preflight_startup_storage_migration(
            &dir.0,
            SearchOutOfCoreConfig::default(),
            crate::SearchAnalyzerLexicon::default(),
            crate::SearchLexicalSourcePolicy::default(),
            &default_opts,
            ownership,
        )
        .unwrap()
        .execute()
        .unwrap()
    };
    assert!(!report.migrated);
    assert_eq!(report.previous_generation, mutated_generation);
    assert_eq!(report.new_generation, mutated_generation);
    assert_eq!(reopened.manifest.generation, mutated_generation);
    assert!(!reopened.manifest.mutation_runs.is_empty());
    assert_eq!(reopened.document_count(), 3);
    assert_eq!(
        std::fs::read(dir.0.join(OUT_OF_CORE_MANIFEST_FILE)).unwrap(),
        before_selector
    );
    let missing_err = reopened.hydrate_documents(&["doc:1".into()]).unwrap_err();
    assert!(
        matches!(missing_err, HawDBError::Semantic(_)) && missing_err.to_string().contains("doc:1"),
        "{missing_err:?}"
    );
    let hydrated = reopened
        .hydrate_documents(&["doc:0".into(), "doc:2".into(), "doc:3".into()])
        .unwrap()
        .documents;
    let by_id = hydrated
        .into_iter()
        .map(|doc| (doc.id, doc.content))
        .collect::<BTreeMap<_, _>>();
    assert_eq!(
        by_id.get("doc:0").map(String::as_str),
        Some("updated body 0")
    );
    assert!(!by_id.contains_key("doc:1"));
    assert_eq!(
        by_id.get("doc:2").map(String::as_str),
        Some("original body 2")
    );
    assert_eq!(
        by_id.get("doc:3").map(String::as_str),
        Some("inserted body 3")
    );
    drop(reopened);

    // Explicit opt-in same-format compaction still absorbs pending mutation runs.
    let compact_opts = SearchStorageMigrationOptions::new(
        SearchOutOfCoreStorageFormat::CompactDeduplicated,
        false,
    );
    let (compacted, compacted_report) = compact_migrated(&dir.0, &compact_opts).unwrap();
    assert!(compacted_report.migrated);
    assert!(compacted_report.new_generation > mutated_generation);
    assert!(compacted.manifest.mutation_runs.is_empty());
    assert_eq!(compacted.document_count(), 3);
    let compacted_by_id = compacted
        .hydrate_documents(&["doc:0".into(), "doc:2".into(), "doc:3".into()])
        .unwrap()
        .documents
        .into_iter()
        .map(|doc| (doc.id, doc.content))
        .collect::<BTreeMap<_, _>>();
    assert_eq!(compacted_by_id, by_id);
}

#[cfg(unix)]
#[test]
fn graph_binding_verification_pins_captured_directory_inode_against_path_swap_and_symlinks() {
    use crate::projection_ownership::{
        read_graph_binding_in_directory, require_verified_graph_binding_in_directory,
        GRAPH_BINDING_MARKER,
    };
    use hawdb_storage::file_descriptors::ProjectFileDescriptors;
    use hawdb_storage::file_io::SourceDirectory;

    let dir = TempDir::new("captured-graph-binding-swap");
    let options = SearchOutOfCoreGenerationBuildOptions::default();
    let mut writer = SearchOutOfCoreGenerationWriter::create(&dir.0, options)
        .unwrap()
        .with_storage_format(SearchOutOfCoreStorageFormat::CompactDeduplicated);
    writer
        .push(SearchDocument {
            id: "doc:1".into(),
            title: "t".into(),
            content: "body".into(),
            embedding: None,
            metadata: BTreeMap::new(),
        })
        .unwrap();
    writer.finish().unwrap();

    let graph_dir = paired_graph_dir(&dir.0);
    let graph_lease = std::sync::Arc::new(
        hawdb_storage::ownership::DatabaseDirectoryLease::acquire(&graph_dir).unwrap(),
    );
    let ownership = StartupMigrationOwnership::from_database_lease(&graph_lease).unwrap();
    let expected_owner = ownership.binding_identity().to_string();
    crate::projection_ownership::record_graph_binding_if_absent(&dir.0, &expected_owner).unwrap();

    // 1. Captured SourceDirectory rejects a symlink binding instead of following it.
    let symlink_root = TempDir::new("captured-graph-binding-symlink");
    let _ = std::fs::remove_file(symlink_root.0.join(GRAPH_BINDING_MARKER));
    let real_binding = symlink_root.0.join("real_binding");
    std::fs::write(
        &real_binding,
        format!("hawdb search projection graph binding v1\nowner {expected_owner}\n"),
    )
    .unwrap();
    std::os::unix::fs::symlink(&real_binding, symlink_root.0.join(GRAPH_BINDING_MARKER)).unwrap();
    let project_fds = ProjectFileDescriptors::acquire_component(&symlink_root.0, false).unwrap();
    let captured = SourceDirectory::capture(&symlink_root.0, &project_fds.io_context()).unwrap();
    assert!(read_graph_binding_in_directory(&captured, &symlink_root.0).is_err());
    assert!(require_verified_graph_binding_in_directory(
        &captured,
        &symlink_root.0,
        &expected_owner
    )
    .is_err());
    drop(captured);
    drop(project_fds);

    // 2. Missing / corrupt / mismatched checks through captured SourceDirectory keep typed errors.
    let edge_root = TempDir::new("captured-graph-binding-edges");
    let _ = std::fs::remove_file(edge_root.0.join(GRAPH_BINDING_MARKER));
    let edge_fds = ProjectFileDescriptors::acquire_component(&edge_root.0, false).unwrap();
    let edge_dir = SourceDirectory::capture(&edge_root.0, &edge_fds.io_context()).unwrap();
    assert_eq!(
        read_graph_binding_in_directory(&edge_dir, &edge_root.0).unwrap(),
        None
    );
    assert!(matches!(
        require_verified_graph_binding_in_directory(&edge_dir, &edge_root.0, &expected_owner),
        Err(HawDBError::Execution(_))
    ));
    std::fs::write(edge_root.0.join(GRAPH_BINDING_MARKER), "bad header\n").unwrap();
    assert!(matches!(
        require_verified_graph_binding_in_directory(&edge_dir, &edge_root.0, &expected_owner),
        Err(HawDBError::SearchProjectionOwnershipMarkerCorrupt { ref marker, .. })
            if marker == GRAPH_BINDING_MARKER
    ));
    std::fs::write(
        edge_root.0.join(GRAPH_BINDING_MARKER),
        "hawdb search projection graph binding v1\nowner branch:other:other\n",
    )
    .unwrap();
    let mismatch =
        require_verified_graph_binding_in_directory(&edge_dir, &edge_root.0, &expected_owner)
            .unwrap_err();
    assert!(
        matches!(mismatch, HawDBError::Execution(ref msg) if msg.contains("branch:other:other")),
        "{mismatch:?}"
    );
    drop(edge_dir);
    drop(edge_fds);

    // 3. Path swap after preflight: `execute` checks the locked captured inode,
    //    NOT the newly substituted directory at the original pathname.
    let migrate_opts =
        SearchStorageMigrationOptions::new(SearchOutOfCoreStorageFormat::CompactDeduplicated, true);
    let moved = dir.0.with_file_name(format!(
        "{}-moved",
        dir.0.file_name().unwrap().to_string_lossy()
    ));
    let plan = preflight_startup_storage_migration(
        &dir.0,
        SearchOutOfCoreConfig::default(),
        crate::SearchAnalyzerLexicon::default(),
        crate::SearchLexicalSourcePolicy::default(),
        &migrate_opts,
        StartupMigrationOwnership::from_database_lease(&graph_lease).unwrap(),
    )
    .unwrap();
    assert!(!plan.needs_rewrite());

    std::fs::rename(&dir.0, &moved).unwrap();
    std::fs::create_dir(&dir.0).unwrap();
    // Put a valid matching binding at the swapped path, while mutating the
    // real captured inode to belong to an unrelated owner.
    std::fs::write(
        dir.0.join(GRAPH_BINDING_MARKER),
        format!("hawdb search projection graph binding v1\nowner {expected_owner}\n"),
    )
    .unwrap();
    std::fs::write(
        moved.join(GRAPH_BINDING_MARKER),
        "hawdb search projection graph binding v1\nowner branch:foreign:owner\n",
    )
    .unwrap();
    let err = plan.execute().unwrap_err();
    assert!(
        matches!(err, HawDBError::Execution(ref msg) if msg.contains("branch:foreign:owner")),
        "expected execute() to inspect captured inode instead of swapped path, got: {err:?}"
    );

    // Restore original directory at `dir.0` so TempDir drops cleanly.
    std::fs::remove_dir_all(&dir.0).unwrap();
    std::fs::rename(&moved, &dir.0).unwrap();
    // Converse: swapped path carries a foreign binding while the captured inode
    // stays bound to `expected_owner`; no-op execute succeeds on the locked inode.
    std::fs::write(
        dir.0.join(GRAPH_BINDING_MARKER),
        format!("hawdb search projection graph binding v1\nowner {expected_owner}\n"),
    )
    .unwrap();
    let plan2 = preflight_startup_storage_migration(
        &dir.0,
        SearchOutOfCoreConfig::default(),
        crate::SearchAnalyzerLexicon::default(),
        crate::SearchLexicalSourcePolicy::default(),
        &migrate_opts,
        StartupMigrationOwnership::from_database_lease(&graph_lease).unwrap(),
    )
    .unwrap();
    assert!(!plan2.needs_rewrite());
    std::fs::rename(&dir.0, &moved).unwrap();
    std::fs::create_dir(&dir.0).unwrap();
    std::fs::write(
        dir.0.join(GRAPH_BINDING_MARKER),
        "hawdb search projection graph binding v1\nowner branch:decoy:path\n",
    )
    .unwrap();
    let (reopened, report) = plan2.execute().unwrap();
    assert!(!report.migrated);
    drop(reopened);
    std::fs::remove_dir_all(&dir.0).unwrap();
    std::fs::rename(&moved, &dir.0).unwrap();
}

#[test]
#[cfg(feature = "full-text-search")]
fn analyzer_language_v11_requires_authorized_reindex() {
    let dir = TempDir::new("language-v11-reindex");
    let current = crate::SearchAnalyzerLexicon::default()
        .with_analyzer_language(crate::SearchLanguage::English);
    let mut legacy = current.clone();
    legacy.legacy_language = true;
    assert_ne!(
        lexical_analyzer_digest(&legacy),
        lexical_analyzer_digest(&current)
    );
    let mut writer = SearchOutOfCoreGenerationWriter::create(
        &dir.0,
        SearchOutOfCoreGenerationBuildOptions {
            analyzer_lexicon: legacy,
            source_graph_commit_epoch: Some(10),
            ..Default::default()
        },
    )
    .unwrap()
    .with_storage_format(SearchOutOfCoreStorageFormat::Compatible);
    writer
        .push(SearchDocument {
            id: "kept".into(),
            title: "running".into(),
            content: "invoices".into(),
            embedding: None,
            metadata: Default::default(),
        })
        .unwrap();
    writer.finish().unwrap();
    // Reproduce the pre-unification selector over real v5 postings.
    let path = dir.0.join(OUT_OF_CORE_MANIFEST_FILE);
    let mut body = SearchOutOfCoreManifestBody::decode(&std::fs::read(&path).unwrap()).unwrap();
    body.min_reader_version = 11;
    body.format_version = 11;
    let checksum = checksum_bytes(&serde_json::to_vec(&body).unwrap());
    let original = serde_json::to_vec(&SearchOutOfCoreManifestEnvelope { body, checksum }).unwrap();
    std::fs::write(&path, &original).unwrap();
    assert!(matches!(
        SearchOutOfCoreReader::open_with_config_and_analyzer(
            &dir.0,
            SearchOutOfCoreConfig::default(),
            current
        ),
        Err(HawDBError::Semantic(_))
    ));
    let mut options =
        SearchStorageMigrationOptions::new(SearchOutOfCoreStorageFormat::Compatible, false);
    assert!(open_migrated(&dir.0, &options)
        .unwrap_err()
        .to_string()
        .contains("authorize_one_way_upgrade"));
    assert_eq!(std::fs::read(&path).unwrap(), original);
    options.authorize_one_way_upgrade = true;
    inject_fail_before_publish(true);
    assert!(open_migrated(&dir.0, &options).is_err());
    assert_eq!(std::fs::read(&path).unwrap(), original);
    let (reader, report) = open_migrated(&dir.0, &options).unwrap();
    assert!(report.migrated);
    assert_eq!(report.new_min_reader_version, 12);
    let hits = reader
        .search_hits(
            "invoice",
            None,
            SearchMode::Text,
            query_options(10, BTreeMap::new()),
            SearchOutOfCoreExecutionContext::default(),
            SearchHitHydration::Metadata,
        )
        .unwrap();
    assert_eq!(hits.result.hits[0].id, "kept");
    drop(reader);
    assert!(!open_migrated(&dir.0, &options).unwrap().1.migrated);
}

#[test]
fn cjk_language_v14_migration_and_guards() {
    use crate::{SearchAnalyzerLexicon, SearchLanguage, SearchLexicalAnalyzerMode};

    let dir = TempDir::new("v3-to-v14-cjk");
    let docs = vec![
        SearchDocument {
            id: "doc:ja".into(),
            title: "ｻｰﾊﾞｰ か\u{3099}っこう".into(),
            content: "検索".into(),
            embedding: None,
            metadata: BTreeMap::from([("kind".into(), "memory".into())]),
        },
        SearchDocument {
            id: "doc:ko".into(),
            title: "한국어를".into(),
            content: "집에서".into(),
            embedding: None,
            metadata: BTreeMap::from([("kind".into(), "memory".into())]),
        },
        SearchDocument {
            id: "doc:zh".into(),
            title: "資料庫 廣東話".into(),
            content: "講嘢".into(),
            embedding: None,
            metadata: BTreeMap::from([("kind".into(), "memory".into())]),
        },
    ];
    build_projection(
        &dir.0,
        &docs,
        SearchOutOfCoreStorageFormat::Compatible,
        None,
    );
    {
        let base = SearchOutOfCoreReader::open(&dir.0).unwrap();
        let mut mutator = SearchOutOfCoreGenerationWriter::prepare_streamed_delta(
            &base,
            SearchOutOfCoreGenerationBuildOptions::default(),
        )
        .unwrap();
        upsert_document(
            &mut mutator,
            SearchDocument {
                id: "doc:zh2".into(),
                title: "繁體資料".into(),
                content: "Added in v3 mutation".into(),
                embedding: None,
                metadata: BTreeMap::from([("kind".into(), "memory".into())]),
            },
        )
        .unwrap();
        mutator.finish().unwrap();
    }

    let v3_selector = std::fs::read(dir.0.join(OUT_OF_CORE_MANIFEST_FILE)).unwrap();

    // 1. Unauthorized v3 -> v14 Chinese migration fails closed.
    let unauth_zh =
        SearchStorageMigrationOptions::new(SearchOutOfCoreStorageFormat::Compatible, false)
            .with_analyzer_language(SearchLanguage::Chinese);
    assert!(open_migrated(&dir.0, &unauth_zh)
        .unwrap_err()
        .to_string()
        .contains("authorize_one_way_upgrade"));
    assert_eq!(
        std::fs::read(dir.0.join(OUT_OF_CORE_MANIFEST_FILE)).unwrap(),
        v3_selector
    );

    // 2. Pre-publish failure leaves v3 intact; retry succeeds and stamps v14.
    let auth_zh =
        SearchStorageMigrationOptions::new(SearchOutOfCoreStorageFormat::Compatible, true)
            .with_analyzer_language(SearchLanguage::Chinese);
    inject_fail_before_publish(true);
    assert!(open_migrated(&dir.0, &auth_zh)
        .unwrap_err()
        .to_string()
        .contains("injected migration"));
    assert_eq!(
        std::fs::read(dir.0.join(OUT_OF_CORE_MANIFEST_FILE)).unwrap(),
        v3_selector
    );

    let (zh_reader, zh_report) = open_migrated(&dir.0, &auth_zh).unwrap();
    assert!(zh_report.migrated);
    assert_eq!(
        zh_report.new_min_reader_version,
        manifest_version::CJK_LANGUAGE_ANALYZER_VERSION
    );
    assert_eq!(
        zh_reader.lexical_analyzer_mode(),
        SearchLexicalAnalyzerMode::UnicodeFold
    );
    assert_eq!(zh_reader.analyzer_language(), Some(SearchLanguage::Chinese));
    let v14_selector = std::fs::read(dir.0.join(OUT_OF_CORE_MANIFEST_FILE)).unwrap();
    assert_eq!(
        SearchOutOfCoreManifestBody::decode_for_reader_version(
            &v14_selector,
            None,
            manifest_version::COMPOUND_SPLITTING_VERSION,
        )
        .unwrap_err(),
        HawDBError::UnsupportedStorageFormat(StorageFormatError::UnsupportedVersion {
            format: hawdb_core::SEARCH_PROJECTION_MANIFEST_FORMAT,
            found: manifest_version::CJK_LANGUAGE_ANALYZER_VERSION,
            supported: manifest_version::COMPOUND_SPLITTING_VERSION,
        })
    );
    #[cfg(feature = "full-text-search")]
    {
        let hits = zh_reader
            .search_hits(
                "资料库",
                None,
                SearchMode::Text,
                query_options(10, BTreeMap::new()),
                SearchOutOfCoreExecutionContext::default(),
                SearchHitHydration::Metadata,
            )
            .unwrap();
        assert_eq!(hits.result.hits[0].id, "doc:zh");
    }
    drop(zh_reader);

    // 3. Lateral v14 Chinese -> v14 Korean switch succeeds without one-way flag.
    let switch_ko =
        SearchStorageMigrationOptions::new(SearchOutOfCoreStorageFormat::Compatible, false)
            .with_analyzer_language(SearchLanguage::Korean);
    let (ko_reader, ko_report) = open_migrated(&dir.0, &switch_ko).unwrap();
    assert!(ko_report.migrated);
    assert_eq!(
        ko_report.new_min_reader_version,
        manifest_version::CJK_LANGUAGE_ANALYZER_VERSION
    );
    assert_eq!(ko_reader.analyzer_language(), Some(SearchLanguage::Korean));
    #[cfg(feature = "full-text-search")]
    {
        let hits = ko_reader
            .search_hits(
                "한국어",
                None,
                SearchMode::Text,
                query_options(10, BTreeMap::new()),
                SearchOutOfCoreExecutionContext::default(),
                SearchHitHydration::Metadata,
            )
            .unwrap();
        assert_eq!(hits.result.hits[0].id, "doc:ko");
    }
    drop(ko_reader);

    // 4. Upgrading v12 German -> v14 Japanese requires authorize_one_way_upgrade.
    let de_dir = TempDir::new("v12-de-to-v14-ja");
    let mut de_writer = SearchOutOfCoreGenerationWriter::create(
        &de_dir.0,
        SearchOutOfCoreGenerationBuildOptions {
            analyzer_lexicon: SearchAnalyzerLexicon::default()
                .with_analyzer_language(SearchLanguage::German),
            source_graph_commit_epoch: Some(1),
            ..Default::default()
        },
    )
    .unwrap()
    .with_storage_format(SearchOutOfCoreStorageFormat::Compatible);
    for doc in &docs {
        de_writer.push(doc.clone()).unwrap();
    }
    de_writer.finish().unwrap();
    let unauth_ja =
        SearchStorageMigrationOptions::new(SearchOutOfCoreStorageFormat::Compatible, false)
            .with_analyzer_language(SearchLanguage::Japanese);
    assert!(open_migrated(&de_dir.0, &unauth_ja)
        .unwrap_err()
        .to_string()
        .contains("authorize_one_way_upgrade"));
    let auth_ja =
        SearchStorageMigrationOptions::new(SearchOutOfCoreStorageFormat::Compatible, true)
            .with_analyzer_language(SearchLanguage::Japanese);
    let (ja_reader, ja_report) = open_migrated(&de_dir.0, &auth_ja).unwrap();
    assert!(ja_report.migrated);
    assert_eq!(
        ja_report.new_min_reader_version,
        manifest_version::CJK_LANGUAGE_ANALYZER_VERSION
    );
    assert_eq!(
        ja_reader.analyzer_language(),
        Some(SearchLanguage::Japanese)
    );
    drop(ja_reader);

    // 5. Migrating German+compound (v13) laterally to Chinese (v14) fails closed.
    let dc_dir = TempDir::new("v13-compound-to-zh");
    let mut dc_writer = SearchOutOfCoreGenerationWriter::create(
        &dc_dir.0,
        SearchOutOfCoreGenerationBuildOptions {
            analyzer_lexicon: SearchAnalyzerLexicon::default()
                .with_analyzer_language(SearchLanguage::German)
                .with_compound_splitting(true),
            source_graph_commit_epoch: Some(1),
            ..Default::default()
        },
    )
    .unwrap()
    .with_storage_format(SearchOutOfCoreStorageFormat::Compatible);
    dc_writer.push(docs[0].clone()).unwrap();
    dc_writer.finish().unwrap();
    let dc_to_zh =
        SearchStorageMigrationOptions::new(SearchOutOfCoreStorageFormat::Compatible, true)
            .with_analyzer_language(SearchLanguage::Chinese);
    assert!(matches!(
        open_migrated(&dc_dir.0, &dc_to_zh),
        Err(HawDBError::Semantic(_))
    ));
}

#[test]
fn korean_jeju_bidirectional_projection_ranking_and_reopen() {
    use crate::{SearchAnalyzerLexicon, SearchLanguage};

    let dir = TempDir::new("korean-jeju-v14");
    let docs = vec![
        SearchDocument {
            id: "doc:jeju".into(),
            title: "제주".into(),
            content: String::new(),
            embedding: None,
            metadata: BTreeMap::from([("kind".into(), "place".into())]),
        },
        SearchDocument {
            id: "doc:jejudo".into(),
            title: "제주도".into(),
            content: String::new(),
            embedding: None,
            metadata: BTreeMap::from([("kind".into(), "place".into())]),
        },
        SearchDocument {
            id: "doc:jejudoreul".into(),
            title: "제주도를".into(),
            content: String::new(),
            embedding: None,
            metadata: BTreeMap::from([("kind".into(), "place".into())]),
        },
    ];
    let mut writer = SearchOutOfCoreGenerationWriter::create(
        &dir.0,
        SearchOutOfCoreGenerationBuildOptions {
            analyzer_lexicon: SearchAnalyzerLexicon::default()
                .with_analyzer_language(SearchLanguage::Korean),
            source_graph_commit_epoch: Some(1),
            ..Default::default()
        },
    )
    .unwrap()
    .with_storage_format(SearchOutOfCoreStorageFormat::Compatible);
    for doc in &docs {
        writer.push(doc.clone()).unwrap();
    }
    writer.finish().unwrap();

    #[cfg(feature = "full-text-search")]
    {
        let mut baseline = Vec::new();
        let open_ko =
            SearchStorageMigrationOptions::new(SearchOutOfCoreStorageFormat::Compatible, false)
                .with_analyzer_language(SearchLanguage::Korean);
        for reopen in [false, true] {
            let (reader, report) = open_migrated(&dir.0, &open_ko).unwrap();
            assert!(!report.migrated, "reopen={reopen}");
            assert_eq!(reader.analyzer_language(), Some(SearchLanguage::Korean));
            for (q_idx, query) in ["제주", "제주도", "제주도를"].into_iter().enumerate() {
                let hits = reader
                    .search_hits(
                        query,
                        None,
                        SearchMode::Text,
                        query_options(10, BTreeMap::new()),
                        SearchOutOfCoreExecutionContext::default(),
                        SearchHitHydration::Metadata,
                    )
                    .unwrap();
                let actual: Vec<(String, u64)> = hits
                    .result
                    .hits
                    .iter()
                    .map(|h| (h.id.clone(), h.score.to_bits()))
                    .collect();
                let ids: Vec<&str> = hits.result.hits.iter().map(|h| h.id.as_str()).collect();
                assert_eq!(ids.len(), 3, "reopen={reopen} query={query}");
                let score_of = |target: &str| {
                    hits.result
                        .hits
                        .iter()
                        .find(|h| h.id == target)
                        .unwrap()
                        .score
                };
                // Frozen v14 strips '-도' from bare "제주도", tying it with "제주".
                assert_eq!(
                    score_of("doc:jeju").to_bits(),
                    score_of("doc:jejudo").to_bits(),
                    "reopen={reopen} query={query}"
                );
                if query == "제주도를" {
                    assert_eq!(
                        ids,
                        vec!["doc:jejudoreul", "doc:jeju", "doc:jejudo"],
                        "reopen={reopen} query={query}"
                    );
                } else {
                    assert_eq!(
                        ids,
                        vec!["doc:jeju", "doc:jejudo", "doc:jejudoreul"],
                        "reopen={reopen} query={query}"
                    );
                }
                if !reopen {
                    baseline.push(actual);
                } else {
                    assert_eq!(actual, baseline[q_idx], "reopen mismatch query={query}");
                }
            }
        }
    }
}

#[test]
fn indic_language_v15_migration_and_guards() {
    use crate::{SearchAnalyzerLexicon, SearchLanguage, SearchLexicalAnalyzerMode};

    let dir = TempDir::new("v3-to-v15-indic");
    let docs = vec![
        SearchDocument {
            id: "doc:ml".into(),
            title: "കേരളം അവന\u{0D4D}\u{200D}".into(),
            content: "കൊച്ചി വിഷയങ്ങൾ".into(),
            embedding: None,
            metadata: BTreeMap::from([("kind".into(), "memory".into())]),
        },
        SearchDocument {
            id: "doc:ta".into(),
            title: "தமிழ்நாடு ஶ்ரீ".into(),
            content: "புத்தகங்கள்".into(),
            embedding: None,
            metadata: BTreeMap::from([("kind".into(), "memory".into())]),
        },
    ];
    build_projection(
        &dir.0,
        &docs,
        SearchOutOfCoreStorageFormat::Compatible,
        None,
    );
    {
        let base = SearchOutOfCoreReader::open(&dir.0).unwrap();
        let mut mutator = SearchOutOfCoreGenerationWriter::prepare_streamed_delta(
            &base,
            SearchOutOfCoreGenerationBuildOptions::default(),
        )
        .unwrap();
        upsert_document(
            &mut mutator,
            SearchDocument {
                id: "doc:ml2".into(),
                title: "മലയാളം".into(),
                content: "Added in v3 mutation".into(),
                embedding: None,
                metadata: BTreeMap::from([("kind".into(), "memory".into())]),
            },
        )
        .unwrap();
        mutator.finish().unwrap();
    }

    let v3_selector = std::fs::read(dir.0.join(OUT_OF_CORE_MANIFEST_FILE)).unwrap();

    // 1. Unauthorized v3 -> v15 Malayalam migration fails closed.
    let unauth_ml =
        SearchStorageMigrationOptions::new(SearchOutOfCoreStorageFormat::Compatible, false)
            .with_analyzer_language(SearchLanguage::Malayalam);
    assert!(open_migrated(&dir.0, &unauth_ml)
        .unwrap_err()
        .to_string()
        .contains("authorize_one_way_upgrade"));
    assert_eq!(
        std::fs::read(dir.0.join(OUT_OF_CORE_MANIFEST_FILE)).unwrap(),
        v3_selector
    );

    // 2. Pre-publish failure leaves v3 intact; retry succeeds and stamps v15.
    let auth_ml =
        SearchStorageMigrationOptions::new(SearchOutOfCoreStorageFormat::Compatible, true)
            .with_analyzer_language(SearchLanguage::Malayalam);
    inject_fail_before_publish(true);
    assert!(open_migrated(&dir.0, &auth_ml)
        .unwrap_err()
        .to_string()
        .contains("injected migration"));
    assert_eq!(
        std::fs::read(dir.0.join(OUT_OF_CORE_MANIFEST_FILE)).unwrap(),
        v3_selector
    );

    let (ml_reader, ml_report) = open_migrated(&dir.0, &auth_ml).unwrap();
    assert!(ml_report.migrated);
    assert_eq!(
        ml_report.new_min_reader_version,
        manifest_version::INDIC_LANGUAGE_ANALYZER_VERSION
    );
    assert_eq!(
        ml_reader.lexical_analyzer_mode(),
        SearchLexicalAnalyzerMode::UnicodeFold
    );
    assert_eq!(
        ml_reader.analyzer_language(),
        Some(SearchLanguage::Malayalam)
    );
    let v15_selector = std::fs::read(dir.0.join(OUT_OF_CORE_MANIFEST_FILE)).unwrap();
    assert_eq!(
        SearchOutOfCoreManifestBody::decode_for_reader_version(
            &v15_selector,
            None,
            manifest_version::CJK_LANGUAGE_ANALYZER_VERSION,
        )
        .unwrap_err(),
        HawDBError::UnsupportedStorageFormat(StorageFormatError::UnsupportedVersion {
            format: hawdb_core::SEARCH_PROJECTION_MANIFEST_FORMAT,
            found: manifest_version::INDIC_LANGUAGE_ANALYZER_VERSION,
            supported: manifest_version::CJK_LANGUAGE_ANALYZER_VERSION,
        })
    );
    #[cfg(feature = "full-text-search")]
    {
        let hits = ml_reader
            .search_hits(
                "കേരളത്തിൽ",
                None,
                SearchMode::Text,
                query_options(10, BTreeMap::new()),
                SearchOutOfCoreExecutionContext::default(),
                SearchHitHydration::Metadata,
            )
            .unwrap();
        assert_eq!(hits.result.hits[0].id, "doc:ml");
    }
    drop(ml_reader);

    // 3. Lateral v15 Malayalam -> v15 Tamil switch succeeds without one-way flag.
    let switch_ta =
        SearchStorageMigrationOptions::new(SearchOutOfCoreStorageFormat::Compatible, false)
            .with_analyzer_language(SearchLanguage::Tamil);
    let (ta_reader, ta_report) = open_migrated(&dir.0, &switch_ta).unwrap();
    assert!(ta_report.migrated);
    assert_eq!(
        ta_report.new_min_reader_version,
        manifest_version::INDIC_LANGUAGE_ANALYZER_VERSION
    );
    assert_eq!(ta_reader.analyzer_language(), Some(SearchLanguage::Tamil));
    #[cfg(feature = "full-text-search")]
    {
        let hits = ta_reader
            .search_hits(
                "தமிழ்நாட்டில்",
                None,
                SearchMode::Text,
                query_options(10, BTreeMap::new()),
                SearchOutOfCoreExecutionContext::default(),
                SearchHitHydration::Metadata,
            )
            .unwrap();
        assert_eq!(hits.result.hits[0].id, "doc:ta");
    }
    drop(ta_reader);

    // 4. Upgrading v14 Chinese -> v15 Tamil requires authorize_one_way_upgrade.
    let zh_dir = TempDir::new("v14-zh-to-v15-ta");
    let mut zh_writer = SearchOutOfCoreGenerationWriter::create(
        &zh_dir.0,
        SearchOutOfCoreGenerationBuildOptions {
            analyzer_lexicon: SearchAnalyzerLexicon::default()
                .with_analyzer_language(SearchLanguage::Chinese),
            source_graph_commit_epoch: Some(1),
            ..Default::default()
        },
    )
    .unwrap()
    .with_storage_format(SearchOutOfCoreStorageFormat::Compatible);
    for doc in &docs {
        zh_writer.push(doc.clone()).unwrap();
    }
    zh_writer.finish().unwrap();
    let unauth_ta =
        SearchStorageMigrationOptions::new(SearchOutOfCoreStorageFormat::Compatible, false)
            .with_analyzer_language(SearchLanguage::Tamil);
    assert!(open_migrated(&zh_dir.0, &unauth_ta)
        .unwrap_err()
        .to_string()
        .contains("authorize_one_way_upgrade"));
    let auth_ta =
        SearchStorageMigrationOptions::new(SearchOutOfCoreStorageFormat::Compatible, true)
            .with_analyzer_language(SearchLanguage::Tamil);
    let (ta2_reader, ta2_report) = open_migrated(&zh_dir.0, &auth_ta).unwrap();
    assert!(ta2_report.migrated);
    assert_eq!(
        ta2_report.new_min_reader_version,
        manifest_version::INDIC_LANGUAGE_ANALYZER_VERSION
    );
    assert_eq!(ta2_reader.analyzer_language(), Some(SearchLanguage::Tamil));
    drop(ta2_reader);

    // 5. Migrating German+compound (v13) laterally to Malayalam (v15) fails closed.
    let dc_dir = TempDir::new("v13-compound-to-ml");
    let mut dc_writer = SearchOutOfCoreGenerationWriter::create(
        &dc_dir.0,
        SearchOutOfCoreGenerationBuildOptions {
            analyzer_lexicon: SearchAnalyzerLexicon::default()
                .with_analyzer_language(SearchLanguage::German)
                .with_compound_splitting(true),
            source_graph_commit_epoch: Some(1),
            ..Default::default()
        },
    )
    .unwrap()
    .with_storage_format(SearchOutOfCoreStorageFormat::Compatible);
    dc_writer.push(docs[0].clone()).unwrap();
    dc_writer.finish().unwrap();
    let dc_to_ml =
        SearchStorageMigrationOptions::new(SearchOutOfCoreStorageFormat::Compatible, true)
            .with_analyzer_language(SearchLanguage::Malayalam);
    assert!(matches!(
        open_migrated(&dc_dir.0, &dc_to_ml),
        Err(HawDBError::Semantic(_))
    ));
}

#[test]
fn hindi_language_v16_migration_and_guards() {
    use crate::{SearchAnalyzerLexicon, SearchLanguage};

    let dir = TempDir::new("v3-to-v16-hindi");
    let docs = vec![
        SearchDocument {
            id: "doc:hi".into(),
            title: "किताबें फ़ाइल".into(),
            content: "चाँद डॉक्टरों विद्यार्थी".into(),
            embedding: None,
            metadata: BTreeMap::from([("kind".into(), "memory".into())]),
        },
        SearchDocument {
            id: "doc:ta".into(),
            title: "தமிழ்நாடு ஶ்ரீ".into(),
            content: "புத்தகங்கள்".into(),
            embedding: None,
            metadata: BTreeMap::from([("kind".into(), "memory".into())]),
        },
    ];
    build_projection(
        &dir.0,
        &docs,
        SearchOutOfCoreStorageFormat::Compatible,
        None,
    );
    let v3_selector = std::fs::read(dir.0.join(OUT_OF_CORE_MANIFEST_FILE)).unwrap();

    // 1. Unauthorized v3 -> v16 Hindi migration fails closed.
    let unauth_hi =
        SearchStorageMigrationOptions::new(SearchOutOfCoreStorageFormat::Compatible, false)
            .with_analyzer_language(SearchLanguage::Hindi);
    assert!(open_migrated(&dir.0, &unauth_hi)
        .unwrap_err()
        .to_string()
        .contains("authorize_one_way_upgrade"));
    assert_eq!(
        std::fs::read(dir.0.join(OUT_OF_CORE_MANIFEST_FILE)).unwrap(),
        v3_selector
    );

    // 2. Pre-publish failure leaves v3 intact; retry succeeds and stamps v16.
    let auth_hi =
        SearchStorageMigrationOptions::new(SearchOutOfCoreStorageFormat::Compatible, true)
            .with_analyzer_language(SearchLanguage::Hindi);
    inject_fail_before_publish(true);
    assert!(open_migrated(&dir.0, &auth_hi)
        .unwrap_err()
        .to_string()
        .contains("injected migration"));
    assert_eq!(
        std::fs::read(dir.0.join(OUT_OF_CORE_MANIFEST_FILE)).unwrap(),
        v3_selector
    );

    let (hi_reader, hi_report) = open_migrated(&dir.0, &auth_hi).unwrap();
    assert!(hi_report.migrated);
    assert_eq!(
        hi_report.new_min_reader_version,
        manifest_version::HINDI_LANGUAGE_ANALYZER_VERSION
    );
    assert_eq!(hi_reader.analyzer_language(), Some(SearchLanguage::Hindi));
    let v16_selector = std::fs::read(dir.0.join(OUT_OF_CORE_MANIFEST_FILE)).unwrap();
    assert_eq!(
        SearchOutOfCoreManifestBody::decode_for_reader_version(
            &v16_selector,
            None,
            manifest_version::INDIC_LANGUAGE_ANALYZER_VERSION,
        )
        .unwrap_err(),
        HawDBError::UnsupportedStorageFormat(StorageFormatError::UnsupportedVersion {
            format: hawdb_core::SEARCH_PROJECTION_MANIFEST_FORMAT,
            found: manifest_version::HINDI_LANGUAGE_ANALYZER_VERSION,
            supported: manifest_version::INDIC_LANGUAGE_ANALYZER_VERSION,
        })
    );
    #[cfg(feature = "full-text-search")]
    {
        for query in ["किताब", "फाइल", "चांद", "विद्यार्थियों"]
        {
            let hits = hi_reader
                .search_hits(
                    query,
                    None,
                    SearchMode::Text,
                    query_options(10, BTreeMap::new()),
                    SearchOutOfCoreExecutionContext::default(),
                    SearchHitHydration::Metadata,
                )
                .unwrap();
            assert_eq!(hits.result.hits[0].id, "doc:hi", "query={query}");
        }
    }
    drop(hi_reader);

    // 3. Reopening v16 Hindi with the same options is an idempotent no-op.
    let (hi_again, again_report) = open_migrated(&dir.0, &auth_hi).unwrap();
    assert!(!again_report.migrated);
    assert_eq!(hi_again.analyzer_language(), Some(SearchLanguage::Hindi));
    drop(hi_again);

    // 4. Upgrading v15 Tamil -> v16 Hindi requires authorize_one_way_upgrade.
    let ta_dir = TempDir::new("v15-ta-to-v16-hi");
    let mut ta_writer = SearchOutOfCoreGenerationWriter::create(
        &ta_dir.0,
        SearchOutOfCoreGenerationBuildOptions {
            analyzer_lexicon: SearchAnalyzerLexicon::default()
                .with_analyzer_language(SearchLanguage::Tamil),
            source_graph_commit_epoch: Some(1),
            ..Default::default()
        },
    )
    .unwrap()
    .with_storage_format(SearchOutOfCoreStorageFormat::Compatible);
    for doc in &docs {
        ta_writer.push(doc.clone()).unwrap();
    }
    ta_writer.finish().unwrap();
    assert!(open_migrated(&ta_dir.0, &unauth_hi)
        .unwrap_err()
        .to_string()
        .contains("authorize_one_way_upgrade"));
    let (hi2_reader, hi2_report) = open_migrated(&ta_dir.0, &auth_hi).unwrap();
    assert!(hi2_report.migrated);
    assert_eq!(
        hi2_report.new_min_reader_version,
        manifest_version::HINDI_LANGUAGE_ANALYZER_VERSION
    );
    assert_eq!(hi2_reader.analyzer_language(), Some(SearchLanguage::Hindi));
    drop(hi2_reader);

    // 5. Migrating German+compound (v13) to Hindi (v16) fails closed.
    let dc_dir = TempDir::new("v13-compound-to-hi");
    let mut dc_writer = SearchOutOfCoreGenerationWriter::create(
        &dc_dir.0,
        SearchOutOfCoreGenerationBuildOptions {
            analyzer_lexicon: SearchAnalyzerLexicon::default()
                .with_analyzer_language(SearchLanguage::German)
                .with_compound_splitting(true),
            source_graph_commit_epoch: Some(1),
            ..Default::default()
        },
    )
    .unwrap()
    .with_storage_format(SearchOutOfCoreStorageFormat::Compatible);
    dc_writer.push(docs[0].clone()).unwrap();
    dc_writer.finish().unwrap();
    assert!(matches!(
        open_migrated(&dc_dir.0, &auth_hi),
        Err(HawDBError::Semantic(_))
    ));
}
