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

use super::*;
use crate::lexical_projection::{
    LexicalMiniDelta, LexicalProjectionConfig, LexicalProjectionWriter, MANIFEST_FILE,
};
use crate::{SearchAnalyzerLexicon, SearchDocument};
use std::collections::BTreeMap;
use std::fs;
use std::num::NonZeroU64;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};

static SEQ: AtomicU64 = AtomicU64::new(0);

fn projection_root(name: &str) -> PathBuf {
    std::env::temp_dir().join(format!(
        "hawdb-{name}-{}-{}",
        std::process::id(),
        SEQ.fetch_add(1, Ordering::Relaxed)
    ))
}

fn document(id: &str, title: &str, content: &str) -> SearchDocument {
    SearchDocument {
        id: id.to_owned(),
        title: title.to_owned(),
        content: content.to_owned(),
        embedding: None,
        metadata: BTreeMap::new(),
    }
}

fn build_many_block_manifest(root: &Path) -> (Vec<u8>, LexicalProjectionConfig) {
    let _ = fs::remove_dir_all(root);
    fs::create_dir_all(root).unwrap();
    let analyzer = SearchAnalyzerLexicon::default();
    let config = LexicalProjectionConfig {
        target_block_bytes: NonZeroU64::new(256).unwrap(),
        max_block_bytes: NonZeroU64::new(8192).unwrap(),
        ..LexicalProjectionConfig::default()
    };
    let documents = (0..512u32)
        .map(|index| {
            let mut content = format!("uniq{index:04} ");
            if index % 2 == 0 {
                content.push_str("sharedterm ");
            }
            if index % 32 == 0 {
                content.push_str("rareterm ");
            }
            document(&format!("doc-{index:04}"), "title", &content)
        })
        .collect::<Vec<_>>();
    LexicalProjectionWriter::new(config)
        .write(root, 1, Some(7), 11, 13, documents.iter(), &analyzer)
        .unwrap();
    let bytes = fs::read(root.join(MANIFEST_FILE)).unwrap();
    (bytes, config)
}

#[test]
fn paged_directory_matches_inline_scores_and_bounds_anchors() {
    let root = projection_root("posting-dir-parity");
    let (bytes, config) = build_many_block_manifest(&root);
    let inline =
        LexicalProjectionReader::load_manifest_bytes(&root, &bytes, Some(7), 11, 13, config)
            .unwrap()
            .unwrap();
    let paged = LexicalProjectionReader::load(&root, Some(7), 11, 13, config)
        .unwrap()
        .unwrap();

    assert!(!inline.posting_directory.is_paged());
    assert!(paged.posting_directory.is_paged());
    assert!(paged.posting_directory.anchor_count() <= MAX_POSTING_DIR_ANCHORS);
    let total_postings = paged
        .posting_directory
        .posting_block_count(&paged.manifest.blocks);
    assert!(total_postings > MAX_RESIDENT_POSTING_BLOCKS);
    assert!(
        paged.retained_capacity_bytes() < inline.retained_capacity_bytes(),
        "paged={} inline={}",
        paged.retained_capacity_bytes(),
        inline.retained_capacity_bytes()
    );
    assert_eq!(paged.all_blocks_for_test(), inline.manifest.blocks);
    assert_eq!(paged.document_id_bounds(), inline.document_id_bounds());

    // Multi-term, spanning-bucket, boundary-key, and absent-term queries.
    let all_blocks = paged.all_blocks_for_test();
    let mut queries = vec![
        BTreeSet::from(["sharedterm".to_owned()]),
        BTreeSet::from(["rareterm".to_owned(), "sharedterm".to_owned()]),
        BTreeSet::from([
            "uniq0001".to_owned(),
            "uniq0255".to_owned(),
            "uniq0511".to_owned(),
        ]),
        BTreeSet::from(["absentterm".to_owned()]),
        BTreeSet::from(["uniq0000".to_owned(), "zzzabsent".to_owned()]),
    ];
    if let PostingBlockDirectory::Paged(ref dir) = paged.posting_directory {
        for anchor in dir.anchors.iter().step_by(16) {
            queries.push(BTreeSet::from([anchor.min_key.to_string()]));
            queries.push(BTreeSet::from([anchor.max_key.to_string()]));
        }
    }
    assert!(all_blocks.len() > MAX_RESIDENT_POSTING_BLOCKS);
    for terms in &queries {
        let inline_stats = inline
            .query_statistics(terms, config.max_term_bytes)
            .unwrap();
        let paged_stats = paged
            .query_statistics(terms, config.max_term_bytes)
            .unwrap();
        assert_eq!(inline_stats, paged_stats, "{terms:?}");

        let inline_score = inline
            .score(terms, &LexicalMiniDelta::default(), Some(10), |_| Ok(true))
            .unwrap();
        let paged_score = paged
            .score(terms, &LexicalMiniDelta::default(), Some(10), |_| Ok(true))
            .unwrap();
        assert_eq!(inline_score.scores, paged_score.scores, "{terms:?}");
        assert_eq!(
            inline_score.matching_document_count, paged_score.matching_document_count,
            "{terms:?}"
        );
    }

    drop(inline);
    drop(paged);
    fs::remove_dir_all(root).unwrap();
}

#[test]
fn paged_directory_detects_manifest_corruption_fail_closed() {
    let root = projection_root("posting-dir-corrupt");
    let (_, config) = build_many_block_manifest(&root);
    let paged = LexicalProjectionReader::load(&root, Some(7), 11, 13, config)
        .unwrap()
        .unwrap();
    assert!(paged.posting_directory.is_paged());
    let (target_offset, target_term) = match &paged.posting_directory {
        PostingBlockDirectory::Paged(dir) => {
            let anchor = &dir.anchors[dir.anchors.len() / 2];
            (anchor.byte_start as usize, anchor.min_key.to_string())
        }
        PostingBlockDirectory::Inline { .. } => panic!("expected paged directory"),
    };

    let manifest_path = root.join(MANIFEST_FILE);
    let mut corrupted = fs::read(&manifest_path).unwrap();
    // Flip a byte inside the bucket payload without changing file length.
    let flip = target_offset + 10;
    corrupted[flip] = if corrupted[flip] == b'0' { b'1' } else { b'0' };
    fs::write(&manifest_path, &corrupted).unwrap();

    let err = paged
        .query_statistics(&BTreeSet::from([target_term]), config.max_term_bytes)
        .unwrap_err();
    assert!(
        matches!(err, HawDBError::Storage(ref msg) if msg.contains("checksum mismatch")),
        "{err:?}"
    );
    drop(paged);
    fs::remove_dir_all(root).unwrap();
}

#[test]
fn paged_directory_survives_manifest_unlink_for_path_and_evicted_pooled_sources() {
    use hawdb_storage::file_io::ReadOnlyFilePool;

    // 1. Path source: open reader, unlink manifest, queries continue succeeding.
    let path_root = projection_root("posting-dir-unlink-path");
    let (bytes, config) = build_many_block_manifest(&path_root);
    let inline =
        LexicalProjectionReader::load_manifest_bytes(&path_root, &bytes, Some(7), 11, 13, config)
            .unwrap()
            .unwrap();
    let paged = LexicalProjectionReader::load(&path_root, Some(7), 11, 13, config)
        .unwrap()
        .unwrap();
    assert!(paged.posting_directory.is_paged());
    fs::remove_file(path_root.join(MANIFEST_FILE)).unwrap();
    assert!(!path_root.join(MANIFEST_FILE).exists());
    let terms = BTreeSet::from(["rareterm".to_owned(), "sharedterm".to_owned()]);
    assert_eq!(
        paged
            .query_statistics(&terms, config.max_term_bytes)
            .unwrap(),
        inline
            .query_statistics(&terms, config.max_term_bytes)
            .unwrap()
    );
    assert_eq!(
        paged
            .score(&terms, &LexicalMiniDelta::default(), Some(10), |_| Ok(true))
            .unwrap()
            .scores,
        inline
            .score(&terms, &LexicalMiniDelta::default(), Some(10), |_| Ok(true))
            .unwrap()
            .scores
    );
    drop(inline);
    drop(paged);
    fs::remove_dir_all(path_root).unwrap();

    // 2. Pooled source: open with tight FD pool, unlink manifest, force eviction,
    //    then verify queries still read from the preserved unlinked handle.
    let pool_root = projection_root("posting-dir-unlink-pool");
    let (bytes, config) = build_many_block_manifest(&pool_root);
    let manifest_path = pool_root.join(MANIFEST_FILE);
    let pool = ReadOnlyFilePool::new(1);
    let source = ManifestDirectorySource::Pooled {
        path: &manifest_path,
        len: bytes.len() as u64,
        fd_pool: pool.clone(),
        pin_factory: None,
    };
    let inline =
        LexicalProjectionReader::load_manifest_bytes(&pool_root, &bytes, Some(7), 11, 13, config)
            .unwrap()
            .unwrap();
    let paged = LexicalProjectionReader::load_manifest_bytes_with_source(
        &pool_root,
        &bytes,
        Some(7),
        11,
        13,
        config,
        Some((&pool, None)),
        true,
        Some(source),
    )
    .unwrap()
    .unwrap();
    assert!(paged.posting_directory.is_paged());

    // Force pool eviction while manifest is still live, and also after unlink.
    let filler_path = pool_root.join("filler.bin");
    fs::write(&filler_path, b"evict").unwrap();
    fs::remove_file(&manifest_path).unwrap();
    assert!(!manifest_path.exists());
    let _evictor = File::open_pooled_read_only(&pool, &filler_path, 5).unwrap();
    assert_eq!(
        paged
            .query_statistics(&terms, config.max_term_bytes)
            .unwrap(),
        inline
            .query_statistics(&terms, config.max_term_bytes)
            .unwrap()
    );
    assert_eq!(
        paged
            .score(&terms, &LexicalMiniDelta::default(), Some(10), |_| Ok(true))
            .unwrap()
            .scores,
        inline
            .score(&terms, &LexicalMiniDelta::default(), Some(10), |_| Ok(true))
            .unwrap()
            .scores
    );
    drop(_evictor);
    drop(inline);
    drop(paged);
    fs::remove_dir_all(pool_root).unwrap();
}

#[test]
fn paged_directory_accounts_bucket_read_and_decoded_blocks_in_query_context() {
    use hawdb_core::RuntimeTaskContext;
    use hawdb_executor::{QueryMemoryClass, QueryMemoryLedger};
    use std::num::NonZeroUsize;

    let root = projection_root("posting-dir-memory-acct");
    let (_, config) = build_many_block_manifest(&root);
    let paged = LexicalProjectionReader::load(&root, Some(7), 11, 13, config)
        .unwrap()
        .unwrap();
    assert!(paged.posting_directory.is_paged());
    let (target_term, bucket_bytes) = match &paged.posting_directory {
        PostingBlockDirectory::Paged(dir) => {
            let anchor = &dir.anchors[dir.anchors.len() / 2];
            (
                anchor.min_key.to_string(),
                (anchor.byte_end - anchor.byte_start) as usize,
            )
        }
        PostingBlockDirectory::Inline { .. } => panic!("expected paged directory"),
    };
    let terms = BTreeSet::from([target_term]);
    let task = RuntimeTaskContext::default();

    // Budget smaller than a single bucket read buffer fails closed.
    let tiny = NonZeroUsize::new((bucket_bytes / 2).max(1)).unwrap();
    let tiny_ledger = QueryMemoryLedger::new(tiny);
    let tiny_account = tiny_ledger.account(QueryMemoryClass::ExternalRead, "posting dir", tiny);
    let tiny_ctx = QueryContext {
        memory: &tiny_account,
        task: &task,
        execution: None,
        io_scope: None,
    };
    let err = paged
        .resolve_posting_blocks(&terms, Some(tiny_ctx))
        .err()
        .expect("tiny budget must refuse bucket read");
    assert!(
        matches!(err, HawDBError::ResourceBudgetExceeded(_)),
        "{err:?}"
    );
    assert_eq!(tiny_ledger.snapshot().used_bytes, 0);

    // Sufficient budget charges decoded blocks while held and releases all on drop.
    let ample = NonZeroUsize::new(1024 * 1024).unwrap();
    let ample_ledger = QueryMemoryLedger::new(ample);
    let ample_account = ample_ledger.account(QueryMemoryClass::ExternalRead, "posting dir", ample);
    let ample_ctx = QueryContext {
        memory: &ample_account,
        task: &task,
        execution: None,
        io_scope: None,
    };
    let resolved = paged
        .resolve_posting_blocks(&terms, Some(ample_ctx))
        .unwrap();
    assert!(ample_ledger.snapshot().used_bytes > 0);
    drop(resolved);
    assert_eq!(ample_ledger.snapshot().used_bytes, 0);

    drop(paged);
    fs::remove_dir_all(root).unwrap();
}

#[test]
fn scan_manifest_block_spans_handles_whitespace_escaped_keys_and_compact_arrays() {
    let raw = br#"{ "body": { "blocks": [ { "min_key": "a\"b\\c", "max_key": "d}e" }, [0, "Postings", "x", "y", 24, 1, 0, 1, 0] ] }, "checksum": 42 }"#;
    let spans = scan_manifest_block_spans(raw).unwrap().unwrap();
    assert_eq!(spans.len(), 2);
    assert_eq!(
        &raw[spans[0].0 as usize..spans[0].1 as usize],
        br#"{ "min_key": "a\"b\\c", "max_key": "d}e" }"#
    );
    assert_eq!(
        &raw[spans[1].0 as usize..spans[1].1 as usize],
        br#"[0, "Postings", "x", "y", 24, 1, 0, 1, 0]"#
    );
}
