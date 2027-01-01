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
use crate::relational::row_page::publication::{
    relational_row_page_dir_blocks_file, RelationalRowPageGenerationRequest,
    RelationalRowPagePublicationPhase,
};
use std::collections::BTreeSet;

fn collect_descriptors(
    reader: &RelationalRowPageRootReader,
    table: &str,
) -> Vec<RelationalRowPageRootDescriptor> {
    let mut out = Vec::new();
    reader
        .visit_table_pages(table, |descriptor| {
            out.push(descriptor.clone());
            Ok(())
        })
        .unwrap();
    out
}

fn multi_page_delta(
    table: &str,
    generation: u64,
    epoch: u64,
    ids: &[u64],
) -> RelationalRowPageTableDelta {
    let schema = crate::relational::row_page::test_row_page_schema(table, 2);
    let digest = crate::relational::index_shadow::relational_schema_digest(&schema).unwrap();
    let pages = ids
        .iter()
        .map(|&id| {
            let start = (id as i64) * 10;
            let mut p = page(id, generation, epoch, start, start + 5);
            p.schema_digest = digest;
            p
        })
        .collect();
    let max_id = ids.iter().copied().max().unwrap_or(0);
    RelationalRowPageTableDelta {
        last_row_id: 0,
        table: table.to_string(),
        schema: Some(schema),
        schema_digest: digest,
        column_count: NonZeroU32::new(2).unwrap(),
        next_page_id: NonZeroU64::new(max_id + 1).unwrap(),
        dirty_pages: pages,
        deleted_page_ids: Vec::new(),
        replaces_base: false,
    }
}

fn table_digest(table: &str) -> Sha256Digest {
    let schema = crate::relational::row_page::test_row_page_schema(table, 2);
    crate::relational::index_shadow::relational_schema_digest(&schema).unwrap()
}

#[test]
fn chunked_dir_lossless_upgrade_from_skrpgm05_reuses_physical_pages() {
    let directory = unique_test_dir("chunked-upgrade");
    let config = RelationalRowPagePublicationConfig::default();

    // Generation 1: legacy flat SKRPGM05 manifest with 40 pages.
    let ids: Vec<u64> = (1..=40).collect();
    RelationalRowPagePublisher::new(config)
        .publish(
            &directory,
            1,
            10,
            None,
            vec![
                multi_page_delta("alpha", 1, 10, &ids),
                multi_page_delta("beta", 1, 10, &[101, 102, 103]),
            ],
        )
        .unwrap();
    let flat = RelationalRowPageRootReader::open_generation(&directory, 1, config).unwrap();
    assert!(flat.manifest().format_version <= 5);
    assert!(flat.dir_block_generations().is_empty());
    let flat_alpha = collect_descriptors(&flat, "alpha");
    let flat_beta = collect_descriptors(&flat, "beta");

    // Generation 2: explicit lossless upgrade to SKRPGM06 with zero dirty pages
    // (no .pages.hawdb rewrite, no .descriptors.hawdb / .keys.hawdb emitted).
    let report = RelationalRowPagePublisher::new(config)
        .with_chunked_directory(true)
        .with_dir_leaf_fanout(4)
        .persist_generation(
            RelationalRowPageGenerationRequest {
                directory: &directory,
                generation: 2,
                source_commit_epoch: 11,
                base: Some(&flat),
                expected_previous_generation: Some(1),
                overflow_root: None,
            },
            Vec::new(),
        )
        .unwrap();
    assert_eq!(report.page_artifact_bytes, 0);
    assert_eq!(report.root_key_bytes, 0);
    assert!(report.root_descriptor_bytes > 0);
    assert!(!directory
        .join(relational_row_page_root_descriptor_file(2))
        .exists());
    assert!(!directory
        .join(relational_row_page_root_key_file(2))
        .exists());
    assert!(directory
        .join(relational_row_page_dir_blocks_file(2))
        .exists());

    let chunked = RelationalRowPageRootReader::open_generation(&directory, 2, config).unwrap();
    assert_eq!(chunked.manifest().format_version, 6);
    assert_eq!(chunked.dir_block_generations(), vec![2]);
    assert_eq!(collect_descriptors(&chunked, "alpha"), flat_alpha);
    assert_eq!(collect_descriptors(&chunked, "beta"), flat_beta);
    for descriptor in &flat_alpha {
        assert_eq!(descriptor.physical_generation, 1);
    }
    chunked.scrub_physical_pages().unwrap();
    // Legacy flat generation remains directly readable unchanged.
    assert_eq!(collect_descriptors(&flat, "alpha"), flat_alpha);
    fs::remove_dir_all(directory).unwrap();
}

#[test]
fn chunked_dir_incremental_update_reuses_unchanged_tables_and_disjoint_subtrees() {
    let directory = unique_test_dir("chunked-incremental");
    let config = RelationalRowPagePublicationConfig::default();
    let ids: Vec<u64> = (1..=64).collect();
    let gen1 = RelationalRowPagePublisher::new(config)
        .with_chunked_directory(true)
        .with_dir_leaf_fanout(4)
        .persist_generation(
            RelationalRowPageGenerationRequest {
                directory: &directory,
                generation: 1,
                source_commit_epoch: 10,
                base: None,
                expected_previous_generation: None,
                overflow_root: None,
            },
            vec![
                multi_page_delta("alpha", 1, 10, &ids),
                multi_page_delta("beta", 1, 10, &[1, 2, 3, 4]),
            ],
        )
        .unwrap();
    let r1 = RelationalRowPageRootReader::open_generation(&directory, 1, config).unwrap();
    let beta_root_1 = r1.table_root("beta").unwrap().dir_root;

    // Update a single page in alpha (page 32, keys 320..=325); beta is untouched.
    let mut updated_page = page(32, 2, 11, 320, 325);
    updated_page.schema_digest = table_digest("alpha");
    let update = RelationalRowPageTableDelta {
        last_row_id: 0,
        table: "alpha".to_string(),
        schema: None,
        schema_digest: table_digest("alpha"),
        column_count: NonZeroU32::new(2).unwrap(),
        next_page_id: NonZeroU64::new(65).unwrap(),
        dirty_pages: vec![updated_page],
        deleted_page_ids: Vec::new(),
        replaces_base: false,
    };
    let gen2 = RelationalRowPagePublisher::new(config)
        .with_dir_leaf_fanout(4)
        .persist_generation(
            RelationalRowPageGenerationRequest {
                directory: &directory,
                generation: 2,
                source_commit_epoch: 11,
                base: Some(&r1),
                expected_previous_generation: Some(1),
                overflow_root: None,
            },
            vec![update],
        )
        .unwrap();
    assert!(
        gen2.root_descriptor_bytes < gen1.root_descriptor_bytes / 2,
        "expected incremental dir write {} << full {}",
        gen2.root_descriptor_bytes,
        gen1.root_descriptor_bytes
    );
    assert_eq!(gen2.reused_pages, 67);
    let r2 = RelationalRowPageRootReader::open_generation(&directory, 2, config).unwrap();
    assert_eq!(r2.manifest().format_version, 6);
    assert_eq!(r2.table_root("beta").unwrap().dir_root, beta_root_1);
    assert_eq!(r2.dir_block_generations(), vec![1, 2]);
    let alpha_descs = collect_descriptors(&r2, "alpha");
    assert_eq!(alpha_descs.len(), 64);
    assert_eq!(
        alpha_descs
            .iter()
            .filter(|d| d.physical_generation == 2)
            .count(),
        1
    );
    assert_eq!(
        alpha_descs
            .iter()
            .filter(|d| d.physical_generation == 1)
            .count(),
        63
    );
    r2.scrub_physical_pages().unwrap();
    // Pinned gen1 reader still sees old page 32 undisturbed.
    let old_32 = r1
        .find_table_page_descriptor("alpha", &RelationalKey(vec![RelationalValue::BigInt(320)]))
        .unwrap()
        .unwrap();
    assert_eq!(old_32.physical_generation, 1);
    let new_32 = r2
        .find_table_page_descriptor("alpha", &RelationalKey(vec![RelationalValue::BigInt(320)]))
        .unwrap()
        .unwrap();
    assert_eq!(new_32.physical_generation, 2);
    assert_eq!(new_32.logical_page_id.get(), 32);
    fs::remove_dir_all(directory).unwrap();
}

#[test]
fn chunked_dir_interrupted_migration_preserves_skrpgm05_root() {
    let config = RelationalRowPagePublicationConfig::default();
    for stop_phase in [
        RelationalRowPagePublicationPhase::CandidatePagesDurable,
        RelationalRowPagePublicationPhase::CandidateRootDurable,
        RelationalRowPagePublicationPhase::CandidateManifestDurable,
    ] {
        let directory = unique_test_dir(&format!("chunked-stop-{stop_phase:?}"));
        RelationalRowPagePublisher::new(config)
            .publish(
                &directory,
                1,
                10,
                None,
                vec![multi_page_delta("documents", 1, 10, &[1, 2, 3, 4, 5])],
            )
            .unwrap();
        let flat = RelationalRowPageRootReader::open_latest(&directory, config)
            .unwrap()
            .unwrap();
        let err = RelationalRowPagePublisher::new(config)
            .with_chunked_directory(true)
            .with_dir_leaf_fanout(2)
            .publish_inner(
                &directory,
                2,
                11,
                Some(1),
                vec![RelationalRowPageTableDelta {
                    last_row_id: 0,
                    table: "documents".to_string(),
                    schema: None,
                    schema_digest: table_digest("documents"),
                    column_count: NonZeroU32::new(2).unwrap(),
                    next_page_id: NonZeroU64::new(7).unwrap(),
                    dirty_pages: vec![page(6, 2, 11, 60, 65)],
                    deleted_page_ids: Vec::new(),
                    replaces_base: false,
                }],
                publisher::PublicationControls {
                    overflow_root: None,
                    stop_after: Some(stop_phase),
                },
            );
        assert!(err.is_err());
        let recovered = RelationalRowPageRootReader::open_latest(&directory, config)
            .unwrap()
            .unwrap();
        assert_eq!(recovered.manifest().generation, 1);
        assert_eq!(
            recovered.manifest().format_version,
            flat.manifest().format_version
        );
        assert_eq!(
            collect_descriptors(&recovered, "documents"),
            collect_descriptors(&flat, "documents")
        );
        fs::remove_dir_all(directory).unwrap();
    }
}

#[test]
fn chunked_dir_deleted_ids_compaction_and_tamper_detection() {
    let directory = unique_test_dir("chunked-compact-tamper");
    let config = RelationalRowPagePublicationConfig::default();
    let ids: Vec<u64> = (1..=16).collect();
    RelationalRowPagePublisher::new(config)
        .with_chunked_directory(true)
        .with_dir_leaf_fanout(4)
        .persist_generation(
            RelationalRowPageGenerationRequest {
                directory: &directory,
                generation: 1,
                source_commit_epoch: 10,
                base: None,
                expected_previous_generation: None,
                overflow_root: None,
            },
            vec![multi_page_delta("documents", 1, 10, &ids)],
        )
        .unwrap();
    let r1 = RelationalRowPageRootReader::open_generation(&directory, 1, config).unwrap();

    // Delete page 4 and insert page 17.
    let delta = RelationalRowPageTableDelta {
        last_row_id: 0,
        table: "documents".to_string(),
        schema: None,
        schema_digest: table_digest("documents"),
        column_count: NonZeroU32::new(2).unwrap(),
        next_page_id: NonZeroU64::new(18).unwrap(),
        dirty_pages: vec![page(17, 2, 11, 170, 175)],
        deleted_page_ids: vec![page_id(4)],
        replaces_base: false,
    };
    RelationalRowPagePublisher::new(config)
        .with_dir_leaf_fanout(4)
        .persist_generation(
            RelationalRowPageGenerationRequest {
                directory: &directory,
                generation: 2,
                source_commit_epoch: 11,
                base: Some(&r1),
                expected_previous_generation: Some(1),
                overflow_root: None,
            },
            vec![delta],
        )
        .unwrap();
    let r2 = RelationalRowPageRootReader::open_generation(&directory, 2, config).unwrap();
    let d2 = collect_descriptors(&r2, "documents");
    assert_eq!(d2.len(), 16);
    assert!(!d2.iter().any(|d| d.logical_page_id.get() == 4));
    assert!(d2.iter().any(|d| d.logical_page_id.get() == 17));
    r2.scrub_physical_pages().unwrap();

    // Force compaction: shrinks dir_generations down to only generation 3.
    RelationalRowPagePublisher::new(config)
        .with_dir_leaf_fanout(4)
        .with_force_compact_dirs(true)
        .persist_generation(
            RelationalRowPageGenerationRequest {
                directory: &directory,
                generation: 3,
                source_commit_epoch: 12,
                base: Some(&r2),
                expected_previous_generation: Some(2),
                overflow_root: None,
            },
            Vec::new(),
        )
        .unwrap();
    let r3 = RelationalRowPageRootReader::open_generation(&directory, 3, config).unwrap();
    assert_eq!(r3.dir_block_generations(), vec![3]);
    assert_eq!(collect_descriptors(&r3, "documents"), d2);
    // Pinned gen1 and gen2 remain readable.
    assert_eq!(collect_descriptors(&r1, "documents").len(), 16);
    assert_eq!(collect_descriptors(&r2, "documents"), d2);

    // Gap / boundary lookup parity check against exact descriptor bounds.
    let mut session = r3.descriptor_session();
    let mut seen_ids = BTreeSet::new();
    for probe in [0_i64, 10, 12, 18, 50, 999] {
        let key =
            crate::relational::ordered_key::encode_ordered_relational_key(&RelationalKey(vec![
                RelationalValue::BigInt(probe),
            ]))
            .unwrap();
        let (found, _) = r3
            .find_table_page_descriptor_from_ordinal("documents", &key, 0, &mut session)
            .unwrap();
        let (_, desc) = found.expect("candidate page");
        seen_ids.insert(desc.logical_page_id.get());
    }
    assert!(seen_ids.contains(&1));
    assert!(seen_ids.contains(&17));

    // Tamper 1 bit in gen3 dir blocks file -> reader must fail closed as Corrupt.
    let dir_path = directory.join(relational_row_page_dir_blocks_file(3));
    let mut bytes = fs::read(&dir_path).unwrap();
    bytes[24] ^= 1;
    fs::write(&dir_path, bytes).unwrap();
    let fresh_r3 = RelationalRowPageRootReader::open_generation(&directory, 3, config).unwrap();
    assert!(matches!(
        fresh_r3.visit_table_pages("documents", |_| Ok(())),
        Err(RelationalRowPagePublicationError::Corrupt(_))
    ));
    fs::remove_dir_all(directory).unwrap();
}

#[test]
fn chunked_dir_retains_historical_dir_gens_across_mixed_delete_and_incremental_tables() {
    let directory = unique_test_dir("chunked-mixed-dir-gens");
    let config = RelationalRowPagePublicationConfig::default();
    let ids: Vec<u64> = (1..=16).collect();
    RelationalRowPagePublisher::new(config)
        .with_chunked_directory(true)
        .with_dir_leaf_fanout(4)
        .persist_generation(
            RelationalRowPageGenerationRequest {
                directory: &directory,
                generation: 1,
                source_commit_epoch: 10,
                base: None,
                expected_previous_generation: None,
                overflow_root: None,
            },
            vec![
                multi_page_delta("alpha", 1, 10, &ids),
                multi_page_delta("beta", 1, 10, &ids),
            ],
        )
        .unwrap();
    let r1 = RelationalRowPageRootReader::open_generation(&directory, 1, config).unwrap();

    // Generation 2: alpha deletes page 4 (triggers needs_full_dir_gen_scan = true)
    // while beta performs an incremental update on its tail page ONLY, keeping
    // its earlier subtrees pinned inside dir_gen 1!
    let mut beta_page_16 = page(16, 2, 11, 160, 166);
    beta_page_16.schema_digest = table_digest("beta");
    let mut alpha_page_17 = page(17, 2, 11, 170, 175);
    alpha_page_17.schema_digest = table_digest("alpha");
    RelationalRowPagePublisher::new(config)
        .with_dir_leaf_fanout(4)
        .persist_generation(
            RelationalRowPageGenerationRequest {
                directory: &directory,
                generation: 2,
                source_commit_epoch: 11,
                base: Some(&r1),
                expected_previous_generation: Some(1),
                overflow_root: None,
            },
            vec![
                RelationalRowPageTableDelta {
                    last_row_id: 0,
                    table: "alpha".to_string(),
                    schema: None,
                    schema_digest: table_digest("alpha"),
                    column_count: NonZeroU32::new(2).unwrap(),
                    next_page_id: NonZeroU64::new(18).unwrap(),
                    dirty_pages: vec![alpha_page_17],
                    deleted_page_ids: vec![page_id(4)],
                    replaces_base: false,
                },
                RelationalRowPageTableDelta {
                    last_row_id: 0,
                    table: "beta".to_string(),
                    schema: None,
                    schema_digest: table_digest("beta"),
                    column_count: NonZeroU32::new(2).unwrap(),
                    next_page_id: NonZeroU64::new(17).unwrap(),
                    dirty_pages: vec![beta_page_16],
                    deleted_page_ids: Vec::new(),
                    replaces_base: false,
                },
            ],
        )
        .unwrap();
    let r2 = RelationalRowPageRootReader::open_generation(&directory, 2, config).unwrap();
    let gens = r2.dir_block_generations();
    assert!(
        gens.contains(&1) && gens.contains(&2),
        "gen 1 must remain retained for beta's reused subtrees, got {gens:?}"
    );
    let beta_before_gc = collect_descriptors(&r2, "beta");
    assert_eq!(beta_before_gc.len(), 16);
    assert_eq!(beta_before_gc.last().unwrap().physical_generation, 2);
    let alpha_before_gc = collect_descriptors(&r2, "alpha");
    assert_eq!(alpha_before_gc.len(), 16);
    assert!(!alpha_before_gc.iter().any(|d| d.logical_page_id.get() == 4));

    // Release G1 pin, run GC retention matching `reclamation.rs`, reopen G2,
    // and verify the untouched beta range stays intact.
    drop(r1);
    let retained_dirs: BTreeSet<u64> = r2.dir_block_generations().into_iter().collect();
    let retained_pages: BTreeSet<u64> = r2
        .manifest()
        .physical_generations
        .iter()
        .map(|g| g.generation)
        .collect();
    drop(r2);
    for entry in fs::read_dir(&directory).unwrap() {
        let entry = entry.unwrap();
        let name = entry.file_name();
        let Some(name) = name.to_str() else {
            continue;
        };
        if let Some(generation) =
            crate::artifact_files::parse_relational_row_page_dir_blocks_generation_file(name)
        {
            if !retained_dirs.contains(&generation) {
                fs::remove_file(entry.path()).unwrap();
            }
        } else if let Some(generation) =
            crate::artifact_files::parse_relational_row_page_artifact_generation_file(name)
        {
            if !retained_pages.contains(&generation) {
                fs::remove_file(entry.path()).unwrap();
            }
        } else if name == relational_row_page_manifest_generation_file(1) {
            fs::remove_file(entry.path()).unwrap();
        }
    }

    // Reopen G2 after GC and verify untouched beta range (pages 1..=12, keys 10..=125).
    let reopened = RelationalRowPageRootReader::open_generation(&directory, 2, config).unwrap();
    let beta_reopened = collect_descriptors(&reopened, "beta");
    assert_eq!(beta_reopened, beta_before_gc);
    for expected_id in 1..=12_u64 {
        let key = RelationalKey(vec![RelationalValue::BigInt((expected_id as i64) * 10)]);
        let found = reopened
            .find_table_page_descriptor("beta", &key)
            .unwrap()
            .expect("untouched beta page must survive GC");
        assert_eq!(found.logical_page_id.get(), expected_id);
        assert_eq!(found.physical_generation, 1);
    }
    reopened.scrub_physical_pages().unwrap();

    // Backup/restore closure: copy ONLY files listed by G2 manifest (matching
    // `store/durable/backup.rs`), reopen from restored dir, and verify beta.
    let restored_dir = unique_test_dir("chunked-mixed-dir-gens-restored");
    fs::create_dir_all(&restored_dir).unwrap();
    for file_name in std::iter::once(relational_row_page_manifest_generation_file(2))
        .chain(
            reopened
                .dir_block_generations()
                .into_iter()
                .map(relational_row_page_dir_blocks_file),
        )
        .chain(
            reopened
                .manifest()
                .physical_generations
                .iter()
                .map(|g| relational_row_page_artifact_file(g.generation)),
        )
    {
        fs::copy(directory.join(&file_name), restored_dir.join(&file_name)).unwrap();
    }
    let restored = RelationalRowPageRootReader::open_generation(&restored_dir, 2, config).unwrap();
    assert_eq!(collect_descriptors(&restored, "beta"), beta_before_gc);
    assert_eq!(collect_descriptors(&restored, "alpha"), alpha_before_gc);
    for expected_id in 1..=12_u64 {
        let key = RelationalKey(vec![RelationalValue::BigInt((expected_id as i64) * 10)]);
        let found = restored
            .find_table_page_descriptor("beta", &key)
            .unwrap()
            .expect("untouched beta page must survive backup/restore");
        assert_eq!(found.logical_page_id.get(), expected_id);
    }
    restored.scrub_physical_pages().unwrap();
    drop(restored);
    fs::remove_dir_all(restored_dir).unwrap();

    // Verify 1-bit flip in beta's retained historical dir_gen 1 block is caught.
    let beta_root = reopened.table_root("beta").unwrap().dir_root.unwrap();
    let beta_block = reopened.read_dir_block(beta_root.root, None).unwrap();
    drop(reopened);
    let gen1_child = match beta_block {
        hawdb_storage_codec::row_page_dir::RowPageDirBlock::Interior(children) => {
            children
                .into_iter()
                .find(|c| c.child.generation == 1)
                .expect("beta must retain at least one gen-1 child subtree")
                .child
        }
        _ => panic!("expected interior root block for beta"),
    };
    let gen1_path = directory.join(relational_row_page_dir_blocks_file(1));
    let mut bytes = fs::read(&gen1_path).unwrap();
    bytes[gen1_child.offset as usize + 16] ^= 1;
    fs::write(&gen1_path, bytes).unwrap();
    let fresh_r2 = RelationalRowPageRootReader::open_generation(&directory, 2, config).unwrap();
    assert!(matches!(
        fresh_r2.visit_table_pages("beta", |_| Ok(())),
        Err(RelationalRowPagePublicationError::Corrupt(_))
    ));
    fs::remove_dir_all(directory).unwrap();
}

#[test]
fn chunked_dir_handles_cross_subtree_bounds_shifted_ids_and_overlap_rejection() {
    let directory = unique_test_dir("chunked-bounds-semantics");
    let config = RelationalRowPagePublicationConfig::default();
    let ids: Vec<u64> = (1..=16).collect();
    RelationalRowPagePublisher::new(config)
        .with_chunked_directory(true)
        .with_dir_leaf_fanout(4)
        .persist_generation(
            RelationalRowPageGenerationRequest {
                directory: &directory,
                generation: 1,
                source_commit_epoch: 10,
                base: None,
                expected_previous_generation: None,
                overflow_root: None,
            },
            vec![multi_page_delta("documents", 1, 10, &ids)],
        )
        .unwrap();
    let r1 = RelationalRowPageRootReader::open_generation(&directory, 1, config).unwrap();

    // 1. Overlapping distinct logical_page_id (new page 17 overlapping page 5) MUST be rejected.
    let mut overlapping = page(17, 2, 11, 52, 54);
    overlapping.schema_digest = table_digest("documents");
    let err = RelationalRowPagePublisher::new(config)
        .with_dir_leaf_fanout(4)
        .persist_generation(
            RelationalRowPageGenerationRequest {
                directory: &directory,
                generation: 2,
                source_commit_epoch: 11,
                base: Some(&r1),
                expected_previous_generation: Some(1),
                overflow_root: None,
            },
            vec![RelationalRowPageTableDelta {
                last_row_id: 0,
                table: "documents".to_string(),
                schema: None,
                schema_digest: table_digest("documents"),
                column_count: NonZeroU32::new(2).unwrap(),
                next_page_id: NonZeroU64::new(18).unwrap(),
                dirty_pages: vec![overlapping],
                deleted_page_ids: Vec::new(),
                replaces_base: false,
            }],
        )
        .unwrap_err();
    assert!(matches!(
        err,
        RelationalRowPagePublicationError::Admission(_)
    ));

    // 2. Shifted logical_page_id (page 4 moved past page 16 to [170, 175]) must
    // remove the old [40, 45] entry rather than duplicating logical_page_id 4!
    let mut shifted = page(4, 2, 11, 170, 175);
    shifted.schema_digest = table_digest("documents");
    RelationalRowPagePublisher::new(config)
        .with_dir_leaf_fanout(4)
        .persist_generation(
            RelationalRowPageGenerationRequest {
                directory: &directory,
                generation: 2,
                source_commit_epoch: 11,
                base: Some(&r1),
                expected_previous_generation: Some(1),
                overflow_root: None,
            },
            vec![RelationalRowPageTableDelta {
                last_row_id: 0,
                table: "documents".to_string(),
                schema: None,
                schema_digest: table_digest("documents"),
                column_count: NonZeroU32::new(2).unwrap(),
                next_page_id: NonZeroU64::new(17).unwrap(),
                dirty_pages: vec![shifted],
                deleted_page_ids: Vec::new(),
                replaces_base: false,
            }],
        )
        .unwrap();
    let r2 = RelationalRowPageRootReader::open_generation(&directory, 2, config).unwrap();
    let d2 = collect_descriptors(&r2, "documents");
    assert_eq!(d2.len(), 16, "shifted page_id must not duplicate");
    assert_eq!(
        d2.iter().filter(|d| d.logical_page_id.get() == 4).count(),
        1
    );
    assert_eq!(d2.last().unwrap().logical_page_id.get(), 4);

    // 3. Cross-leaf boundary dirty page (page 4 moved across old leaf 0..leaf 1
    // boundary) colliding with non-dirty page 5 MUST be rejected as Admission.
    let mut cross_boundary = page(4, 3, 12, 35, 52);
    cross_boundary.schema_digest = table_digest("documents");
    let cross_err = RelationalRowPagePublisher::new(config)
        .with_dir_leaf_fanout(4)
        .persist_generation(
            RelationalRowPageGenerationRequest {
                directory: &directory,
                generation: 3,
                source_commit_epoch: 12,
                base: Some(&r1),
                expected_previous_generation: Some(1),
                overflow_root: None,
            },
            vec![RelationalRowPageTableDelta {
                last_row_id: 0,
                table: "documents".to_string(),
                schema: None,
                schema_digest: table_digest("documents"),
                column_count: NonZeroU32::new(2).unwrap(),
                next_page_id: NonZeroU64::new(17).unwrap(),
                dirty_pages: vec![cross_boundary],
                deleted_page_ids: Vec::new(),
                replaces_base: false,
            }],
        )
        .unwrap_err();
    assert!(matches!(
        cross_err,
        RelationalRowPagePublicationError::Admission(_)
    ));

    // 4. Schema mismatch check on incremental SKRPGM06 update.
    let wrong_schema = crate::relational::row_page::test_row_page_schema("documents", 3);
    let schema_err = RelationalRowPagePublisher::new(config)
        .with_dir_leaf_fanout(4)
        .persist_generation(
            RelationalRowPageGenerationRequest {
                directory: &directory,
                generation: 3,
                source_commit_epoch: 12,
                base: Some(&r2),
                expected_previous_generation: Some(2),
                overflow_root: None,
            },
            vec![RelationalRowPageTableDelta {
                last_row_id: 0,
                table: "documents".to_string(),
                schema: Some(wrong_schema),
                schema_digest: table_digest("documents"),
                column_count: NonZeroU32::new(2).unwrap(),
                next_page_id: NonZeroU64::new(17).unwrap(),
                dirty_pages: Vec::new(),
                deleted_page_ids: Vec::new(),
                replaces_base: false,
            }],
        )
        .unwrap_err();
    assert!(matches!(
        schema_err,
        RelationalRowPagePublicationError::Admission(_)
    ));

    // 5. start_ordinal read count and last-ordinal early return checks.
    let mut session = r2.descriptor_session();
    let beyond_end =
        crate::relational::ordered_key::encode_ordered_relational_key(&RelationalKey(vec![
            RelationalValue::BigInt(999),
        ]))
        .unwrap();
    let (found, reads) = r2
        .find_table_page_descriptor_from_ordinal("documents", &beyond_end, 15, &mut session)
        .unwrap();
    assert_eq!(found.unwrap().0, 15);
    assert_eq!(reads, 1);
    let (found2, reads2) = r2
        .find_table_page_descriptor_from_ordinal("documents", &beyond_end, 1, &mut session)
        .unwrap();
    assert!(found2.unwrap().0 >= 1);
    assert!(reads2 >= 2, "must count initial start_ordinal probe read");

    fs::remove_dir_all(directory).unwrap();
}

#[test]
fn chunked_dir_physical_rewrite_relocates_pages_and_respects_work_context() {
    let directory = unique_test_dir("chunked-rewrite");
    let config = RelationalRowPagePublicationConfig::default();
    let ids: Vec<u64> = (1..=8).collect();
    RelationalRowPagePublisher::new(config)
        .with_chunked_directory(true)
        .with_dir_leaf_fanout(4)
        .persist_generation(
            RelationalRowPageGenerationRequest {
                directory: &directory,
                generation: 1,
                source_commit_epoch: 10,
                base: None,
                expected_previous_generation: None,
                overflow_root: None,
            },
            vec![multi_page_delta("documents", 1, 10, &ids)],
        )
        .unwrap();
    let r1 = RelationalRowPageRootReader::open_generation(&directory, 1, config).unwrap();
    let rewrite = RelationalRowPageRewriteConfig {
        max_live_ratio_percent: 100,
        ..RelationalRowPageRewriteConfig::default()
    };
    let task = hawdb_core::RuntimeTaskContext::default();
    RelationalRowPagePublisher::new(config)
        .with_dir_leaf_fanout(4)
        .persist_generation_compacting(
            RelationalRowPageGenerationRequest {
                directory: &directory,
                generation: 2,
                source_commit_epoch: 11,
                base: Some(&r1),
                expected_previous_generation: Some(1),
                overflow_root: None,
            },
            Vec::new(),
            rewrite,
            &task,
        )
        .unwrap();
    let r2 = RelationalRowPageRootReader::open_generation(&directory, 2, config).unwrap();
    assert_eq!(r2.manifest().relocated_page_count, 8);
    assert_eq!(
        r2.manifest()
            .physical_generations
            .iter()
            .map(|g| g.generation)
            .collect::<Vec<_>>(),
        vec![2]
    );
    let d2 = collect_descriptors(&r2, "documents");
    assert_eq!(d2.len(), 8);
    assert!(d2.iter().all(|d| d.physical_generation == 2));
    r2.scrub_physical_pages().unwrap();
    fs::remove_dir_all(directory).unwrap();
}

#[test]
fn chunked_dir_migrator_resumes_after_truncation_and_publishes_atomically() {
    use super::super::{RowPageDirMigrateStep, RowPageDirMigrator, ROW_DIR_MIGRATE_DIR};
    use std::io::Write;

    let directory = unique_test_dir("migrator-resume");
    let config = RelationalRowPagePublicationConfig::default();
    let alpha_ids: Vec<u64> = (1..=40).collect();
    let beta_ids: Vec<u64> = (101..=130).collect();

    RelationalRowPagePublisher::new(config)
        .publish(
            &directory,
            1,
            10,
            None,
            vec![
                multi_page_delta("alpha", 1, 10, &alpha_ids),
                multi_page_delta("beta", 1, 10, &beta_ids),
            ],
        )
        .unwrap();

    let base = RelationalRowPageRootReader::open_generation(&directory, 1, config).unwrap();
    assert_eq!(base.manifest().format_version, 2);
    assert!(RowPageDirMigrator::needs_migration(base.manifest()));

    // First bounded step (1 leaf = 16 descriptors) leaves live manifest untouched.
    let mut m1 = RowPageDirMigrator::open_or_create(&directory, &base, config, 16, 4)
        .unwrap()
        .unwrap();
    assert_eq!(
        m1.step(&base, 1, None, &|| false).unwrap(),
        RowPageDirMigrateStep::Progress
    );
    let saved_bytes = m1.dir_valid_bytes();
    assert!(saved_bytes > 0);
    drop(m1);

    // Simulate a crash leaving partial trailing garbage in blocks.dir.
    let blocks_path = directory.join(ROW_DIR_MIGRATE_DIR).join("blocks.dir");
    {
        let mut f = fs::OpenOptions::new()
            .append(true)
            .open(&blocks_path)
            .unwrap();
        f.write_all(b"partial-crash-tail-bytes").unwrap();
    }
    assert!(fs::metadata(&blocks_path).unwrap().len() > saved_bytes);

    // Resume truncates trailing garbage cleanly and finishes step-by-step.
    let mut m2 = RowPageDirMigrator::open_or_create(&directory, &base, config, 16, 4)
        .unwrap()
        .unwrap();
    assert_eq!(m2.dir_valid_bytes(), saved_bytes);
    assert_eq!(
        fs::metadata(&blocks_path).unwrap().len(),
        saved_bytes,
        "resume must truncate uncheckpointed tail bytes"
    );
    let mut steps = 0usize;
    loop {
        steps += 1;
        assert!(steps < 32, "migration did not converge");
        if m2.step(&base, 1, None, &|| false).unwrap() == RowPageDirMigrateStep::Ready {
            break;
        }
    }
    assert!(m2.is_ready());
    drop(m2);

    // Atomic cutover publishes SKRPGM06 reusing all physical pages and staged blocks.
    assert!(RowPageDirMigrator::is_ready_for_base(
        &directory,
        base.manifest()
    ));
    let prebuilt = RowPageDirMigrator::stage_ready_for_publish(&directory, base.manifest())
        .unwrap()
        .unwrap();
    assert_eq!(prebuilt.dir_generation, 1);
    let report = RelationalRowPagePublisher::new(config)
        .with_prebuilt_chunked_base(Some(prebuilt))
        .persist_generation(
            RelationalRowPageGenerationRequest {
                directory: &directory,
                generation: 2,
                source_commit_epoch: 20,
                base: Some(&base),
                expected_previous_generation: Some(1),
                overflow_root: None,
            },
            Vec::new(),
        )
        .unwrap();
    assert_eq!(report.dirty_pages_written, 0);
    assert_eq!(report.reused_pages, 70);
    RowPageDirMigrator::discard(&directory).unwrap();
    assert!(!directory.join(ROW_DIR_MIGRATE_DIR).exists());

    let r2 = RelationalRowPageRootReader::open_generation(&directory, 2, config).unwrap();
    assert_eq!(r2.manifest().format_version, 6);
    assert_eq!(r2.manifest().dir_generations.len(), 1);
    assert_eq!(r2.manifest().dir_generations[0].generation, 1);
    assert_eq!(r2.manifest().root_descriptor_artifact.encoded_len, 0);
    assert_eq!(collect_descriptors(&r2, "alpha").len(), 40);
    assert_eq!(collect_descriptors(&r2, "beta").len(), 30);
    r2.scrub_physical_pages().unwrap();

    // Base SKRPGM02 snapshot remains readable while pinned.
    let base_again = RelationalRowPageRootReader::open_generation(&directory, 1, config).unwrap();
    assert_eq!(base_again.manifest().format_version, 2);
    assert_eq!(collect_descriptors(&base_again, "alpha").len(), 40);
    fs::remove_dir_all(directory).unwrap();
}

#[test]
fn chunked_dir_migrator_retargets_on_concurrent_commit_and_reuses_unchanged_tables() {
    use super::super::{RowPageDirMigrateStep, RowPageDirMigrator};

    let directory = unique_test_dir("migrator-retarget");
    let config = RelationalRowPagePublicationConfig::default();
    let alpha_ids: Vec<u64> = (1..=36).collect();
    let beta_ids: Vec<u64> = (201..=236).collect();

    RelationalRowPagePublisher::new(config)
        .publish(
            &directory,
            1,
            10,
            None,
            vec![
                multi_page_delta("alpha", 1, 10, &alpha_ids),
                multi_page_delta("beta", 1, 10, &beta_ids),
            ],
        )
        .unwrap();
    let g1 = RelationalRowPageRootReader::open_generation(&directory, 1, config).unwrap();
    let mut m1 = RowPageDirMigrator::open_or_create(&directory, &g1, config, 16, 4)
        .unwrap()
        .unwrap();
    while m1.step(&g1, 2, None, &|| false).unwrap() != RowPageDirMigrateStep::Ready {}
    let g1_dir_bytes = m1.dir_valid_bytes();
    drop(m1);

    // Concurrent SKRPGM05 checkpoint modifies only 1 page of alpha; beta is untouched.
    let mut alpha_update = multi_page_delta("alpha", 2, 20, &[1]);
    alpha_update.next_page_id = NonZeroU64::new(37).unwrap();
    RelationalRowPagePublisher::new(config)
        .persist_generation(
            RelationalRowPageGenerationRequest {
                directory: &directory,
                generation: 2,
                source_commit_epoch: 20,
                base: Some(&g1),
                expected_previous_generation: Some(1),
                overflow_root: None,
            },
            vec![alpha_update],
        )
        .unwrap();
    let g2 = RelationalRowPageRootReader::open_generation(&directory, 2, config).unwrap();
    assert_eq!(g2.manifest().format_version, 2);

    let beta_root_before = RowPageDirMigrator::stage_ready_for_publish(&directory, g1.manifest())
        .unwrap()
        .unwrap()
        .table_roots["beta"]
        .unwrap();
    let mut m2 = RowPageDirMigrator::open_or_create(&directory, &g2, config, 16, 4)
        .unwrap()
        .unwrap();
    assert_eq!(m2.base_generation(), 2);
    assert_eq!(m2.dir_generation(), 1);
    while m2.step(&g2, 2, None, &|| false).unwrap() != RowPageDirMigrateStep::Ready {}
    let g2_dir_bytes = m2.dir_valid_bytes();
    // Only alpha was appended; beta was reused without rewriting its blocks.
    assert!(g2_dir_bytes > g1_dir_bytes);
    drop(m2);

    let prebuilt = RowPageDirMigrator::stage_ready_for_publish(&directory, g2.manifest())
        .unwrap()
        .unwrap();
    assert_eq!(prebuilt.table_roots["beta"].unwrap(), beta_root_before);

    // Cutover checkpoint also carries an in-flight delta on alpha applied incrementally.
    let mut cutover_delta = multi_page_delta("alpha", 3, 30, &[2]);
    cutover_delta.next_page_id = NonZeroU64::new(37).unwrap();
    RelationalRowPagePublisher::new(config)
        .with_prebuilt_chunked_base(Some(prebuilt))
        .persist_generation(
            RelationalRowPageGenerationRequest {
                directory: &directory,
                generation: 3,
                source_commit_epoch: 30,
                base: Some(&g2),
                expected_previous_generation: Some(2),
                overflow_root: None,
            },
            vec![cutover_delta],
        )
        .unwrap();
    RowPageDirMigrator::discard(&directory).unwrap();

    let g3 = RelationalRowPageRootReader::open_generation(&directory, 3, config).unwrap();
    assert_eq!(g3.manifest().format_version, 6);
    assert_eq!(collect_descriptors(&g3, "alpha").len(), 36);
    assert_eq!(collect_descriptors(&g3, "beta").len(), 36);
    assert_eq!(
        g3.manifest()
            .dir_generations
            .iter()
            .map(|e| e.generation)
            .collect::<Vec<_>>(),
        vec![1, 3]
    );
    g3.scrub_physical_pages().unwrap();
    fs::remove_dir_all(directory).unwrap();
}

#[test]
fn chunked_dir_migrator_recovers_from_corrupt_state_and_handles_empty_tables() {
    use super::super::{RowPageDirMigrateStep, RowPageDirMigrator, ROW_DIR_MIGRATE_DIR};

    let directory = unique_test_dir("migrator-corrupt");
    let config = RelationalRowPagePublicationConfig::default();
    let schema = crate::relational::row_page::test_row_page_schema("empty_t", 2);
    let digest = crate::relational::index_shadow::relational_schema_digest(&schema).unwrap();
    RelationalRowPagePublisher::new(config)
        .publish(
            &directory,
            1,
            10,
            None,
            vec![RelationalRowPageTableDelta {
                last_row_id: 0,
                table: "empty_t".to_string(),
                schema: Some(schema),
                schema_digest: digest,
                column_count: NonZeroU32::new(2).unwrap(),
                next_page_id: NonZeroU64::new(1).unwrap(),
                dirty_pages: Vec::new(),
                deleted_page_ids: Vec::new(),
                replaces_base: false,
            }],
        )
        .unwrap();
    let g1 = RelationalRowPageRootReader::open_generation(&directory, 1, config).unwrap();
    let migrate_dir = directory.join(ROW_DIR_MIGRATE_DIR);
    fs::create_dir_all(&migrate_dir).unwrap();
    fs::write(migrate_dir.join("state.bin"), b"corrupt-state-bytes").unwrap();

    // Unowned/corrupt pre-existing state must be refused and preserved.
    let err = RowPageDirMigrator::open_or_create(&directory, &g1, config, 16, 4)
        .err()
        .expect("corrupt pre-existing staging dir must be refused");
    assert!(err.to_string().contains("refusing"), "unexpected: {err}");
    assert_eq!(
        fs::read(migrate_dir.join("state.bin")).unwrap(),
        b"corrupt-state-bytes"
    );
    let discard_err = RowPageDirMigrator::discard(&directory).unwrap_err();
    assert!(
        discard_err.to_string().contains("preserving"),
        "unexpected: {discard_err}"
    );
    assert_eq!(
        fs::read(migrate_dir.join("state.bin")).unwrap(),
        b"corrupt-state-bytes"
    );
    fs::remove_dir_all(&migrate_dir).unwrap();

    // Starting from a clean staging directory migrates empty tables cleanly.
    let mut migrator = RowPageDirMigrator::open_or_create(&directory, &g1, config, 16, 4)
        .unwrap()
        .unwrap();
    assert_eq!(
        migrator.step(&g1, 2, None, &|| false).unwrap(),
        RowPageDirMigrateStep::Ready
    );
    assert_eq!(migrator.dir_valid_bytes(), 0);
    drop(migrator);

    let prebuilt = RowPageDirMigrator::stage_ready_for_publish(&directory, g1.manifest())
        .unwrap()
        .unwrap();
    assert_eq!(prebuilt.dir_bytes, 0);
    RelationalRowPagePublisher::new(config)
        .with_prebuilt_chunked_base(Some(prebuilt))
        .persist_generation(
            RelationalRowPageGenerationRequest {
                directory: &directory,
                generation: 2,
                source_commit_epoch: 20,
                base: Some(&g1),
                expected_previous_generation: Some(1),
                overflow_root: None,
            },
            Vec::new(),
        )
        .unwrap();
    let g2 = RelationalRowPageRootReader::open_generation(&directory, 2, config).unwrap();
    assert_eq!(g2.manifest().format_version, 6);
    assert!(g2.manifest().dir_generations.is_empty());
    assert!(g2.table_root("empty_t").unwrap().dir_root.is_none());
    assert!(!directory
        .join(relational_row_page_dir_blocks_file(1))
        .exists());
    RowPageDirMigrator::discard(&directory).unwrap();
    fs::remove_dir_all(directory).unwrap();
}

#[test]
fn chunked_dir_stage_ready_refuses_existing_tmp_without_truncating() {
    use super::super::{RowPageDirMigrateStep, RowPageDirMigrator};

    let directory = unique_test_dir("migrator-create-new");
    let config = RelationalRowPagePublicationConfig::default();
    let ids: Vec<u64> = (1..=20).collect();
    RelationalRowPagePublisher::new(config)
        .publish(
            &directory,
            1,
            10,
            None,
            vec![multi_page_delta("alpha", 1, 10, &ids)],
        )
        .unwrap();
    let base = RelationalRowPageRootReader::open_generation(&directory, 1, config).unwrap();
    let mut migrator = RowPageDirMigrator::open_or_create(&directory, &base, config, 16, 4)
        .unwrap()
        .unwrap();
    while migrator.step(&base, 2, None, &|| false).unwrap() != RowPageDirMigrateStep::Ready {}
    drop(migrator);

    let dest_name = relational_row_page_dir_blocks_file(1);
    let tmp_path = directory.join(format!("{dest_name}.tmp"));
    fs::write(&tmp_path, b"existing-evidence").unwrap();

    let err = RowPageDirMigrator::stage_ready_for_publish(&directory, base.manifest()).unwrap_err();
    assert!(
        err.to_string()
            .contains("create row-dir blocks publish temporary"),
        "unexpected error: {err}"
    );
    assert_eq!(
        fs::read(&tmp_path).unwrap(),
        b"existing-evidence",
        "create_new must not truncate an existing tmp file"
    );
    fs::remove_file(&tmp_path).unwrap();
    RowPageDirMigrator::discard(&directory).unwrap();
    fs::remove_dir_all(directory).unwrap();
}

#[test]
fn chunked_dir_migrator_preserves_unowned_replaced_linked_and_sibling_files() {
    use super::super::{RowPageDirMigrateStep, RowPageDirMigrator, ROW_DIR_MIGRATE_DIR};

    let directory = unique_test_dir("migrator-ownership");
    let config = RelationalRowPagePublicationConfig::default();
    let ids: Vec<u64> = (1..=20).collect();
    RelationalRowPagePublisher::new(config)
        .publish(
            &directory,
            1,
            10,
            None,
            vec![multi_page_delta("alpha", 1, 10, &ids)],
        )
        .unwrap();
    let base = RelationalRowPageRootReader::open_generation(&directory, 1, config).unwrap();
    let migrate_dir = directory.join(ROW_DIR_MIGRATE_DIR);
    let blocks_path = migrate_dir.join("blocks.dir");
    let sibling_path = migrate_dir.join("keep-me.txt");

    // 1. Pre-existing directory with sentinel blocks.dir and no state.bin.
    fs::create_dir(&migrate_dir).unwrap();
    fs::write(&blocks_path, b"preexisting-sentinel-blocks").unwrap();
    assert!(RowPageDirMigrator::open_or_create(&directory, &base, config, 16, 4).is_err());
    assert!(RowPageDirMigrator::discard(&directory).is_err());
    assert_eq!(
        fs::read(&blocks_path).unwrap(),
        b"preexisting-sentinel-blocks"
    );
    fs::remove_dir_all(&migrate_dir).unwrap();

    // 2. Real owned staging directory with replaced blocks.dir and unrelated sibling.
    let mut migrator = RowPageDirMigrator::open_or_create(&directory, &base, config, 16, 4)
        .unwrap()
        .unwrap();
    while migrator.step(&base, 2, None, &|| false).unwrap() != RowPageDirMigrateStep::Ready {}
    drop(migrator);

    let orig_len = fs::metadata(&blocks_path).unwrap().len();
    let replacement = vec![0x5a_u8; orig_len as usize];
    let replacement_tmp = directory.join("replacement-blocks.tmp");
    fs::write(&replacement_tmp, &replacement).unwrap();
    fs::rename(&replacement_tmp, &blocks_path).unwrap();

    // Runs on both Unix (dev+ino) and Windows (FILE_ID_INFO handle identity).
    assert!(RowPageDirMigrator::open_or_create(&directory, &base, config, 16, 4).is_err());
    assert!(!RowPageDirMigrator::is_ready_for_base(
        &directory,
        base.manifest()
    ));
    assert!(
        RowPageDirMigrator::stage_ready_for_publish(&directory, base.manifest())
            .unwrap()
            .is_none()
    );
    assert!(RowPageDirMigrator::discard(&directory).is_err());
    assert_eq!(fs::read(&blocks_path).unwrap(), replacement);

    fs::write(&sibling_path, b"unrelated-sibling-sentinel").unwrap();
    assert!(RowPageDirMigrator::open_or_create(&directory, &base, config, 16, 4).is_err());
    assert!(RowPageDirMigrator::discard(&directory).is_err());
    assert_eq!(
        fs::read(&sibling_path).unwrap(),
        b"unrelated-sibling-sentinel"
    );
    assert_eq!(fs::read(&blocks_path).unwrap(), replacement);

    // 3. Regular single-link state.tmp sentinel must never be adopted, truncated, or deleted.
    fs::remove_dir_all(&migrate_dir).unwrap();
    let mut m_tmp = RowPageDirMigrator::open_or_create(&directory, &base, config, 16, 4)
        .unwrap()
        .unwrap();
    let state_tmp_path = migrate_dir.join("state.tmp");
    fs::write(&state_tmp_path, b"preexisting-state-tmp-sentinel").unwrap();
    // A live migrator never writes that name, so it progresses and leaves it alone.
    m_tmp.step(&base, 1, None, &|| false).unwrap();
    assert_eq!(
        fs::read(&state_tmp_path).unwrap(),
        b"preexisting-state-tmp-sentinel"
    );
    drop(m_tmp);
    assert!(RowPageDirMigrator::open_or_create(&directory, &base, config, 16, 4).is_err());
    assert!(!RowPageDirMigrator::is_ready_for_base(
        &directory,
        base.manifest()
    ));
    assert!(
        RowPageDirMigrator::stage_ready_for_publish(&directory, base.manifest())
            .unwrap()
            .is_none()
    );
    assert!(RowPageDirMigrator::discard(&directory).is_err());
    assert_eq!(
        fs::read(&state_tmp_path).unwrap(),
        b"preexisting-state-tmp-sentinel"
    );
    fs::remove_file(&state_tmp_path).unwrap();
    // Clean discard succeeds once the unverified state.tmp is removed.
    RowPageDirMigrator::discard(&directory).unwrap();
    assert!(!migrate_dir.exists());

    // 4. Symlinked blocks.dir and symlinked staging directory must never redirect writes or deletes.
    #[cfg(unix)]
    {
        let mut m_link = RowPageDirMigrator::open_or_create(&directory, &base, config, 16, 4)
            .unwrap()
            .unwrap();
        while m_link.step(&base, 2, None, &|| false).unwrap() != RowPageDirMigrateStep::Ready {}
        drop(m_link);
        let external = directory.join("external-sentinel.bin");
        fs::write(&external, b"external-symlink-target").unwrap();
        fs::remove_file(&blocks_path).unwrap();
        std::os::unix::fs::symlink(&external, &blocks_path).unwrap();
        assert!(RowPageDirMigrator::open_or_create(&directory, &base, config, 16, 4).is_err());
        assert!(RowPageDirMigrator::discard(&directory).is_err());
        assert_eq!(fs::read(&external).unwrap(), b"external-symlink-target");

        fs::remove_dir_all(&migrate_dir).unwrap();
        let external_dir = directory.join("external-dir");
        fs::create_dir(&external_dir).unwrap();
        let external_file = external_dir.join("blocks.dir");
        fs::write(&external_file, b"external-dir-sentinel").unwrap();
        std::os::unix::fs::symlink(&external_dir, &migrate_dir).unwrap();
        assert!(RowPageDirMigrator::open_or_create(&directory, &base, config, 16, 4).is_err());
        assert!(RowPageDirMigrator::discard(&directory).is_err());
        assert_eq!(fs::read(&external_file).unwrap(), b"external-dir-sentinel");
    }

    fs::remove_dir_all(directory).unwrap();
}

#[test]
#[ignore]
fn bench_row_page_dir_migration_transition() {
    use super::super::{RowPageDirMigrateStep, RowPageDirMigrator};
    use std::time::Instant;

    let directory = unique_test_dir("bench-row-dir-migrate");
    let config = RelationalRowPagePublicationConfig::default();
    let table_pages = 4_000_u64;
    let ids: Vec<u64> = (1..=table_pages).collect();
    RelationalRowPagePublisher::new(config)
        .publish(
            &directory,
            1,
            1,
            None,
            vec![multi_page_delta("events", 1, 1, &ids)],
        )
        .unwrap();

    let t_open = Instant::now();
    let base = RelationalRowPageRootReader::open_generation(&directory, 1, config).unwrap();
    let cold_open_ms = t_open.elapsed().as_secs_f64() * 1000.0;

    let t_first_read = Instant::now();
    let _ = base.table_root("events").unwrap();
    let first_read_us = t_first_read.elapsed().as_micros();

    // First checkpoint while migration has not started stays flat SKRPGM02 (no sync rebuild).
    let mut delta = multi_page_delta("events", 2, 2, &[1]);
    delta.next_page_id = NonZeroU64::new(table_pages + 1).unwrap();
    let t_first_ckpt = Instant::now();
    RelationalRowPagePublisher::new(config)
        .persist_generation(
            RelationalRowPageGenerationRequest {
                directory: &directory,
                generation: 2,
                source_commit_epoch: 2,
                base: Some(&base),
                expected_previous_generation: Some(1),
                overflow_root: None,
            },
            vec![delta],
        )
        .unwrap();
    let first_ckpt_ms = t_first_ckpt.elapsed().as_secs_f64() * 1000.0;
    let g2 = RelationalRowPageRootReader::open_generation(&directory, 2, config).unwrap();
    assert_eq!(g2.manifest().format_version, 2);

    let mut migrator = RowPageDirMigrator::open_or_create(&directory, &g2, config, 0, 0)
        .unwrap()
        .unwrap();
    let t_mig = Instant::now();
    let mut step_us = Vec::new();
    let mut fg_us = Vec::new();
    loop {
        let ts = Instant::now();
        let out = migrator.step(&g2, 4, None, &|| false).unwrap();
        step_us.push(ts.elapsed().as_micros());
        let tf = Instant::now();
        let _ = g2.table_root("events").unwrap();
        fg_us.push(tf.elapsed().as_micros());
        if out == RowPageDirMigrateStep::Ready {
            break;
        }
    }
    let mig_ms = t_mig.elapsed().as_secs_f64() * 1000.0;
    let dir_bytes = migrator.dir_valid_bytes();
    drop(migrator);

    let t_cut = Instant::now();
    let prebuilt = RowPageDirMigrator::stage_ready_for_publish(&directory, g2.manifest())
        .unwrap()
        .unwrap();
    RelationalRowPagePublisher::new(config)
        .with_prebuilt_chunked_base(Some(prebuilt))
        .persist_generation(
            RelationalRowPageGenerationRequest {
                directory: &directory,
                generation: 3,
                source_commit_epoch: 3,
                base: Some(&g2),
                expected_previous_generation: Some(2),
                overflow_root: None,
            },
            Vec::new(),
        )
        .unwrap();
    let cutover_ms = t_cut.elapsed().as_secs_f64() * 1000.0;
    RowPageDirMigrator::discard(&directory).unwrap();
    let g3 = RelationalRowPageRootReader::open_generation(&directory, 3, config).unwrap();
    assert_eq!(g3.manifest().format_version, 6);
    g3.scrub_physical_pages().unwrap();

    step_us.sort_unstable();
    fg_us.sort_unstable();
    eprintln!(
        "MIGRATE_BENCH pages={table_pages} cold_open_ms={cold_open_ms:.3} first_read_us={first_read_us} first_ckpt_ms={first_ckpt_ms:.3} steps={} mig_ms={mig_ms:.3} step_p50_us={} step_p99_us={} step_max_us={} fg_p99_us={} fg_max_us={} cutover_ms={cutover_ms:.3} dir_bytes={dir_bytes}",
        step_us.len(),
        step_us[step_us.len() / 2],
        step_us[(step_us.len() * 99) / 100],
        step_us.last().unwrap(),
        fg_us[(fg_us.len() * 99) / 100],
        fg_us.last().unwrap(),
    );
    fs::remove_dir_all(directory).unwrap();
}

#[test]
fn chunked_dir_migrator_completes_after_interrupted_staging_steps() {
    use super::super::{RowPageDirMigrateStep, RowPageDirMigrator, ROW_DIR_MIGRATE_DIR};

    let directory = unique_test_dir("migrator-interrupted");
    let config = RelationalRowPagePublicationConfig::default();
    let ids: Vec<u64> = (1..=20).collect();
    RelationalRowPagePublisher::new(config)
        .publish(
            &directory,
            1,
            10,
            None,
            vec![multi_page_delta("alpha", 1, 10, &ids)],
        )
        .unwrap();
    let base = RelationalRowPageRootReader::open_generation(&directory, 1, config).unwrap();
    let migrate_dir = directory.join(ROW_DIR_MIGRATE_DIR);
    let open = || {
        RowPageDirMigrator::open_or_create(&directory, &base, config, 2, 2)
            .unwrap()
            .unwrap()
    };

    // 1. Creation stopped before the directory was installed.
    let init_leftover = directory.join(format!(
        "{ROW_DIR_MIGRATE_DIR}-init-{}-0.tmp",
        std::process::id()
    ));
    fs::create_dir(&init_leftover).unwrap();
    fs::write(init_leftover.join("blocks.dir"), b"partial-init").unwrap();
    let mut migrator = open();
    migrator.step(&base, 1, None, &|| false).unwrap();
    let checkpointed = migrator.dir_valid_bytes();
    drop(migrator);

    // 2. Progress save stopped after syncing the temporary and before the
    // rename. Leftovers occupy upcoming names and must be neither adopted nor
    // removed.
    let leftovers: Vec<_> = (0..256)
        .map(|sequence| {
            directory.join(format!(
                "{ROW_DIR_MIGRATE_DIR}-state-{}-{sequence}.tmp",
                std::process::id()
            ))
        })
        .collect();
    for path in &leftovers {
        fs::write(path, b"leftover-state").unwrap();
    }
    let mut migrator = open();
    assert_eq!(migrator.dir_valid_bytes(), checkpointed);
    while migrator.step(&base, 1, None, &|| false).unwrap() != RowPageDirMigrateStep::Ready {}
    drop(migrator);
    assert!(RowPageDirMigrator::is_ready_for_base(
        &directory,
        base.manifest()
    ));
    for path in &leftovers {
        assert_eq!(fs::read(path).unwrap(), b"leftover-state");
    }
    assert_eq!(
        fs::read(init_leftover.join("blocks.dir")).unwrap(),
        b"partial-init"
    );

    // 3. Discard stopped after removing blocks.dir.
    fs::remove_file(migrate_dir.join("blocks.dir")).unwrap();
    drop(open());
    assert!(migrate_dir.join("blocks.dir").exists());

    // 4. Discard stopped after removing both files.
    fs::remove_file(migrate_dir.join("blocks.dir")).unwrap();
    fs::remove_file(migrate_dir.join("state.bin")).unwrap();
    drop(open());
    assert!(migrate_dir.join("state.bin").exists());
    fs::remove_file(migrate_dir.join("blocks.dir")).unwrap();
    fs::remove_file(migrate_dir.join("state.bin")).unwrap();
    RowPageDirMigrator::discard(&directory).unwrap();
    assert!(!migrate_dir.exists());
    fs::remove_dir_all(directory).unwrap();
}

#[test]
fn chunked_dir_migrator_progresses_when_the_quantum_is_already_spent() {
    use super::super::{RowPageDirMigrateStep, RowPageDirMigrator};

    let directory = unique_test_dir("migrator-spent-quantum");
    let config = RelationalRowPagePublicationConfig::default();
    let ids: Vec<u64> = (1..=20).collect();
    RelationalRowPagePublisher::new(config)
        .publish(
            &directory,
            1,
            10,
            None,
            vec![multi_page_delta("alpha", 1, 10, &ids)],
        )
        .unwrap();
    let base = RelationalRowPageRootReader::open_generation(&directory, 1, config).unwrap();

    // Reopen per step, as the background scheduler does, and always ask to
    // yield. Each dispatch must still advance.
    let mut dispatches = 0;
    loop {
        let mut migrator = RowPageDirMigrator::open_or_create(&directory, &base, config, 2, 2)
            .unwrap()
            .unwrap();
        let step = migrator.step(&base, 4, None, &|| true).unwrap();
        dispatches += 1;
        if step == RowPageDirMigrateStep::Ready {
            break;
        }
        assert!(dispatches < 64, "migration made no progress");
    }
    assert!(RowPageDirMigrator::is_ready_for_base(
        &directory,
        base.manifest()
    ));
    RowPageDirMigrator::discard(&directory).unwrap();
    fs::remove_dir_all(directory).unwrap();
}

#[test]
fn chunked_dir_discard_syncs_before_removing_the_ownership_record() {
    use super::super::{RowPageDirMigrator, ROW_DIR_MIGRATE_DIR};

    let directory = unique_test_dir("migrator-discard-order");
    let config = RelationalRowPagePublicationConfig::default();
    let ids: Vec<u64> = (1..=20).collect();
    RelationalRowPagePublisher::new(config)
        .publish(
            &directory,
            1,
            10,
            None,
            vec![multi_page_delta("alpha", 1, 10, &ids)],
        )
        .unwrap();
    let base = RelationalRowPageRootReader::open_generation(&directory, 1, config).unwrap();
    let migrate_dir = directory.join(ROW_DIR_MIGRATE_DIR);
    drop(RowPageDirMigrator::open_or_create(&directory, &base, config, 2, 2).unwrap());

    {
        let _failure = crate::durability::fail_sync_directory_for(&migrate_dir);
        assert!(RowPageDirMigrator::discard(&directory).is_err());
    }
    // The barrier failed, so the ownership record must still be there.
    assert!(!migrate_dir.join("blocks.dir").exists());
    assert!(migrate_dir.join("state.bin").exists());
    assert!(
        RowPageDirMigrator::open_or_create(&directory, &base, config, 2, 2)
            .unwrap()
            .is_some()
    );
    RowPageDirMigrator::discard(&directory).unwrap();
    fs::remove_dir_all(directory).unwrap();
}
