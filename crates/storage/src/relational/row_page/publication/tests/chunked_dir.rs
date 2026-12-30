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
    let beta_desc = collect_descriptors(&r2, "beta");
    assert_eq!(beta_desc.len(), 16);
    assert_eq!(beta_desc.last().unwrap().physical_generation, 2);
    let alpha_desc = collect_descriptors(&r2, "alpha");
    assert_eq!(alpha_desc.len(), 16);
    assert!(!alpha_desc.iter().any(|d| d.logical_page_id.get() == 4));
    // Verify 1-bit flip in beta's retained historical dir_gen 1 block is caught.
    let beta_root = r2.table_root("beta").unwrap().dir_root.unwrap();
    let beta_block = r2.read_dir_block(beta_root.root).unwrap();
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
