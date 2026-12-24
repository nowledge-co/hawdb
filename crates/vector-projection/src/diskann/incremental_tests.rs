// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

use super::*;
use hawdb_core::{RuntimeTaskContext, VectorDistance};
use std::collections::BTreeSet;
use std::io::Write;
use std::time::{SystemTime, UNIX_EPOCH};

fn synthetic_vector(seed: u64, dim: usize) -> Vec<f32> {
    let mut state = seed.wrapping_add(0x9e37_79b9_7f4a_7c15);
    let mut out = Vec::with_capacity(dim);
    for _ in 0..dim {
        state ^= state << 13;
        state ^= state >> 7;
        state ^= state << 17;
        let signed = ((state >> 40) as f32 / 16_777_216.0) * 2.0 - 1.0;
        out.push(signed);
    }
    let norm = out
        .iter()
        .map(|v| (*v as f64) * (*v as f64))
        .sum::<f64>()
        .sqrt();
    if norm > 0.0 {
        for v in &mut out {
            *v = (*v as f64 / norm) as f32;
        }
    } else {
        out[0] = 1.0;
    }
    out
}

fn temp_path(name: &str) -> std::path::PathBuf {
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    std::env::temp_dir().join(format!(
        "hawdb_diskann_inc_{name}_{}_{nanos}.bin",
        std::process::id()
    ))
}

fn write_and_open_diskann(
    index: &DiskAnnIndex,
    generation: u64,
    path: &std::path::Path,
) -> FileDiskAnn<()> {
    let identity = DiskAnnArtifactIdentity {
        source_digest: [generation as u8; 32],
        binding_digest: [42u8; 32],
        source_epoch: generation,
        generation,
    };
    let mut file = std::fs::File::create(path).unwrap();
    index.write_artifact(&mut file, identity, None).unwrap();
    file.sync_all().unwrap();
    drop(file);
    #[cfg(feature = "storage-io")]
    let read_file = hawdb_storage::file_io::File::open(path).unwrap();
    #[cfg(not(feature = "storage-io"))]
    let read_file = std::fs::File::open(path).unwrap();
    FileDiskAnn::open_file(read_file, identity).unwrap()
}

fn recall_at_k(
    graph: &impl DiskAnnRead,
    vectors: &[Vec<f32>],
    queries: &[Vec<f32>],
    top_k: usize,
    beam_width: usize,
) -> f64 {
    let mut hits = 0usize;
    let total = queries.len() * top_k;
    for query in queries {
        let mut exact: Vec<(f64, u64)> = vectors
            .iter()
            .enumerate()
            .map(|(idx, vec)| {
                let dot: f64 = query
                    .iter()
                    .zip(vec.iter())
                    .map(|(a, b)| f64::from(*a) * f64::from(*b))
                    .sum();
                (1.0 - dot, idx as u64)
            })
            .collect();
        exact.sort_by(|a, b| a.0.total_cmp(&b.0).then(a.1.cmp(&b.1)));
        let truth: BTreeSet<u64> = exact.iter().take(top_k).map(|item| item.1).collect();
        let output = search_diskann(
            graph,
            query,
            top_k,
            None,
            DiskAnnSearchOptions {
                beam_width,
                max_working_bytes: 64 << 20,
                ..Default::default()
            },
        )
        .unwrap();
        hits += output
            .hits
            .iter()
            .filter(|hit| truth.contains(&hit.id))
            .count();
    }
    hits as f64 / total as f64
}

/// Multi-round FreshDiskANN recall test requested by Ruby (#wg-hawdb:#23):
/// 3 consecutive rounds of 10% deletions + 10% insertions with interleaved document
/// ordinals, verifying recall@10 does not drift compared to a full rebuild.
#[test]
fn multi_round_ten_percent_delete_and_insert_preserves_recall() {
    const DIM: usize = 32;
    const INITIAL_COUNT: usize = 1_000;
    const ROUNDS: usize = 3;
    const TOP_K: usize = 10;
    const SEARCH_BEAM: usize = 64;

    let config = DiskAnnBuildConfig {
        max_degree: 24,
        build_beam: 64,
        alpha: 1.2,
        lsg: Some(LsgBuildConfig::default()),
        max_working_bytes: 64 << 20,
        ..Default::default()
    };

    // Track logical `(doc_id, vector)` pairs sorted by `doc_id` to mimic
    // compaction's document-ID sort order interleaving base and new inserts.
    let mut live_docs: Vec<(u64, Vec<f32>)> = (0..INITIAL_COUNT)
        .map(|i| {
            let doc_id = (i as u64) * 10;
            (doc_id, synthetic_vector(doc_id + 1, DIM))
        })
        .collect();
    let queries: Vec<Vec<f32>> = (0..50)
        .map(|q| synthetic_vector(900_000 + q, DIM))
        .collect();

    let mut path = temp_path("multi_round_0");
    let initial_entries: Vec<(u64, Vec<f32>)> = live_docs
        .iter()
        .enumerate()
        .map(|(ord, (_, v))| (ord as u64, v.clone()))
        .collect();
    let initial_index =
        DiskAnnIndex::build(DIM, VectorDistance::Cosine, initial_entries, config, None).unwrap();
    let mut current_file = write_and_open_diskann(&initial_index, 1, &path);

    let mut next_new_id = 3u64;
    for round in 0..ROUNDS {
        // Delete 10% of current live docs (including ordinal 0 / entry point in round 0
        // to exercise live entry point recovery).
        let delete_count = live_docs.len() / 10;
        let mut deleted_flags = vec![false; live_docs.len()];
        let ep_slot = current_file.metadata().entry_point.unwrap() as usize;
        if round == 0 {
            deleted_flags[ep_slot] = true;
        }
        let mut removed = usize::from(round == 0);
        let stride = (live_docs.len() / delete_count).max(1);
        let mut cursor = round * 3 + 1;
        while removed < delete_count {
            let idx = cursor % live_docs.len();
            if !deleted_flags[idx] {
                deleted_flags[idx] = true;
                removed += 1;
            }
            cursor += stride;
        }

        // Add 10% new docs with doc_ids interleaved into the sorted base range.
        let insert_count = live_docs.len() / 10;
        let mut new_docs = Vec::with_capacity(insert_count);
        for _ in 0..insert_count {
            let doc_id = next_new_id;
            next_new_id += 7;
            new_docs.push((doc_id, synthetic_vector(50_000 + doc_id, DIM)));
        }

        // Merge sorted by `doc_id` to assign output `new_ordinal`s (`0..N_new`).
        struct MergedDoc {
            old_slot: Option<usize>,
            ins_idx: Option<usize>,
            doc_id: u64,
            vec: Vec<f32>,
        }
        let mut merged = Vec::new();
        for (old_slot, (doc_id, vec)) in live_docs.iter().enumerate() {
            if !deleted_flags[old_slot] {
                merged.push(MergedDoc {
                    old_slot: Some(old_slot),
                    ins_idx: None,
                    doc_id: *doc_id,
                    vec: vec.clone(),
                });
            }
        }
        for (ins_idx, (doc_id, vec)) in new_docs.iter().enumerate() {
            merged.push(MergedDoc {
                old_slot: None,
                ins_idx: Some(ins_idx),
                doc_id: *doc_id,
                vec: vec.clone(),
            });
        }
        merged.sort_by_key(|entry| entry.doc_id);

        let mut base_target_ids = vec![None; live_docs.len()];
        let mut inserted_target_ids = vec![0u64; insert_count];
        let mut next_live_docs = Vec::with_capacity(merged.len());
        for (new_ord, entry) in merged.into_iter().enumerate() {
            if let Some(old) = entry.old_slot {
                base_target_ids[old] = Some(new_ord as u64);
            }
            if let Some(ins) = entry.ins_idx {
                inserted_target_ids[ins] = new_ord as u64;
            }
            next_live_docs.push((entry.doc_id, entry.vec));
        }

        // Write `new_docs` as a mapped spill file and run `merge_incremental_mapped`.
        let spill_path = temp_path(&format!("spill_r{round}"));
        {
            let mut spill = std::fs::File::create(&spill_path).unwrap();
            for (_, vec) in &new_docs {
                for coord in vec {
                    spill.write_all(&coord.to_le_bytes()).unwrap();
                }
            }
            spill.sync_all().unwrap();
        }
        let spill_file = std::fs::File::open(&spill_path).unwrap();
        // SAFETY: private immutable test spill file.
        let spill_map = unsafe { memmap2::Mmap::map(&spill_file).unwrap() };
        // SAFETY: validated length and alignment above.
        let mapped_inserts =
            unsafe { MappedVectors::new(spill_map, 0, DIM, insert_count) }.unwrap();

        let merged_index = DiskAnnIndex::merge_incremental_mapped(
            current_file.base_source(),
            &base_target_ids,
            mapped_inserts,
            &inserted_target_ids,
            config,
            None,
        )
        .unwrap();

        let next_path = temp_path(&format!("multi_round_{}", round + 1));
        let next_file = write_and_open_diskann(&merged_index, (round + 2) as u64, &next_path);
        drop(current_file);
        std::fs::remove_file(&path).unwrap();
        drop(spill_file);
        std::fs::remove_file(&spill_path).unwrap();
        path = next_path;
        current_file = next_file;
        live_docs = next_live_docs;
    }

    // Compare recall against a full from-scratch rebuild on the final live docs.
    let final_vectors: Vec<Vec<f32>> = live_docs.iter().map(|(_, v)| v.clone()).collect();
    let rebuild_entries: Vec<(u64, Vec<f32>)> = final_vectors
        .iter()
        .enumerate()
        .map(|(ord, v)| (ord as u64, v.clone()))
        .collect();
    let rebuilt =
        DiskAnnIndex::build(DIM, VectorDistance::Cosine, rebuild_entries, config, None).unwrap();

    let inc_recall = recall_at_k(&current_file, &final_vectors, &queries, TOP_K, SEARCH_BEAM);
    let full_recall = recall_at_k(&rebuilt, &final_vectors, &queries, TOP_K, SEARCH_BEAM);
    assert!(
        inc_recall >= 0.90 && inc_recall + 0.02 >= full_recall,
        "incremental recall drifted after {ROUNDS} rounds: inc={inc_recall:.4}, full={full_recall:.4}"
    );

    drop(current_file);
    std::fs::remove_file(&path).unwrap();
}

#[test]
fn incremental_merge_enforces_memory_bound_cancellation_and_edge_cases() {
    const DIM: usize = 8;
    let config = DiskAnnBuildConfig {
        max_degree: 8,
        build_beam: 16,
        alpha: 1.2,
        lsg: None,
        max_working_bytes: 16 << 20,
        ..Default::default()
    };
    let entries: Vec<(u64, Vec<f32>)> = (0..40)
        .map(|i| (i as u64, synthetic_vector(100 + i as u64, DIM)))
        .collect();
    let base_index =
        DiskAnnIndex::build(DIM, VectorDistance::Euclidean, entries, config, None).unwrap();
    let path = temp_path("edge_cases");
    let file = write_and_open_diskann(&base_index, 1, &path);

    // 1. Tight memory budget is refused cleanly.
    let bound = DiskAnnIndex::build_memory_bound_incremental(40, 35, 5, DIM, config).unwrap();
    let tight = DiskAnnBuildConfig {
        max_working_bytes: bound - 1,
        ..config
    };
    let mut base_targets: Vec<Option<u64>> = (0..35).map(|i| Some(i as u64)).collect();
    base_targets.resize(40, None);
    let inserts: Vec<(u64, Vec<f32>)> = (35..40)
        .map(|i| (i as u64, synthetic_vector(500 + i as u64, DIM)))
        .collect();
    let err = DiskAnnIndex::merge_incremental(
        file.base_source(),
        &base_targets,
        inserts.clone(),
        tight,
        None,
    )
    .unwrap_err();
    assert!(matches!(
        err,
        ProjectionError::ResourceBudgetExceeded { .. }
    ));

    // 2. Pre-cancelled task stops cleanly without building.
    let ctx = RuntimeTaskContext::default();
    ctx.cancellation().cancel();
    let cancelled = DiskAnnIndex::merge_incremental(
        file.base_source(),
        &base_targets,
        inserts,
        config,
        Some(&ctx),
    )
    .unwrap_err();
    assert!(matches!(cancelled, ProjectionError::Cancelled(_)));

    // 3. Deleting 100% of base slots rebuilds cleanly from inserted vectors only.
    let all_deleted = vec![None; 40];
    let only_new: Vec<(u64, Vec<f32>)> = (0..5)
        .map(|i| (i as u64, synthetic_vector(700 + i as u64, DIM)))
        .collect();
    let rebuilt =
        DiskAnnIndex::merge_incremental(file.base_source(), &all_deleted, only_new, config, None)
            .unwrap();
    assert_eq!(rebuilt.len(), 5);

    // 4. Empty output (all deleted, zero inserted) returns a valid empty graph.
    let empty =
        DiskAnnIndex::merge_incremental(file.base_source(), &all_deleted, Vec::new(), config, None)
            .unwrap();
    assert_eq!(empty.len(), 0);
    assert_eq!(empty.entry_point(), None);

    drop(file);
    std::fs::remove_file(&path).unwrap();
}

#[test]
fn incremental_merge_deleting_slot_zero_and_pruning_base_keeps_valid_neighbors() {
    const DIM: usize = 4;
    let config = DiskAnnBuildConfig {
        max_degree: 4,
        build_beam: 8,
        alpha: 1.2,
        lsg: None,
        max_working_bytes: 16 << 20,
        ..Default::default()
    };
    let entries: Vec<(u64, Vec<f32>)> = (0..12)
        .map(|i| (i as u64, synthetic_vector(900 + i as u64, DIM)))
        .collect();
    let base_index =
        DiskAnnIndex::build(DIM, VectorDistance::Cosine, entries.clone(), config, None).unwrap();
    let base_path = temp_path("slot0_base");
    let base_file = write_and_open_diskann(&base_index, 1, &base_path);

    // 1. Delete slot 0 and insert clones of live slot 1 so `append_reverse_links`
    //    prunes compacted slot 0 (which previously had stale `successor[0] == 0`).
    let mut targets: Vec<Option<u64>> = vec![None];
    targets.extend((0..11).map(|i| Some(i as u64)));
    let inserts: Vec<(u64, Vec<f32>)> = (0..8)
        .map(|i| ((11 + i) as u64, entries[1].1.clone()))
        .collect();
    let merged_del =
        DiskAnnIndex::merge_incremental(base_file.base_source(), &targets, inserts, config, None)
            .unwrap();
    let del_path = temp_path("slot0_del_merged");
    let reopened_del = write_and_open_diskann(&merged_del, 2, &del_path);
    assert_eq!(reopened_del.len(), 19);
    drop(reopened_del);
    std::fs::remove_file(&del_path).unwrap();

    // 2. Zero deletions + inserting clones of slot 0 so `append_reverse_links`
    //    prunes base slot 0 when `consolidate_deletes` did not run.
    let keep_all: Vec<Option<u64>> = (0..12).map(|i| Some(i as u64)).collect();
    let inserts_zero: Vec<(u64, Vec<f32>)> = (0..8)
        .map(|i| ((12 + i) as u64, entries[0].1.clone()))
        .collect();
    let merged_keep = DiskAnnIndex::merge_incremental(
        base_file.base_source(),
        &keep_all,
        inserts_zero,
        config,
        None,
    )
    .unwrap();
    let keep_path = temp_path("slot0_keep_merged");
    let reopened_keep = write_and_open_diskann(&merged_keep, 3, &keep_path);
    assert_eq!(reopened_keep.len(), 20);
    drop(reopened_keep);
    std::fs::remove_file(&keep_path).unwrap();

    drop(base_file);
    std::fs::remove_file(&base_path).unwrap();
}

#[test]
fn incremental_merge_float16_hdann003_matches_full_rebuild_recall() {
    let dim = 32usize;
    let base_count = 160usize;
    let insert_count = 40usize;
    let deleted_count = 16usize;
    let config = DiskAnnBuildConfig {
        max_degree: 16,
        build_beam: 32,
        alpha: 1.2,
        ..Default::default()
    };
    let base_vectors: Vec<Vec<f32>> = (0..base_count)
        .map(|i| synthetic_vector(i as u64, dim))
        .collect();
    let base_entries: Vec<(u64, Vec<f32>)> = base_vectors
        .iter()
        .enumerate()
        .map(|(i, v)| (i as u64, v.clone()))
        .collect();
    let base_index =
        DiskAnnIndex::build(dim, VectorDistance::Cosine, base_entries, config, None).unwrap();

    // Write base as HDANN003 (Float16 + embedded RaBitQ).
    let rq_stage = temp_path("f16_inc_rq");
    let rq_cfg = crate::ProjectionBuildConfig::new(dim, crate::ProjectionIdentity::new(1))
        .with_bit_width(crate::RaBitQBitWidth::Four)
        .with_segment_rows(64);
    let mut rw = crate::ProjectionWriter::create_staged(&rq_stage, rq_cfg).unwrap();
    for (i, v) in base_vectors.iter().enumerate() {
        rw.push(i as u64, v).unwrap();
    }
    let (rq_path, _) = rw.finish_staged().unwrap();
    let mut rq_file = std::fs::File::open(&rq_path).unwrap();
    let rq_len = rq_file.metadata().unwrap().len();
    let base_path = temp_path("f16_inc_base");
    let base_id = DiskAnnArtifactIdentity {
        source_digest: [7u8; 32],
        binding_digest: [42u8; 32],
        source_epoch: 1,
        generation: 1,
    };
    {
        let mut out = std::fs::File::create(&base_path).unwrap();
        base_index
            .write_f16_artifact_with_rabitq(&mut out, base_id, &mut rq_file, rq_len, None)
            .unwrap();
        out.sync_all().unwrap();
    }
    drop(rq_file);
    let _ = std::fs::remove_file(&rq_path);

    let base_file = {
        #[cfg(feature = "storage-io")]
        let file = hawdb_storage::file_io::File::open(&base_path).unwrap();
        #[cfg(not(feature = "storage-io"))]
        let file = std::fs::File::open(&base_path).unwrap();
        FileDiskAnn::open_file(file, base_id).unwrap()
    };
    assert_eq!(base_file.metadata().scalar_type, DiskAnnScalarType::Float16);

    // Delete first `deleted_count` slots and insert `insert_count` new vectors.
    let mut targets = Vec::with_capacity(base_count);
    let mut live_vectors = Vec::new();
    for (i, v) in base_vectors.iter().enumerate() {
        if i < deleted_count {
            targets.push(None);
        } else {
            targets.push(Some(live_vectors.len() as u64));
            live_vectors.push(v.clone());
        }
    }
    let mut inserted = Vec::with_capacity(insert_count);
    let mut full_entries: Vec<(u64, Vec<f32>)> = live_vectors
        .iter()
        .enumerate()
        .map(|(i, v)| (i as u64, v.clone()))
        .collect();
    for j in 0..insert_count {
        let v = synthetic_vector(10_000 + j as u64, dim);
        let id = live_vectors.len() as u64;
        inserted.push((id, v.clone()));
        full_entries.push((id, v.clone()));
        live_vectors.push(v);
    }

    let merged =
        DiskAnnIndex::merge_incremental(base_file.base_source(), &targets, inserted, config, None)
            .expect("HDANN003 incremental merge succeeds");
    let rebuilt =
        DiskAnnIndex::build(dim, VectorDistance::Cosine, full_entries, config, None).unwrap();

    let queries: Vec<Vec<f32>> = (0..20).map(|q| synthetic_vector(50_000 + q, dim)).collect();
    let inc_recall = recall_at_k(&merged, &live_vectors, &queries, 10, 48);
    let full_recall = recall_at_k(&rebuilt, &live_vectors, &queries, 10, 48);
    assert!(
        inc_recall + 0.05 >= full_recall,
        "HDANN003 incremental recall@10 {inc_recall:.4} lagged full rebuild {full_recall:.4}"
    );
    assert!(inc_recall >= 0.85, "inc_recall too low: {inc_recall:.4}");

    drop(base_file);
    std::fs::remove_file(&base_path).unwrap();
}
