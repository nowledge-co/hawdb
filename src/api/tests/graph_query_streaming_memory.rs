// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

//! End-to-end Cypher and embedded API regression tests for Phase 1 graph query
//! streaming and memory optimizations (#2341).

use super::*;
#[cfg(feature = "nowledge-integration")]
use crate::embedded_store::{
    EmbeddedGraph, EmbeddedReadOptions, EmbeddedStore, EmbeddedStoreHandle, GraphMode,
};
use crate::executor::ExecutionMemoryConfig;
use std::num::{NonZeroU64, NonZeroUsize};

fn nz(bytes: usize) -> NonZeroUsize {
    NonZeroUsize::new(bytes).unwrap()
}

#[test]
fn dead_slot_pruning_and_extended_property_pruning_reduce_peak_blocking_memory() {
    let dir = unique_test_dir("graph-streaming-dead-slots");
    let mut db = Database::new_with_config(DatabaseConfig {
        execution_memory: ExecutionMemoryConfig {
            blocking_operator_bytes: nz(48 * 1024),
            batch_rows: nz(16),
            spill_directory: dir.clone(),
            min_spill_free_bytes: NonZeroU64::MIN,
            ..ExecutionMemoryConfig::default()
        },
        ..DatabaseConfig::default()
    });
    let wide = "W".repeat(8 * 1024);
    for id in 0..48i64 {
        db.query_with_params(
            "CREATE (:Article {id: $id, topic: $topic, body: $body})",
            &BTreeMap::from([
                ("id".into(), Value::Int(id)),
                ("topic".into(), Value::Int(id % 12)),
                ("body".into(), Value::String(wide.clone())),
            ]),
        )
        .unwrap();
    }
    // 48 * 8 KiB = 384 KiB of wide bodies; only `topic` is projected before DISTINCT.
    let analyzed = db
        .explain_analyze_query("MATCH (a:Article) RETURN DISTINCT a.topic AS topic ORDER BY topic")
        .unwrap();
    let mut topics: Vec<i64> = analyzed
        .output
        .rows
        .iter()
        .map(|row| match row.get("topic") {
            Some(Value::Int(v)) => *v,
            other => panic!("unexpected topic: {other:?}"),
        })
        .collect();
    topics.sort_unstable();
    assert_eq!(topics, (0..12).collect::<Vec<_>>());
    for report in &analyzed.execution_profile.blocking_operator_memory_reports {
        assert_eq!(
            report.spill_run_count, 0,
            "operator {} unexpectedly spilled with dead-slot + property pruning",
            report.operator
        );
        assert!(
            report.peak_tracked_bytes < 24 * 1024,
            "operator {} peak {} too high",
            report.operator,
            report.peak_tracked_bytes
        );
    }
    drop(db);
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn late_materialization_defers_wide_return_bodies_above_topn_and_limit() {
    let dir = unique_test_dir("graph-streaming-late-mat");
    let mut db = Database::new_with_config(DatabaseConfig {
        execution_memory: ExecutionMemoryConfig {
            // 60 edges * (8 KiB + 8 KiB) = ~960 KiB of bodies if hydrated before TopN.
            // Late materialization keeps only IDs + score inside TopN (< 32 KiB)
            // and hydrates `body` only for the 5 surviving rows.
            blocking_operator_bytes: nz(48 * 1024),
            batch_rows: nz(16),
            spill_directory: dir.clone(),
            min_spill_free_bytes: NonZeroU64::MIN,
            ..ExecutionMemoryConfig::default()
        },
        ..DatabaseConfig::default()
    });
    for id in 0..60i64 {
        let body = format!("body-{id:04}-{}", "B".repeat(8 * 1024));
        db.query_with_params(
            "CREATE (:Item {id: $id, score: $score, body: $body})",
            &BTreeMap::from([
                ("id".into(), Value::Int(id)),
                ("score".into(), Value::Int(id * 10)),
                ("body".into(), Value::String(body)),
            ]),
        )
        .unwrap();
    }
    for id in 0..59i64 {
        db.query_with_params(
            "MATCH (a:Item {id: $src}), (b:Item {id: $dst}) CREATE (a)-[:REL {note: $note}]->(b)",
            &BTreeMap::from([
                ("src".into(), Value::Int(id)),
                ("dst".into(), Value::Int(id + 1)),
                (
                    "note".into(),
                    Value::String(format!("edge-{id:04}-{}", "E".repeat(4096))),
                ),
            ]),
        )
        .unwrap();
    }

    // 1. TopNExec late materialization with wide node & relationship bodies.
    let topn = db
        .explain_analyze_query(
            "MATCH (a:Item)-[r:REL]->(b:Item) \
             RETURN a.id AS aid, b.score AS bscore, a.body AS abody, b.body AS bbody, r.note AS rnote \
             ORDER BY b.score DESC LIMIT 5",
        )
        .unwrap();
    assert_eq!(topn.output.rows.len(), 5);
    for (idx, row) in topn.output.rows.iter().enumerate() {
        let expected_dst = 59 - idx as i64;
        let expected_src = expected_dst - 1;
        assert_eq!(row.get("aid"), Some(&Value::Int(expected_src)));
        assert_eq!(row.get("bscore"), Some(&Value::Int(expected_dst * 10)));
        assert_eq!(
            row.get("abody"),
            Some(&Value::String(format!(
                "body-{expected_src:04}-{}",
                "B".repeat(8 * 1024)
            )))
        );
        assert_eq!(
            row.get("bbody"),
            Some(&Value::String(format!(
                "body-{expected_dst:04}-{}",
                "B".repeat(8 * 1024)
            )))
        );
        assert_eq!(
            row.get("rnote"),
            Some(&Value::String(format!(
                "edge-{expected_src:04}-{}",
                "E".repeat(4096)
            )))
        );
    }
    for report in &topn.execution_profile.blocking_operator_memory_reports {
        assert_eq!(
            report.spill_run_count, 0,
            "TopN late materialization should avoid spill on {}",
            report.operator
        );
    }

    // 2. Finite LimitExec late materialization.
    let limited = db
        .query("MATCH (a:Item)-[:REL]->(b:Item) RETURN a.id AS aid, a.body AS abody, b.body AS bbody LIMIT 3")
        .unwrap();
    assert_eq!(limited.rows.len(), 3);
    for row in &limited.rows {
        let Some(Value::Int(aid)) = row.get("aid") else {
            panic!("expected int aid");
        };
        assert!(
            matches!(row.get("abody"), Some(Value::String(s)) if s.starts_with(&format!("body-{aid:04}-")))
        );
        assert!(
            matches!(row.get("bbody"), Some(Value::String(s)) if s.starts_with(&format!("body-{:04}-", aid + 1)))
        );
    }

    // 3. OPTIONAL MATCH with missing target (NULL) and whole-entity return.
    let optional = db
        .query(
            "MATCH (a:Item) WHERE a.id >= 58 \
             OPTIONAL MATCH (a)-[:REL]->(b:Item) \
             RETURN a.id AS aid, a AS anode, b.body AS bbody, b AS bnode \
             ORDER BY a.id DESC LIMIT 2",
        )
        .unwrap();
    assert_eq!(optional.rows.len(), 2);
    // Node 59 has no outgoing :REL edge -> b is NULL, a is fully hydrated.
    assert_eq!(optional.rows[0].get("aid"), Some(&Value::Int(59)));
    assert_eq!(optional.rows[0].get("bbody"), Some(&Value::Null));
    assert_eq!(optional.rows[0].get("bnode"), Some(&Value::Null));
    match optional.rows[0].get("anode") {
        Some(Value::Map(map)) => {
            assert_eq!(
                map.get("body"),
                Some(&Value::String(format!(
                    "body-0059-{}",
                    "B".repeat(8 * 1024)
                )))
            );
        }
        other => panic!("expected full node map for a, got {other:?}"),
    }
    // Node 58 connects to node 59 -> both a and b are fully hydrated.
    assert_eq!(optional.rows[1].get("aid"), Some(&Value::Int(58)));
    assert_eq!(
        optional.rows[1].get("bbody"),
        Some(&Value::String(format!(
            "body-0059-{}",
            "B".repeat(8 * 1024)
        )))
    );

    drop(db);
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn variable_length_trails_and_graph_match_optional_hash_join_preserve_semantics() {
    let dir = unique_test_dir("graph-streaming-varlen-join");
    let mut db = Database::new_with_config(DatabaseConfig {
        execution_memory: ExecutionMemoryConfig {
            blocking_operator_bytes: nz(64 * 1024),
            batch_rows: nz(8),
            spill_directory: dir.clone(),
            min_spill_free_bytes: NonZeroU64::MIN,
            ..ExecutionMemoryConfig::default()
        },
        ..DatabaseConfig::default()
    });
    let wide = "P".repeat(2048);
    for id in 0..24i64 {
        db.query_with_params(
            "CREATE (:Chain {id: $id, grp: $grp, payload: $payload})",
            &BTreeMap::from([
                ("id".into(), Value::Int(id)),
                ("grp".into(), Value::Int(id % 6)),
                ("payload".into(), Value::String(wide.clone())),
            ]),
        )
        .unwrap();
    }
    for id in 0..23i64 {
        db.query_with_params(
            "MATCH (a:Chain {id: $src}), (b:Chain {id: $dst}) CREATE (a)-[:NEXT {blob: $blob}]->(b)",
            &BTreeMap::from([
                ("src".into(), Value::Int(id)),
                ("dst".into(), Value::Int(id + 1)),
                ("blob".into(), Value::String(wide.clone())),
            ]),
        )
        .unwrap();
    }
    // Variable-length 1..3 hops over wide-property edges.
    let varlen = db
        .query("MATCH (a:Chain {id: 0})-[:NEXT*1..3]->(b:Chain) RETURN b.id AS bid ORDER BY bid")
        .unwrap();
    let bids: Vec<i64> = varlen
        .rows
        .iter()
        .map(|row| match row.get("bid") {
            Some(Value::Int(v)) => *v,
            other => panic!("unexpected bid: {other:?}"),
        })
        .collect();
    assert_eq!(bids, vec![1, 2, 3]);

    // Hash join with residual filter + wide bodies under tight budget.
    let joined = db
        .query(
            "MATCH (a:Chain), (b:Chain) \
             WHERE a.grp = b.grp AND a.id < b.id AND a.id < 6 \
             RETURN a.id AS aid, b.id AS bid ORDER BY aid, bid",
        )
        .unwrap();
    let mut expected = Vec::new();
    for a in 0..6i64 {
        for b in (a + 1)..24i64 {
            if a % 6 == b % 6 {
                expected.push((a, b));
            }
        }
    }
    let actual: Vec<(i64, i64)> = joined
        .rows
        .iter()
        .map(|row| match (row.get("aid"), row.get("bid")) {
            (Some(Value::Int(a)), Some(Value::Int(b))) => (*a, *b),
            other => panic!("unexpected pair: {other:?}"),
        })
        .collect();
    assert_eq!(actual, expected);

    // High-duplication COUNT/SUM/AVG(DISTINCT) under tight blocking budget.
    let agg = db
        .explain_analyze_query(
            "MATCH (c:Chain) \
             RETURN c.grp AS grp, \
                    COUNT(DISTINCT c.payload) AS dcnt, \
                    SUM(DISTINCT c.grp) AS dsum \
             ORDER BY grp",
        )
        .unwrap();
    assert_eq!(agg.output.rows.len(), 6);
    for (idx, row) in agg.output.rows.iter().enumerate() {
        let g = idx as i64;
        assert_eq!(row.get("grp"), Some(&Value::Int(g)));
        assert_eq!(row.get("dcnt"), Some(&Value::Int(1)));
        assert_eq!(row.get("dsum"), Some(&Value::Int(g)));
    }
    drop(db);
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn ordered_range_index_distinct_and_aggregate_stream_without_spill() {
    let dir = unique_test_dir("graph-streaming-ordered-range");
    let mut db = Database::new_with_config(DatabaseConfig {
        execution_memory: ExecutionMemoryConfig {
            blocking_operator_bytes: nz(32 * 1024),
            batch_rows: nz(16),
            spill_directory: dir.clone(),
            min_spill_free_bytes: NonZeroU64::MIN,
            ..ExecutionMemoryConfig::default()
        },
        ..DatabaseConfig::default()
    });
    db.query("CREATE RANGE INDEX ON :Obs(bucket)").unwrap();
    for id in 0..200i64 {
        db.query_with_params(
            "CREATE (:Obs {id: $id, bucket: $bucket, val: $val})",
            &BTreeMap::from([
                ("id".into(), Value::Int(id)),
                ("bucket".into(), Value::Int(id % 25)),
                ("val".into(), Value::Int(1)),
            ]),
        )
        .unwrap();
    }
    let distinct_res = db
        .explain_analyze_query(
            "MATCH (o:Obs) WHERE o.bucket >= 0 RETURN DISTINCT o.bucket AS bucket",
        )
        .unwrap();
    let mut buckets: Vec<i64> = distinct_res
        .output
        .rows
        .iter()
        .map(|row| match row.get("bucket") {
            Some(Value::Int(v)) => *v,
            other => panic!("unexpected bucket: {other:?}"),
        })
        .collect();
    buckets.sort_unstable();
    assert_eq!(buckets, (0..25).collect::<Vec<_>>());
    for report in &distinct_res
        .execution_profile
        .blocking_operator_memory_reports
    {
        assert_eq!(report.spill_run_count, 0);
    }

    let agg_res = db
        .explain_analyze_query(
            "MATCH (o:Obs) WHERE o.bucket >= 0 RETURN o.bucket AS bucket, COUNT(*) AS cnt",
        )
        .unwrap();
    assert_eq!(agg_res.output.rows.len(), 25);
    for row in &agg_res.output.rows {
        assert_eq!(row.get("cnt"), Some(&Value::Int(8)));
    }
    for report in &agg_res.execution_profile.blocking_operator_memory_reports {
        assert_eq!(report.spill_run_count, 0);
    }
    drop(db);
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn incremental_streaming_apis_deliver_rows_before_completion_and_enforce_caps() {
    let mut db = Database::new_with_config(DatabaseConfig {
        execution_memory: ExecutionMemoryConfig {
            batch_rows: nz(2),
            ..ExecutionMemoryConfig::default()
        },
        ..DatabaseConfig::default()
    });
    for id in 0..10i64 {
        db.query_with_params(
            "CREATE (:RowItem {id: $id, text: $text})",
            &BTreeMap::from([
                ("id".into(), Value::Int(id)),
                (
                    "text".into(),
                    Value::String(format!("payload-{id:02}-{}", "Z".repeat(64))),
                ),
            ]),
        )
        .unwrap();
    }

    let query = "MATCH (r:RowItem) RETURN r.id AS id, r.text AS text";
    let params = BTreeMap::new();

    // 1. DatabaseReadTransaction::query_with_params_streaming_incremental
    {
        let mut tx = db.begin_read_transaction().unwrap();
        let mut seen = Vec::new();
        let report = tx
            .query_with_params_streaming_incremental(
                query,
                &params,
                QueryStreamOptions {
                    max_rows: Some(10),
                    max_payload_bytes: Some(64 * 1024),
                },
                |row| {
                    seen.push(row.get("id").unwrap().clone());
                    Ok(())
                },
            )
            .unwrap();
        assert!(report.fully_streamed);
        assert_eq!(report.output_rows, 10);
        assert_eq!(seen.len(), 10);

        // Enforce max_rows fail-closed AFTER delivering the valid prefix (unlike Validated).
        let mut inc_delivered = 0usize;
        let inc_err = tx
            .query_with_params_streaming_incremental(
                query,
                &params,
                QueryStreamOptions {
                    max_rows: Some(3),
                    max_payload_bytes: Some(64 * 1024),
                },
                |_| {
                    inc_delivered += 1;
                    Ok(())
                },
            )
            .unwrap_err();
        assert!(inc_err.to_string().contains("max_rows") || inc_err.to_string().contains("row"));
        assert_eq!(inc_delivered, 3);

        // Default query_with_params_streaming retains StreamDelivery::Validated (0 rows delivered on violation).
        let mut val_delivered = 0usize;
        let _ = tx
            .query_with_params_streaming(
                query,
                &params,
                QueryStreamOptions {
                    max_rows: Some(3),
                    max_payload_bytes: Some(64 * 1024),
                },
                |_| {
                    val_delivered += 1;
                    Ok(())
                },
            )
            .unwrap_err();
        assert_eq!(val_delivered, 0);

        // 2. DatabaseReadTransaction::query_with_params_streaming_ref_incremental
        let mut ref_ids = Vec::new();
        let ref_report = tx
            .query_with_params_streaming_ref_incremental(
                query,
                &params,
                QueryStreamOptions {
                    max_rows: Some(10),
                    max_payload_bytes: Some(64 * 1024),
                },
                |row_ref| {
                    ref_ids.push(row_ref.get("id").unwrap().to_owned_value());
                    Ok(())
                },
            )
            .unwrap();
        assert!(ref_report.fully_streamed);
        assert_eq!(ref_report.output_rows, 10);
        assert_eq!(ref_ids.len(), 10);

        // Enforce max_payload_bytes on borrowed incremental stream.
        let mut ref_delivered = 0usize;
        let _ = tx
            .query_with_params_streaming_ref_incremental(
                query,
                &params,
                QueryStreamOptions {
                    max_rows: Some(10),
                    max_payload_bytes: Some(256),
                },
                |_| {
                    ref_delivered += 1;
                    Ok(())
                },
            )
            .unwrap_err();
        assert!(ref_delivered < 10);
    }

    // 3. EmbeddedStoreHandle::read_query_with_params_streaming_incremental
    #[cfg(feature = "nowledge-integration")]
    {
        let graph = EmbeddedGraph::from_database(db, GraphMode::WritableCutover);
        let handle = EmbeddedStoreHandle::new(EmbeddedStore::new(graph, None)).unwrap();

        let mut handle_rows = 0usize;
        let handle_report = handle
            .read_query_with_params_streaming_incremental(
                query,
                &params,
                &EmbeddedReadOptions {
                    max_rows: Some(10),
                    max_estimated_payload_bytes: Some(64 * 1024),
                },
                |_row| {
                    handle_rows += 1;
                    Ok(())
                },
            )
            .unwrap();
        assert!(handle_report.fully_streamed);
        assert_eq!(handle_report.output_rows, 10);
        assert_eq!(handle_rows, 10);

        // Incremental handle delivers prefix before failing on row cap; validated handle delivers 0.
        let mut handle_inc_prefix = 0usize;
        let _ = handle
            .read_query_with_params_streaming_incremental(
                query,
                &params,
                &EmbeddedReadOptions {
                    max_rows: Some(4),
                    max_estimated_payload_bytes: Some(64 * 1024),
                },
                |_| {
                    handle_inc_prefix += 1;
                    Ok(())
                },
            )
            .unwrap_err();
        assert_eq!(handle_inc_prefix, 4);

        let mut handle_val_prefix = 0usize;
        let _ = handle
            .read_query_with_params_streaming(
                query,
                &params,
                &EmbeddedReadOptions {
                    max_rows: Some(4),
                    max_estimated_payload_bytes: Some(64 * 1024),
                },
                |_| {
                    handle_val_prefix += 1;
                    Ok(())
                },
            )
            .unwrap_err();
        assert_eq!(handle_val_prefix, 0);

        let snapshot = handle.runtime_governor_snapshot().unwrap();
        assert_eq!(snapshot.active_foreground_tasks, 0);
        assert_eq!(snapshot.admitted_memory_bytes, 0);
    }
}

#[test]
fn graph_match_import_preserves_properties_and_topn_alias_collision_stays_exact() {
    let mut db = Database::new();
    for id in 0..8i64 {
        db.query_with_params(
            "CREATE (:Seed {id: $id, tag: $tag, score: $score, payload: $payload})",
            &BTreeMap::from([
                ("id".into(), Value::Int(id)),
                ("tag".into(), Value::String(format!("tag-{id}"))),
                ("score".into(), Value::Int(id * 10)),
                ("payload".into(), Value::String(format!("payload-{id}"))),
            ]),
        )
        .unwrap();
    }
    for id in 0..4i64 {
        db.query_with_params(
            "MATCH (a:Seed {id: $src}), (b:Seed {id: $dst}) CREATE (a)-[:LINKS]->(b)",
            &BTreeMap::from([
                ("src".into(), Value::Int(id)),
                ("dst".into(), Value::Int(id + 4)),
            ]),
        )
        .unwrap();
    }

    // Imported node variable `a` passes from an upstream projected scan into a
    // second MATCH (`GraphMatchExec` with imports); `a.tag` must remain decoded.
    let imported = db
        .query(
            "MATCH (a:Seed) WHERE a.id < 4 \
             WITH a \
             MATCH (a)-[:LINKS]->(b:Seed) \
             RETURN a.id AS aid, a.tag AS atag, b.id AS bid \
             ORDER BY aid",
        )
        .unwrap();
    assert_eq!(imported.rows.len(), 4);
    for (idx, row) in imported.rows.iter().enumerate() {
        let id = idx as i64;
        assert_eq!(row.get("aid"), Some(&Value::Int(id)));
        assert_eq!(row.get("atag"), Some(&Value::String(format!("tag-{id}"))));
        assert_eq!(row.get("bid"), Some(&Value::Int(id + 4)));
    }

    // Projection alias colliding with deferred native graph variable name `n`
    // under TopN must preserve both the aliased sort column and deferred payload.
    let aliased = db
        .query(
            "MATCH (n:Seed) \
             RETURN n.score AS n, n.payload AS payload \
             ORDER BY n DESC LIMIT 2",
        )
        .unwrap();
    assert_eq!(aliased.rows.len(), 2);
    assert_eq!(aliased.rows[0].get("n"), Some(&Value::Int(70)));
    assert_eq!(
        aliased.rows[0].get("payload"),
        Some(&Value::String("payload-7".into()))
    );
    assert_eq!(aliased.rows[1].get("n"), Some(&Value::Int(60)));
    assert_eq!(
        aliased.rows[1].get("payload"),
        Some(&Value::String("payload-6".into()))
    );
}

#[test]
fn ordered_collect_distinct_aggregates_spill_under_tight_budget() {
    let dir = unique_test_dir("graph-streaming-ordered-spill");
    let mut db = Database::new_with_config(DatabaseConfig {
        execution_memory: ExecutionMemoryConfig {
            blocking_operator_bytes: nz(16 * 1024),
            batch_rows: nz(8),
            spill_directory: dir.clone(),
            min_spill_free_bytes: NonZeroU64::MIN,
            ..ExecutionMemoryConfig::default()
        },
        ..DatabaseConfig::default()
    });
    db.query("CREATE INDEX ON :Bucket(bucket)").unwrap();

    // 40 rows across 8 buckets (5 distinct 1 KiB strings per bucket: each group
    // fits in 16 KiB while all 8 groups together exceed 16 KiB) over an ordered
    // range index scan on `bucket`. DISTINCT / COLLECT aggregates stay on the
    // spillable grouped aggregate path and produce exact results.
    for id in 0..40i64 {
        db.query_with_params(
            "CREATE (:Bucket {bucket: $bucket, blob: $blob})",
            &BTreeMap::from([
                ("bucket".into(), Value::Int(id % 8)),
                (
                    "blob".into(),
                    Value::String(format!("b-{id:02}-{}", "Z".repeat(1024))),
                ),
            ]),
        )
        .unwrap();
    }
    let distinct_agg = db
        .query(
            "MATCH (n:Bucket) WHERE n.bucket >= 0 \
             RETURN n.bucket AS bucket, COUNT(DISTINCT n.blob) AS dcnt \
             ORDER BY bucket",
        )
        .unwrap();
    assert_eq!(distinct_agg.rows.len(), 8);
    for (idx, row) in distinct_agg.rows.iter().enumerate() {
        assert_eq!(row.get("bucket"), Some(&Value::Int(idx as i64)));
        assert_eq!(row.get("dcnt"), Some(&Value::Int(5)));
    }

    drop(db);
    let _ = std::fs::remove_dir_all(&dir);
}
