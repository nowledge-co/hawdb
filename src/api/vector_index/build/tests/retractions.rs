// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

//! Unfiltered queries over a generation with superseded vectors (#3257).

use super::*;

const DIMENSION: usize = 8;

fn embedding(seed: u64) -> Vec<f32> {
    let mut state = seed.wrapping_mul(0x9e37_79b9_7f4a_7c15) | 1;
    (0..DIMENSION)
        .map(|_| {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            (state % 2001) as f32 / 1000.0 - 1.0
        })
        .collect()
}

fn put(db: &mut Database, sql: &str, id: i64, vector: &[f32]) {
    db.query_sql_with_params(
        sql,
        &[Value::Int(id), Value::Vector(Vector::new(vector).unwrap())],
    )
    .unwrap();
}

const INSERT: &str = "INSERT INTO vectors (id, embedding) VALUES ($1, $2)";
const UPDATE: &str = "UPDATE vectors SET embedding = $2 WHERE id = $1";

/// The ten nearest distances the index returns must be those of the live rows.
fn assert_matches_live_rows(
    db: &mut Database,
    consumer: &SearchProjectionConsumer,
    live: &BTreeMap<i64, Vec<f32>>,
) {
    let permit = db
        .search_projection_consumer_read_permit(
            RuntimeWorkRequest::foreground_query(64 << 20, 1 << 20).with_io_wave_slots(1),
        )
        .unwrap();
    let read = db
        .begin_read_transaction()
        .unwrap()
        .bind_vector_index(consumer, &permit)
        .unwrap();
    for query in (1000..1008).map(embedding) {
        let output = read
            .query_candidates(
                &permit,
                Default::default(),
                &query,
                NonZeroUsize::new(100).unwrap(),
                NonZeroUsize::new(10).unwrap(),
            )
            .unwrap();
        assert_eq!(output.report().backend, "diskann");
        let found: Vec<f64> = output.hits().iter().map(|hit| hit.distance).collect();
        let mut expected: Vec<f64> = live
            .values()
            .map(|vector| {
                VectorDistance::Cosine
                    .distance_slices_with_work(&query, vector, || Ok(()))
                    .unwrap()
            })
            .collect();
        expected.sort_by(f64::total_cmp);
        expected.truncate(10);
        assert_eq!(found.len(), expected.len());
        for (found, expected) in found.iter().zip(&expected) {
            assert!((found - expected).abs() < 1e-6, "{found} != {expected}");
        }
    }
}

#[test]
fn unfiltered_query_returns_only_live_vectors_however_many_are_superseded() {
    let fixture = Fixture::new();
    let mut db = fixture.database();
    db.query_sql("CREATE TABLE vectors (id BIGINT PRIMARY KEY, embedding VECTOR(8))")
        .unwrap();
    let mut live = BTreeMap::new();
    for id in 0..400 {
        let vector = embedding(id as u64);
        put(&mut db, INSERT, id, &vector);
        live.insert(id, vector);
    }
    let mut consumer = db
        .create_vector_index(
            "index",
            &sql_field(),
            fixture.0.join("index"),
            SearchProjectionConsumerOptions::new(NonZeroU64::new(10_000).unwrap()),
            Default::default(),
        )
        .unwrap();

    for id in 0..20 {
        db.query_sql_with_params("DELETE FROM vectors WHERE id = $1", &[Value::Int(id)])
            .unwrap();
        live.remove(&id);
    }
    for id in (20..40).chain(400..420) {
        let vector = embedding(id as u64 + 5000);
        put(&mut db, if id < 400 { UPDATE } else { INSERT }, id, &vector);
        live.insert(id, vector);
    }
    db.catch_up_vector_index(&mut consumer, Default::default())
        .unwrap();
    assert_matches_live_rows(&mut db, &consumer, &live);

    // Most of both layers is now hidden, and a third layer is all that many
    // queries can answer from.
    for id in 40..390 {
        db.query_sql_with_params("DELETE FROM vectors WHERE id = $1", &[Value::Int(id)])
            .unwrap();
        live.remove(&id);
    }
    db.catch_up_vector_index(&mut consumer, Default::default())
        .unwrap();
    assert_matches_live_rows(&mut db, &consumer, &live);

    let id = consumer.id().clone();
    drop(consumer);
    drop(db);
    let mut db = fixture.database();
    let consumer = db
        .open_search_projection_consumer(&id, fixture.0.join("index"))
        .unwrap();
    assert_matches_live_rows(&mut db, &consumer, &live);
}
