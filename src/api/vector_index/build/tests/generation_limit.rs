// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

//! The caller's generation size bound and reopen verification (#3216).

use super::*;

const OPTION: &str = "VectorIndexBuildOptions.max_generation_bytes";

fn populated(fixture: &Fixture, rows: i64) -> Database {
    let mut db = fixture.database();
    db.query_sql("CREATE TABLE vectors (id BIGINT PRIMARY KEY, embedding VECTOR(2))")
        .unwrap();
    for id in 0..rows {
        insert(&mut db, id);
    }
    db
}

fn insert(db: &mut Database, id: i64) {
    db.query_sql_with_params(
        "INSERT INTO vectors (id, embedding) VALUES ($1, $2)",
        &[
            Value::Int(id),
            Value::Vector(Vector::new(&[1.0, 0.0]).unwrap()),
        ],
    )
    .unwrap();
}

fn bounded(bytes: u64) -> VectorIndexBuildOptions {
    VectorIndexBuildOptions {
        max_generation_bytes: NonZeroU64::new(bytes),
        ..Default::default()
    }
}

#[test]
fn vector_index_over_the_generation_bound_names_the_option_and_keeps_the_old_index() {
    let fixture = Fixture::new();
    let mut db = populated(&fixture, 16);
    // Small enough to stop at the temporary file, then at the published total.
    for (name, bytes) in [("spool", 256), ("total", 4096)] {
        let error = db
            .create_vector_index(
                name,
                &sql_field(),
                fixture.0.join(name),
                registration(),
                bounded(bytes),
            )
            .expect_err("build above the bound")
            .to_string();
        assert!(error.contains(OPTION), "{bytes}: {error}");
    }
    let mut consumer = db
        .create_vector_index(
            "kept",
            &sql_field(),
            fixture.0.join("kept"),
            registration(),
            Default::default(),
        )
        .unwrap();
    insert(&mut db, 16);
    for error in [
        db.rebuild_vector_index(&mut consumer, bounded(4096))
            .unwrap_err(),
        db.catch_up_vector_index(&mut consumer, bounded(4096))
            .unwrap_err(),
    ] {
        assert!(error.to_string().contains(OPTION), "{error}");
    }
    assert_eq!(consumer.document_count().unwrap(), 16);
    db.catch_up_vector_index(&mut consumer, Default::default())
        .unwrap();
    assert_eq!(consumer.document_count().unwrap(), 17);
}

#[test]
fn vector_index_reopen_refuses_truncated_and_altered_artifacts() {
    let fixture = Fixture::new();
    let mut db = populated(&fixture, 16);
    let directory = fixture.0.join("damaged");
    drop(
        db.create_vector_index(
            "damaged",
            &sql_field(),
            &directory,
            registration(),
            Default::default(),
        )
        .unwrap(),
    );
    drop(db);
    let artifact = files_below(&directory)
        .into_iter()
        .max_by_key(|path| std::fs::metadata(path).unwrap().len())
        .unwrap();
    let original = std::fs::read(&artifact).unwrap();
    let mut altered = original.clone();
    *altered.last_mut().unwrap() ^= 1;
    let mut longer = original.clone();
    longer.push(0);
    let open = || {
        fixture
            .database()
            .open_search_projection_consumer(
                &SearchProjectionConsumerId::new("damaged").unwrap(),
                &directory,
            )
            .map(|consumer| consumer.document_count().unwrap())
    };
    for damaged in [&original[..original.len() - 1], &altered, &longer] {
        std::fs::write(&artifact, damaged).unwrap();
        let error = open().expect_err("damaged artifact");
        assert!(
            matches!(
                error,
                crate::SearchProjectionConsumerError::RebuildRequired(
                    crate::SearchProjectionConsumerRebuildReason::CheckpointMismatch
                )
            ),
            "{} bytes: {error}",
            damaged.len()
        );
    }
    std::fs::write(&artifact, &original).unwrap();
    assert_eq!(open().unwrap(), 16);
}

#[test]
fn vector_index_reopen_short_of_memory_says_how_much_and_needs_no_rebuild() {
    let fixture = Fixture::new();
    let mut db = populated(&fixture, 2000);
    let directory = fixture.0.join("large");
    drop(
        db.create_vector_index(
            "large",
            &sql_field(),
            &directory,
            registration(),
            Default::default(),
        )
        .unwrap(),
    );
    drop(db);
    let mut db = fixture.database();
    let id = SearchProjectionConsumerId::new("large").unwrap();
    let task = |bytes| {
        hawdb_core::RuntimeTaskContext::default()
            .with_memory_reservation(hawdb_core::RuntimeMemoryReservation::new(bytes, bytes))
    };
    let error = db
        .open_search_projection_consumer_with_task(&id, &directory, task(2 << 20))
        .expect_err("reopen within 2 MiB")
        .to_string();
    for part in ["needs at least ", "was given 2097152", "memory_bytes"] {
        assert!(error.contains(part), "{error}");
    }
    let consumer = db
        .open_search_projection_consumer_with_task(&id, &directory, task(64 << 20))
        .unwrap();
    assert_eq!(consumer.document_count().unwrap(), 2000);
    assert_eq!(distances(&mut db, &consumer).len(), 8);
    // Refreshing an index this large needs more than a small build budget too.
    let mut consumer = consumer;
    insert(&mut db, 2000);
    let small = VectorIndexBuildOptions {
        memory_bytes: NonZeroUsize::new(2 << 20).unwrap(),
        ..Default::default()
    };
    let error = db
        .catch_up_vector_index(&mut consumer, small)
        .unwrap_err()
        .to_string();
    assert!(
        error.contains("VectorIndexBuildOptions.memory_bytes"),
        "{error}"
    );
    db.catch_up_vector_index(&mut consumer, Default::default())
        .unwrap();
    assert_eq!(consumer.document_count().unwrap(), 2001);
}

fn files_below(directory: &std::path::Path) -> Vec<PathBuf> {
    std::fs::read_dir(directory)
        .unwrap()
        .flat_map(|entry| {
            let path = entry.unwrap().path();
            if path.is_dir() {
                files_below(&path)
            } else {
                vec![path]
            }
        })
        .collect()
}

#[test]
fn unset_generation_bound_is_derived_from_rows_dimension_and_the_current_size() {
    const FLOOR: u64 = 256 << 20;
    let options = VectorIndexBuildOptions::default();
    let derived = |rows, dimension| options.estimated_generation_bytes(rows, dimension).get();
    assert_eq!(derived(1_000, 768), FLOOR);
    assert_eq!(derived(100_000, 768), 100_000 * (768 * 5 + 512) * 2);
    // No more rows than the build admits, and an unknown count assumes that many.
    assert_eq!(derived(1_000_000, 768), derived(100_000, 768));
    assert_eq!(derived(0, 768), derived(100_000, 768));
    assert_eq!(grown_generation_bytes(1).get(), FLOOR);
    assert_eq!(grown_generation_bytes(400 << 20).get(), 800 << 20);
}

#[test]
fn an_exceeded_caller_bound_says_the_caller_set_it() {
    let fixture = Fixture::new();
    let mut db = populated(&fixture, 16);
    let error = db
        .create_vector_index(
            "index",
            &sql_field(),
            fixture.0.join("index"),
            registration(),
            bounded(4096),
        )
        .expect_err("build above the bound")
        .to_string();
    assert!(
        error.contains("the limit of 4096 bytes was set by the caller"),
        "{error}"
    );
}

#[test]
fn an_exceeded_derived_bound_says_it_was_derived() {
    let error = HawDBError::from(hawdb_core::ResourceBudgetError {
        resource: hawdb_core::ResourceBudgetKind::SpillBytes,
        scope: hawdb_core::ResourceBudgetScope::Operator,
        owner: "vector index generation".into(),
        memory_class: None,
        retryable: false,
        requested: 4097,
        used: 0,
        budget: 4096,
        budget_option: hawdb_core::ResourceBudgetOption::VectorIndexBuildOptionsMaxGenerationBytes,
        message: "too large".into(),
    });
    let error = name_generation_limit(VectorIndexBuildError::Query(error), true).to_string();
    assert!(
        error.contains("the limit of 4096 bytes was derived because the option is unset"),
        "{error}"
    );
}

#[test]
fn consumer_status_reports_the_reopen_memory_this_process_saw() {
    let fixture = Fixture::new();
    let mut db = populated(&fixture, 16);
    let mut consumer = db
        .create_vector_index(
            "index",
            &sql_field(),
            fixture.0.join("index"),
            registration(),
            Default::default(),
        )
        .unwrap();
    let id = consumer.id().clone();
    let seen = |db: &Database| {
        db.search_projection_consumer_status(&id)
            .unwrap()
            .reopen_memory_at_least_bytes
    };
    let created = seen(&db).expect("seen at create");
    assert!(created > 0);
    insert(&mut db, 16);
    db.catch_up_vector_index(&mut consumer, Default::default())
        .unwrap();
    // A second layer adds its own descriptor.
    assert!(seen(&db).unwrap() > created);
    let after_catch_up = seen(&db);
    drop(consumer);
    drop(db);
    let mut db = fixture.database();
    assert_eq!(seen(&db), None);
    let _consumer = db
        .open_search_projection_consumer(&id, fixture.0.join("index"))
        .unwrap();
    assert_eq!(seen(&db), after_catch_up);
}
