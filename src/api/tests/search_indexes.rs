// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

//! Engine-owned SQL search indexes: DDL, synchronous maintenance, BM25
//! `text_search`, persistence, recovery and branch isolation, all through
//! SQL only (no host `SearchIndex` or projection mapper).

use super::*;
use hawdb_storage::relational::SearchIndexAnalyzer;

const SCHEMA: &str =
    "CREATE TABLE events (id BIGINT PRIMARY KEY, stream TEXT NOT NULL, seq BIGINT NOT NULL, text TEXT)";
const INDEX: &str =
    "CREATE SEARCH INDEX events_text ON events (text) WITH (analyzer = 'cjk_ngram')";
const SEARCH: &str =
    "SELECT id, score FROM text_search('events_text', $1, top_k => $2) AS e ORDER BY score DESC, id";

fn insert(db: &mut Database, id: i64, stream: &str, text: Option<&str>) {
    db.query_sql_with_params(
        "INSERT INTO events (id, stream, seq, text) VALUES ($1, $2, $3, $4)",
        &[
            Value::Int(id),
            Value::String(stream.into()),
            Value::Int(id * 10),
            text.map_or(Value::Null, |text| Value::String(text.into())),
        ],
    )
    .unwrap();
}

fn search(db: &mut Database, query: &str, top_k: i64) -> Vec<(i64, f64)> {
    db.query_sql_with_params(SEARCH, &[Value::String(query.into()), Value::Int(top_k)])
        .unwrap()
        .rows
        .iter()
        .map(|row| {
            let (Value::Int(id), Value::Float(score)) = (&row["id"], &row["score"]) else {
                panic!("unexpected text_search row {row:?}");
            };
            (*id, *score)
        })
        .collect()
}

fn ids(results: &[(i64, f64)]) -> Vec<i64> {
    results.iter().map(|(id, _)| *id).collect()
}

/// Brute-force BM25 over `SELECT * FROM events` with the same analyzer and
/// constants. Documents with no tokens are not part of the corpus.
fn oracle(db: &mut Database, query: &str, top_k: usize) -> Vec<(i64, f64)> {
    let mut ranked = ranked_oracle(db, query, None);
    ranked.truncate(top_k);
    ranked
}

/// Every matching document in rank order (score descending, then id), scored
/// with the whole corpus's statistics, keeping only rows of `stream` if set.
fn ranked_oracle(db: &mut Database, query: &str, stream: Option<&str>) -> Vec<(i64, f64)> {
    ranked_oracle_with_analyzer(db, SearchIndexAnalyzer::CjkNgram, query, stream)
}

fn ranked_oracle_with_analyzer(
    db: &mut Database,
    analyzer: SearchIndexAnalyzer,
    query: &str,
    stream: Option<&str>,
) -> Vec<(i64, f64)> {
    let rows = db.query_sql("SELECT id, stream, text FROM events").unwrap();
    let mut streams = BTreeMap::new();
    let documents = rows
        .rows
        .iter()
        .filter_map(|row| {
            let Value::String(text) = &row["text"] else {
                return None;
            };
            let tokens = analyzer.index_tokens(text);
            let Value::Int(id) = row["id"] else {
                unreachable!()
            };
            streams.insert(id, row["stream"].clone());
            (!tokens.is_empty()).then_some((id, tokens))
        })
        .collect::<Vec<_>>();
    if documents.is_empty() {
        return Vec::new();
    }
    let n = documents.len() as f64;
    let average = documents
        .iter()
        .map(|(_, tokens)| tokens.len())
        .sum::<usize>() as f64
        / n;
    let terms = analyzer.query_terms(query);
    let mut scores = BTreeMap::<i64, f64>::new();
    for term in &terms {
        let containing = documents
            .iter()
            .filter(|(_, tokens)| tokens.contains(term))
            .count() as f64;
        if containing == 0.0 {
            continue;
        }
        let idf = ((n - containing + 0.5) / (containing + 0.5)).ln_1p();
        for (id, tokens) in &documents {
            let tf = tokens.iter().filter(|token| *token == term).count() as f64;
            if tf > 0.0 {
                // The shared scorer's operations, in the same order.
                let norm = 1.2 * (1.0 - 0.75 + 0.75 * tokens.len() as f64 / average);
                *scores.entry(*id).or_insert(0.0) += idf * (tf * (1.2 + 1.0)) / (tf + norm);
            }
        }
    }
    let mut ranked = scores
        .into_iter()
        .filter(|(id, _)| stream.is_none_or(|stream| streams[id] == Value::String(stream.into())))
        .collect::<Vec<_>>();
    // Single-column BIGINT keys encode in numeric order for the ids used here.
    ranked.sort_by(|a, b| b.1.total_cmp(&a.1).then(a.0.cmp(&b.0)));
    ranked
}

fn assert_matches_oracle(db: &mut Database, query: &str) {
    let actual = search(db, query, 50);
    let expected = oracle(db, query, 50);
    assert_eq!(ids(&actual), ids(&expected), "query {query}");
    // The index evaluates the same floating-point operations in the same
    // term order as the oracle, so scores are bit-for-bit equal.
    for ((_, actual), (_, expected)) in actual.iter().zip(&expected) {
        assert_eq!(
            actual.to_bits(),
            expected.to_bits(),
            "{actual} != {expected}"
        );
    }
}

const QUERIES: &[&str] = &[
    "hawdb search",
    "bm25 index",
    "数据库",
    "搜索",
    "库",
    "release notes",
    "the",
    "东京タワー",
    "missing-term",
];

fn corpus(db: &mut Database) {
    db.query_sql(SCHEMA).unwrap();
    corpus_rows(db);
}

fn corpus_rows(db: &mut Database) {
    for (id, stream, text) in [
        (
            1,
            "a",
            Some("HawDB search index design: BM25 over SQL rows"),
        ),
        (2, "a", Some("我们需要一个支持中文搜索的数据库")),
        (
            3,
            "b",
            Some("Release notes for the BM25 index and the search API"),
        ),
        (4, "b", Some("数据库的全文搜索：BM25 与中文分词")),
        (5, "c", None),
        (6, "c", Some("东京タワー and 서울 are cities")),
        (7, "a", Some("the the the the the")),
        (8, "b", Some("...")),
    ] {
        insert(db, id, stream, text);
    }
}

#[test]
fn search_index_ranks_latin_and_cjk_text_exactly() {
    let mut db = Database::new();
    corpus(&mut db);
    db.query_sql(INDEX).unwrap();
    for query in QUERIES {
        assert_matches_oracle(&mut db, query);
    }
    let latin = search(&mut db, "BM25 search", 10);
    assert_eq!(ids(&latin)[..2], [1, 3]);
    assert!(latin.windows(2).all(|pair| pair[0].1 >= pair[1].1));
    assert!(latin.iter().all(|(_, score)| *score > 0.0));
    let mut chinese = ids(&search(&mut db, "数据库", 10));
    chinese.sort_unstable();
    assert_eq!(chinese, [2, 4]);
    assert_eq!(ids(&search(&mut db, "中文搜索", 1)).len(), 1);
    assert!(search(&mut db, "missing-term", 10).is_empty());
    assert!(search(&mut db, "  ", 10).is_empty());
}

#[test]
fn search_index_tracks_inserts_updates_deletes_and_backfill() {
    let mut db = Database::new();
    db.query_sql(SCHEMA).unwrap();
    db.query_sql(INDEX).unwrap();
    assert!(search(&mut db, "hawdb", 5).is_empty());
    corpus_rows(&mut db);
    for query in QUERIES {
        assert_matches_oracle(&mut db, query);
    }
    for (statement, parameters) in [
        (
            "UPDATE events SET text = $1 WHERE id = 1",
            vec![Value::String("rewritten: lexical recall over the event log".into())],
        ),
        ("UPDATE events SET text = NULL WHERE id = 2", vec![]),
        (
            "UPDATE events SET text = $1 WHERE id = 5",
            vec![Value::String("新的数据库记录 hawdb".into())],
        ),
        ("UPDATE events SET id = 50 WHERE id = 3", vec![]),
        ("DELETE FROM events WHERE id = 4", vec![]),
        (
            "INSERT INTO events (id, stream, seq, text) VALUES (9, 'a', 90, $1) ON CONFLICT (id) DO UPDATE SET text = EXCLUDED.text",
            vec![Value::String("search search search".into())],
        ),
        ("UPDATE events SET stream = 'z' WHERE id = 6", vec![]),
    ] {
        db.query_sql_with_params(statement, &parameters).unwrap();
        for query in QUERIES.iter().chain(&["lexical recall", "hawdb"]) {
            assert_matches_oracle(&mut db, query);
        }
    }
    assert!(!ids(&search(&mut db, "hawdb", 10)).contains(&1));
    assert_eq!(ids(&search(&mut db, "lexical", 10)), [1]);
    assert!(ids(&search(&mut db, "数据库", 10)).contains(&5));
    assert!(!ids(&search(&mut db, "数据库", 10)).contains(&4));
    assert_eq!(ids(&search(&mut db, "release notes", 10)), [50]);
    // A backfilled index answers exactly like the incrementally maintained one.
    let before = QUERIES
        .iter()
        .map(|query| search(&mut db, query, 50))
        .collect::<Vec<_>>();
    db.query_sql("DROP SEARCH INDEX events_text").unwrap();
    assert!(db
        .query_sql_with_params(SEARCH, &[Value::String("hawdb".into()), Value::Int(1)])
        .is_err());
    db.query_sql(INDEX).unwrap();
    let after = QUERIES
        .iter()
        .map(|query| search(&mut db, query, 50))
        .collect::<Vec<_>>();
    assert_eq!(before, after);
    db.query_sql("DELETE FROM events WHERE id > 0").unwrap();
    for query in QUERIES {
        assert!(search(&mut db, query, 10).is_empty());
    }
}

#[test]
fn search_results_filter_before_top_k_and_compose_with_sql() {
    let mut db = Database::new();
    db.query_sql(SCHEMA).unwrap();
    db.query_sql(INDEX).unwrap();
    for id in 0..40 {
        let stream = if id % 4 == 0 { "rare" } else { "common" };
        let text = if id % 4 == 0 {
            "deploy log".to_string()
        } else {
            format!("deploy deploy deploy failed step {id}")
        };
        insert(&mut db, id, stream, Some(&text));
    }
    // The ten best "deploy" rows are all in "common"; filtering happens before
    // top_k, so the "rare" stream still yields its own best k rows.
    let rows = db
        .query_sql_with_params(
            "SELECT e.seq, e.stream, score FROM text_search('events_text', $1, top_k => 3) AS e \
             WHERE e.stream = $2 ORDER BY e.seq DESC",
            &[Value::String("deploy".into()), Value::String("rare".into())],
        )
        .unwrap();
    assert_eq!(rows.rows.len(), 3);
    assert!(rows
        .rows
        .iter()
        .all(|row| row["stream"] == Value::String("rare".into())));
    let seqs = rows
        .rows
        .iter()
        .map(|row| row["seq"].clone())
        .collect::<Vec<_>>();
    // All rare rows score equally; ties keep primary-key order (0, 4, 8), then
    // the outer ORDER BY sorts by seq.
    assert_eq!(seqs, [Value::Int(80), Value::Int(40), Value::Int(0)]);
    // Wildcards expose the source columns and the virtual score.
    let all = db
        .query_sql_with_params(
            "SELECT * FROM text_search('events_text', $1, top_k => 2)",
            &[Value::String("failed".into())],
        )
        .unwrap();
    assert_eq!(all.rows.len(), 2);
    assert_eq!(
        all.rows.schema().columns(),
        ["id", "stream", "seq", "text", "score"].map(String::from)
    );
    // LIMIT/OFFSET page the top_k window; locking clauses remain refused.
    let page = db
        .query_sql_with_params(
            "SELECT id FROM text_search('events_text', 'deploy', top_k => 10) ORDER BY score DESC, id LIMIT 2 OFFSET 1",
            &[],
        )
        .unwrap();
    assert_eq!(page.rows.len(), 2);
    for (sql, message) in [
        (
            "SELECT id FROM text_search('events_text', 'x', top_k => 0)",
            "top_k",
        ),
        ("SELECT id FROM text_search('events_text', 'x')", "top_k"),
        (
            "SELECT id FROM text_search('events_text', 1, top_k => 3)",
            "query must be a string",
        ),
        (
            "SELECT id FROM text_search('nope', 'x', top_k => 3)",
            "unknown search index",
        ),
        (
            "SELECT id FROM text_search('events', 'x', top_k => 3)",
            "not a search index",
        ),
        (
            "SELECT id FROM text_search('events_text', 'x', top_k => 3) FOR UPDATE",
            "FOR UPDATE",
        ),
    ] {
        let error = db.query_sql(sql).unwrap_err().to_string();
        assert!(error.contains(message), "{sql}: {error}");
    }
    let plan = db
        .query_sql("EXPLAIN SELECT id FROM text_search('events_text', 'deploy', top_k => 3)")
        .unwrap();
    assert!(plan.rows.iter().any(|row| {
        matches!(row.get("access object"), Some(Value::String(object)) if object.contains("events_text"))
            && matches!(row.get("operator info"), Some(Value::String(info)) if info.contains("algorithm=block_max_wand"))
            && matches!(row.get("execution info"), None | Some(Value::Null))
    }));
    let error = db
        .query_sql("EXPLAIN SELECT absent FROM text_search('events_text', 'deploy', top_k => 3)")
        .unwrap_err()
        .to_string();
    assert!(error.contains("absent"), "{error}");
    let profile = db
        .query_sql(
            "EXPLAIN ANALYZE SELECT id FROM text_search('events_text', 'deploy', top_k => 3)",
        )
        .unwrap();
    assert!(profile.rows.iter().any(|row| {
        matches!(row.get("execution info"), Some(Value::String(info)) if info.contains("postings_visited="))
    }));
}

#[test]
fn search_index_ddl_and_catalog_guards() {
    let mut db = Database::new();
    corpus(&mut db);
    db.query_sql(INDEX).unwrap();
    db.query_sql("CREATE SEARCH INDEX IF NOT EXISTS events_text ON events (text)")
        .unwrap();
    for (sql, message) in [
        (INDEX, "already exists"),
        ("CREATE SEARCH INDEX bad ON events (seq)", "must be TEXT"),
        (
            "CREATE SEARCH INDEX bad ON events (nope)",
            "unknown materialized view input column",
        ),
        (
            "CREATE SEARCH INDEX bad ON nope (text)",
            "unknown relational table",
        ),
        (
            "CREATE SEARCH INDEX bad ON events (text) WITH (analyzer = 'jieba')",
            "unsupported search index analyzer",
        ),
        (
            "CREATE SEARCH INDEX bad ON events (text) WITH (stemmer = 'x')",
            "unsupported",
        ),
        ("SELECT * FROM events_text", "search index"),
        (
            "INSERT INTO events_text (__hawdb_search_kind) VALUES (0)",
            "read-only",
        ),
        ("DROP MATERIALIZED VIEW events_text", "DROP SEARCH INDEX"),
        ("DROP SEARCH INDEX events", "unknown search index"),
        (
            "CREATE INDEX on_postings ON events_text (__hawdb_search_name)",
            "visible",
        ),
    ] {
        let error = db.query_sql(sql).unwrap_err().to_string();
        assert!(error.contains(message), "{sql}: {error}");
    }
    let tables = db
        .query_sql("SELECT table_name FROM information_schema.tables ORDER BY table_name")
        .unwrap();
    assert_eq!(tables.rows.len(), 1);
    let indexes = db
        .query_sql("SELECT tablename, indexdef FROM pg_indexes WHERE indexname = 'events_text'")
        .unwrap();
    assert_eq!(indexes.rows[0]["tablename"], Value::String("events".into()));
    assert_eq!(
        indexes.rows[0]["indexdef"],
        Value::String(
            "CREATE SEARCH INDEX \"events_text\" ON public.\"events\" (\"text\") WITH (analyzer = 'cjk_ngram')"
                .into()
        )
    );
    // A source column named like the virtual output is refused at query time.
    db.query_sql("CREATE TABLE scored (id BIGINT PRIMARY KEY, score TEXT)")
        .unwrap();
    db.query_sql("CREATE SEARCH INDEX scored_text ON scored (score)")
        .unwrap();
    db.query_sql("INSERT INTO scored (id, score) VALUES (1, 'high')")
        .unwrap();
    assert!(db
        .query_sql("SELECT id FROM text_search('scored_text', 'high', top_k => 1)")
        .unwrap_err()
        .to_string()
        .contains("reserves the score"));
    db.query_sql("DROP SEARCH INDEX IF EXISTS missing").unwrap();
    db.query_sql("DROP SEARCH INDEX events_text").unwrap();
    db.query_sql("DROP SEARCH INDEX scored_text").unwrap();
    db.query_sql("DROP SEARCH INDEX IF EXISTS events_text")
        .unwrap();
    assert!(db.query_sql("SELECT * FROM events_text").is_err());
}

#[test]
fn search_index_transactions_read_their_writes_and_rollback() {
    let mut db = Database::new();
    db.query_sql(SCHEMA).unwrap();
    db.query_sql(INDEX).unwrap();
    insert(&mut db, 1, "a", Some("committed baseline"));
    {
        let mut tx = db.begin_transaction().unwrap();
        tx.query_sql(
            "INSERT INTO events (id, stream, seq, text) VALUES (2, 'a', 20, 'staged words')",
        )
        .unwrap();
        let staged = tx
            .query_sql("SELECT id FROM text_search('events_text', 'staged', top_k => 5)")
            .unwrap();
        assert_eq!(staged.rows.len(), 1);
        // Dropped without commit: rolled back.
    }
    assert!(search(&mut db, "staged", 5).is_empty());
    let mut tx = db.begin_transaction().unwrap();
    tx.query_sql("INSERT INTO events (id, stream, seq, text) VALUES (2, 'a', 20, 'staged words')")
        .unwrap();
    tx.query_sql("UPDATE events SET text = 'changed baseline' WHERE id = 1")
        .unwrap();
    tx.commit().unwrap();
    assert_eq!(ids(&search(&mut db, "staged", 5)), [2]);
    assert!(search(&mut db, "committed", 5).is_empty());
    assert_matches_oracle(&mut db, "baseline words");
}

#[test]
fn search_index_persists_through_wal_replay_checkpoint_and_reopen() {
    let path = unique_test_dir("search_index_reopen");
    let expected;
    {
        let mut db = Database::open(&path).unwrap();
        corpus(&mut db);
        db.query_sql(INDEX).unwrap();
        expected = QUERIES
            .iter()
            .map(|query| search(&mut db, query, 50))
            .collect::<Vec<_>>();
    }
    for checkpoint in [false, true] {
        let mut db = Database::open(&path).unwrap();
        let actual = QUERIES
            .iter()
            .map(|query| search(&mut db, query, 50))
            .collect::<Vec<_>>();
        assert_eq!(actual, expected, "checkpointed before reopen: {checkpoint}");
        if !checkpoint {
            db.checkpoint().unwrap();
        }
    }
    {
        // Maintenance continues on a reopened handle, then survives another
        // WAL-only reopen on top of the checkpoint.
        let mut db = Database::open(&path).unwrap();
        insert(&mut db, 20, "a", Some("after reopen: 重新打开以后的数据库"));
        db.query_sql("DELETE FROM events WHERE id = 1").unwrap();
    }
    let mut db = Database::open(&path).unwrap();
    for query in QUERIES.iter().chain(&["reopen", "重新打开"]) {
        assert_matches_oracle(&mut db, query);
    }
    assert_eq!(ids(&search(&mut db, "重新打开", 5)), [20]);
    assert!(!ids(&search(&mut db, "hawdb", 5)).contains(&1));
    drop(db);
    std::fs::remove_dir_all(path).unwrap();
}

#[test]
fn search_index_torn_wal_tail_recovers_only_complete_transactions() {
    let path = unique_test_dir("search_index_torn_wal");
    {
        let mut db = Database::open(&path).unwrap();
        db.query_sql(SCHEMA).unwrap();
        db.query_sql(INDEX).unwrap();
        insert(&mut db, 1, "a", Some("durable first entry"));
        db.checkpoint().unwrap();
        insert(&mut db, 2, "a", Some("durable second entry"));
        let mut tx = db.begin_transaction().unwrap();
        tx.query_sql(
            "INSERT INTO events (id, stream, seq, text) VALUES (3, 'a', 30, 'torn entry')",
        )
        .unwrap();
        tx.query_sql("UPDATE events SET text = 'torn rewrite' WHERE id = 1")
            .unwrap();
        tx.commit().unwrap();
    }
    let wal = active_wal_path(&path);
    let complete = std::fs::read(&wal).unwrap();
    std::fs::write(&wal, &complete[..complete.len() - 5]).unwrap();
    // Strict recovery refuses the torn tail and keeps the evidence.
    assert!(Database::open_with_config(
        &path,
        crate::DatabaseConfig {
            recovery_mode: crate::RecoveryMode::Strict,
            ..Default::default()
        },
    )
    .and_then(|mut db| db.query_sql("SELECT * FROM events"))
    .is_err());
    // The default repair drops the incomplete transaction as a whole: neither
    // its rows nor its postings exist, and every committed row is searchable.
    let mut db = Database::open(&path).unwrap();
    let rows = db.query_sql("SELECT id FROM events ORDER BY id").unwrap();
    assert_eq!(rows.rows.len(), 2);
    assert!(search(&mut db, "torn", 5).is_empty());
    assert_eq!(ids(&search(&mut db, "durable", 5)).len(), 2);
    assert_eq!(ids(&search(&mut db, "first", 5)), [1]);
    for query in ["durable entry", "torn rewrite", "second"] {
        assert_matches_oracle(&mut db, query);
    }
    insert(&mut db, 3, "a", Some("rewritten after repair"));
    assert_eq!(ids(&search(&mut db, "repair", 5)), [3]);
    drop(db);
    std::fs::remove_dir_all(path).unwrap();
}

#[test]
fn search_index_is_isolated_per_branch() {
    let path = unique_test_dir("search_index_branch");
    let mut db = Database::open(&path).unwrap();
    db.query_sql(SCHEMA).unwrap();
    db.query_sql(INDEX).unwrap();
    insert(&mut db, 1, "a", Some("shared history"));
    let epoch = db.commit_epoch().unwrap();
    db.query_sql_with_params(
        "CREATE BRANCH side FROM main AT REVISION $1 REQUEST KEY 'search-branch'",
        &[Value::Int(i64::try_from(epoch).unwrap())],
    )
    .unwrap();
    db.query_sql("USE BRANCH side").unwrap();
    assert_eq!(ids(&search(&mut db, "shared", 5)), [1]);
    insert(&mut db, 2, "a", Some("only on the side branch"));
    assert_eq!(ids(&search(&mut db, "side", 5)), [2]);
    db.query_sql("USE BRANCH main").unwrap();
    assert!(search(&mut db, "side", 5).is_empty());
    insert(&mut db, 3, "a", Some("only on main"));
    assert_matches_oracle(&mut db, "only shared");
    db.query_sql("USE BRANCH side").unwrap();
    assert!(search(&mut db, "main", 5).is_empty());
    assert_matches_oracle(&mut db, "only shared side");
    drop(db);
    std::fs::remove_dir_all(path).unwrap();
}

#[test]
fn search_index_concurrent_writers_publish_complete_postings() {
    let mut db = Database::new();
    db.query_sql(SCHEMA).unwrap();
    db.query_sql(INDEX).unwrap();
    let db = db.into_concurrent();
    std::thread::scope(|scope| {
        for worker in 0..4i64 {
            let db = &db;
            scope.spawn(move || {
                for offset in 0..8 {
                    let id = worker * 100 + offset;
                    db.query_sql_with_params(
                        "INSERT INTO events (id, stream, seq, text) VALUES ($1, 'w', $1, $2)",
                        &[
                            Value::Int(id),
                            Value::String(format!("worker{worker} 并发 entry")),
                        ],
                    )
                    .unwrap();
                    let seen = db
                        .query_sql_with_params(
                            "SELECT id FROM text_search('events_text', $1, top_k => 100)",
                            &[Value::String(format!("worker{worker}"))],
                        )
                        .unwrap();
                    assert_eq!(seen.rows.len(), usize::try_from(offset + 1).unwrap());
                }
            });
        }
    });
    let all = db
        .query_sql("SELECT id FROM text_search('events_text', '并发', top_k => 100)")
        .unwrap();
    assert_eq!(all.rows.len(), 32);
}

#[test]
fn search_index_persistent_index_and_residency_modes_reopen_consistently() {
    use hawdb_storage::config::{RelationalIndexMode, StorageResidencyMode};
    for (index_mode, residency) in [
        (RelationalIndexMode::Shadow, StorageResidencyMode::Auto),
        (RelationalIndexMode::DemandPaged, StorageResidencyMode::Auto),
        (
            RelationalIndexMode::Materialized,
            StorageResidencyMode::OutOfCore,
        ),
    ] {
        let path = unique_test_dir("search_index_modes");
        let config = DatabaseConfig {
            relational_index_mode: index_mode,
            storage_residency_mode: residency,
            ..DatabaseConfig::default()
        };
        {
            let mut db = Database::open_with_config(&path, config.clone()).unwrap();
            corpus(&mut db);
            db.query_sql(INDEX).unwrap();
            db.checkpoint().unwrap();
            db.query_sql("UPDATE events SET text = 'checkpoint tail rewrite' WHERE id = 3")
                .unwrap();
        }
        let mut db = Database::open_with_config(&path, config).unwrap();
        for query in QUERIES.iter().chain(&["checkpoint tail"]) {
            assert_matches_oracle(&mut db, query);
        }
        assert_eq!(
            ids(&search(&mut db, "rewrite", 5)),
            [3],
            "{index_mode:?} {residency:?}"
        );
        drop(db);
        std::fs::remove_dir_all(path).unwrap();
    }
    // RelationalIndexMode::Authoritative + OutOfCore supports search indexes
    // natively via sparse hydration and exact WAL replay-access recovery.
    let path = unique_test_dir("search_index_authoritative");
    {
        let mut db = Database::open(&path).unwrap();
        corpus(&mut db);
        db.query_sql(INDEX).unwrap();
        db.checkpoint().unwrap();
    }
    let authoritative_config = |read_only: bool| DatabaseConfig {
        relational_index_mode: RelationalIndexMode::Authoritative,
        storage_residency_mode: StorageResidencyMode::OutOfCore,
        read_only,
        recovery_mode: if read_only {
            crate::RecoveryMode::Strict
        } else {
            DatabaseConfig::default().recovery_mode
        },
        ..DatabaseConfig::default()
    };
    {
        let mut db = Database::open_with_config(&path, authoritative_config(false)).unwrap();
        assert!(
            db.runtime
                .get()
                .unwrap()
                .store
                .relational_state()
                .canonical_row_metadata_only(),
            "authoritative search index database must stay out-of-core metadata-only"
        );
        for query in QUERIES {
            assert_matches_oracle(&mut db, query);
        }
        // Bulk insert > 300 rows so term posting tails flush into multiple sealed blocks.
        let filler = "common ".repeat(4);
        for chunk_start in (100..420i64).step_by(50) {
            let chunk_end = (chunk_start + 50).min(420);
            let values = (chunk_start..chunk_end)
                .map(|id| format!("({id}, 's{}', {id}, 'deploy {filler} authdoc{id}')", id % 3))
                .collect::<Vec<_>>()
                .join(", ");
            db.query_sql(&format!(
                "INSERT INTO events (id, stream, seq, text) VALUES {values}"
            ))
            .unwrap();
        }
        db.checkpoint().unwrap();
        assert!(db
            .runtime
            .get()
            .unwrap()
            .store
            .relational_state()
            .canonical_row_metadata_only());
        // Live writes on checkpointed out-of-core sealed blocks: UPDATE (shortening),
        // UPSERT, DELETE (triggering compaction), and explicit multi-statement tx.
        db.query_sql("UPDATE events SET text = 'deploy short' WHERE id = 105")
            .unwrap();
        db.query_sql(
            "INSERT INTO events (id, stream, seq, text) VALUES (106, 's1', 106, 'upsert replaced') \
             ON CONFLICT (id) DO UPDATE SET text = EXCLUDED.text",
        )
        .unwrap();
        for chunk_start in (200..320i64).step_by(25) {
            let chunk_end = (chunk_start + 25).min(320);
            db.query_sql(&format!(
                "DELETE FROM events WHERE id >= {chunk_start} AND id < {chunk_end}"
            ))
            .unwrap();
        }
        {
            let mut tx = db.begin_transaction().unwrap();
            tx.query_sql(
                "INSERT INTO events (id, stream, seq, text) VALUES (900, 's0', 900, 'tx staged auth')",
            )
            .unwrap();
            let staged = tx
                .query_sql("SELECT id FROM text_search('events_text', 'tx staged', top_k => 5)")
                .unwrap();
            assert_eq!(staged.rows.len(), 1);
            tx.commit().unwrap();
        }
        for query in
            QUERIES
                .iter()
                .chain(&["deploy", "deploy short", "upsert replaced", "tx staged"])
        {
            assert_matches_oracle(&mut db, query);
        }
    }
    // Reopen from uncheckpointed Authoritative WAL tail (sparse replay recovery).
    {
        let mut recovered = Database::open_with_config(&path, authoritative_config(false)).unwrap();
        assert!(recovered
            .runtime
            .get()
            .unwrap()
            .store
            .relational_state()
            .canonical_row_metadata_only());
        for query in
            QUERIES
                .iter()
                .chain(&["deploy", "deploy short", "upsert replaced", "tx staged"])
        {
            assert_matches_oracle(&mut recovered, query);
        }
        // Supported DDL path under OutOfCore + Authoritative: SchemaMigrationRegistry
        // creating and dropping a search index.
        let v1 = crate::SchemaMigrationRegistry::new(
            "test.search_index_auth",
            [crate::SchemaMigration::new(
                1,
                "add_second_search_index",
                ["CREATE SEARCH INDEX events_text_v2 ON events (text)"],
            )],
        );
        recovered.apply_schema_migration_registry(&v1).unwrap();
        assert_eq!(
            recovered
                .query_sql("SELECT id FROM text_search('events_text_v2', 'tx staged', top_k => 5)")
                .unwrap()
                .rows
                .len(),
            1
        );
        let v2 = crate::SchemaMigrationRegistry::new(
            "test.search_index_auth",
            [
                crate::SchemaMigration::new(
                    1,
                    "add_second_search_index",
                    ["CREATE SEARCH INDEX events_text_v2 ON events (text)"],
                ),
                crate::SchemaMigration::new(
                    2,
                    "drop_second_search_index",
                    ["DROP SEARCH INDEX events_text_v2"],
                ),
            ],
        );
        recovered.apply_schema_migration_registry(&v2).unwrap();
        recovered.checkpoint().unwrap();
    }
    // Read-only Authoritative + OutOfCore open serves the checkpointed search index.
    {
        let mut ro = Database::open_with_config(&path, authoritative_config(true)).unwrap();
        for query in
            QUERIES
                .iter()
                .chain(&["deploy", "deploy short", "upsert replaced", "tx staged"])
        {
            assert_matches_oracle(&mut ro, query);
        }
    }
    // Deleting all rows empties the search index under Authoritative + OutOfCore.
    {
        let mut db = Database::open_with_config(&path, authoritative_config(false)).unwrap();
        for chunk_start in (0..925i64).step_by(25) {
            let chunk_end = chunk_start + 25;
            db.query_sql(&format!(
                "DELETE FROM events WHERE id >= {chunk_start} AND id < {chunk_end}"
            ))
            .unwrap();
        }
        assert!(search(&mut db, "deploy", 10).is_empty());
        assert_eq!(
            db.runtime
                .get()
                .unwrap()
                .store
                .relational_state()
                .row_count("events_text"),
            0
        );
    }
    std::fs::remove_dir_all(&path).unwrap();

    // Non-search materialized views remain refused under Authoritative mode.
    let mv_path = unique_test_dir("search_index_authoritative_mv_guard");
    {
        let mut db = Database::open(&mv_path).unwrap();
        corpus(&mut db);
        db.query_sql("CREATE MATERIALIZED VIEW events_mv AS SELECT id, stream FROM events")
            .unwrap();
        db.checkpoint().unwrap();
    }
    let mv_error = Database::open_with_config(&mv_path, authoritative_config(false))
        .and_then(|mut db| db.query_sql("SELECT id FROM events"))
        .unwrap_err();
    assert!(
        mv_error.to_string().contains("materialized views"),
        "{mv_error}"
    );
    std::fs::remove_dir_all(&mv_path).unwrap();
}

#[test]
fn search_index_backfill_and_writes_are_admitted_atomically() {
    let mut db = Database::new();
    db.query_sql(SCHEMA).unwrap();
    // 2,600 documents x 100 distinct terms exceed the default 250,000-row
    // transaction work budget for a backfill.
    let mut tx = db.begin_transaction().unwrap();
    for id in 0..2_600i64 {
        let text = (0..100)
            .map(|term| format!("t{id}x{term}"))
            .collect::<Vec<_>>()
            .join(" ");
        tx.query_sql_with_params(
            "INSERT INTO events (id, stream, seq, text) VALUES ($1, 's', $1, $2)",
            &[Value::Int(id), Value::String(text)],
        )
        .unwrap();
    }
    tx.commit().unwrap();
    let error = db.query_sql(INDEX).unwrap_err().to_string();
    assert!(error.contains("budget"), "{error}");
    assert!(db
        .query_sql("SELECT id FROM text_search('events_text', 't1x1', top_k => 1)")
        .is_err());
    db.query_sql("DELETE FROM events WHERE id >= 100").unwrap();
    db.query_sql(INDEX).unwrap();
    assert_eq!(ids(&search(&mut db, "t7x42", 5)), [7]);
    // One oversized document is refused with its source row; nothing commits.
    let huge = (0..300_000)
        .map(|term| format!("w{term}"))
        .collect::<Vec<_>>()
        .join(" ");
    let error = db
        .query_sql_with_params(
            "INSERT INTO events (id, stream, seq, text) VALUES (9999, 's', 1, $1)",
            &[Value::String(huge)],
        )
        .unwrap_err()
        .to_string();
    assert!(error.contains("budget"), "{error}");
    assert!(db
        .query_sql("SELECT id FROM events WHERE id = 9999")
        .unwrap()
        .rows
        .is_empty());
    assert!(search(&mut db, "w5", 5).is_empty());
}

#[test]
fn search_index_refuses_large_cjk_document_before_expanding_it() {
    let mut db = Database::new();
    db.query_sql(SCHEMA).unwrap();
    db.query_sql(INDEX).unwrap();
    insert(&mut db, 1, "s", Some("数据库"));
    // 800,000 pseudo-random ideographs (2.4 MB of TEXT) analyze into about
    // 1.6 million distinct unigrams and bigrams. Their admission exceeds the
    // transaction payload budget part-way through analysis, so the row is
    // refused without materializing every term.
    let mut state = 0x2545_f491_u32;
    let text = (0..800_000)
        .map(|_| {
            state ^= state << 13;
            state ^= state >> 17;
            state ^= state << 5;
            char::from_u32(0x4E00 + state % 0x5200).unwrap()
        })
        .collect::<String>();
    let error = db
        .query_sql_with_params(
            "INSERT INTO events (id, stream, seq, text) VALUES (2, 's', 2, $1)",
            &[Value::String(text)],
        )
        .unwrap_err()
        .to_string();
    assert!(error.contains("payload budget"), "{error}");
    assert!(db
        .query_sql("SELECT id FROM events WHERE id = 2")
        .unwrap()
        .rows
        .is_empty());
    assert_eq!(ids(&search(&mut db, "数据库", 5)), [1]);
    assert_matches_oracle(&mut db, "数据库");
}

#[test]
fn search_index_coexists_with_materialized_views_on_one_source() {
    let mut db = Database::new();
    corpus(&mut db);
    db.query_sql(INDEX).unwrap();
    db.query_sql(
        "CREATE MATERIALIZED VIEW per_stream AS SELECT stream, COUNT(*) AS n FROM events GROUP BY stream",
    )
    .unwrap();
    insert(&mut db, 30, "a", Some("view and index together"));
    db.query_sql("DELETE FROM events WHERE id = 1").unwrap();
    assert_eq!(ids(&search(&mut db, "together", 5)), [30]);
    let counts = db
        .query_sql("SELECT n FROM per_stream WHERE stream = 'a'")
        .unwrap();
    assert_eq!(counts.rows[0]["n"], Value::Int(3));
    for query in QUERIES {
        assert_matches_oracle(&mut db, query);
    }
}

#[test]
fn search_index_analyzes_overflowed_text_and_survives_schema_extension() {
    let path = unique_test_dir("search_index_overflow");
    let large = format!(
        "alphaword {} 长文本中间 {} omegaword",
        "filler ".repeat(30_000),
        "填充".repeat(20_000)
    );
    {
        let mut db = Database::open(&path).unwrap();
        db.query_sql(SCHEMA).unwrap();
        db.query_sql(INDEX).unwrap();
        insert(&mut db, 1, "a", Some(&large));
        insert(&mut db, 2, "a", Some("short omegaword note"));
        db.query_sql("ALTER TABLE events ADD COLUMN extra TEXT")
            .unwrap();
        db.checkpoint().unwrap();
    }
    let mut db = Database::open(&path).unwrap();
    let mut omega = ids(&search(&mut db, "omegaword", 5));
    omega.sort_unstable();
    assert_eq!(omega, [1, 2]);
    assert_eq!(ids(&search(&mut db, "alphaword", 5)), [1]);
    assert_eq!(ids(&search(&mut db, "长文本", 5)), [1]);
    for query in ["omegaword filler", "填充", "note"] {
        assert_matches_oracle(&mut db, query);
    }
    db.query_sql("UPDATE events SET text = 'now short', extra = 'x' WHERE id = 1")
        .unwrap();
    assert!(search(&mut db, "alphaword", 5).is_empty());
    assert_eq!(ids(&search(&mut db, "short", 5)).len(), 2);
    assert_matches_oracle(&mut db, "short omegaword");
    drop(db);
    std::fs::remove_dir_all(path).unwrap();
}

/// Hidden index rows by kind: statistics, documents, lengths, term
/// dictionaries and sealed posting blocks. Every sealed block's bounds row
/// is checked against the block and the lengths of its documents.
fn layout_rows(db: &Database) -> [usize; 5] {
    use hawdb_storage::relational::RelationalValue;
    let bounds = check_block_bounds(db);
    let runtime = db.runtime.get().unwrap();
    let state = runtime.store.relational_state();
    let mut counts = [0; 5];
    for (key, _) in state.rows("events_text") {
        let (RelationalValue::BigInt(kind), RelationalValue::BigInt(slot)) = (&key.0[0], &key.0[2])
        else {
            panic!("unexpected search index key {key:?}");
        };
        let kind = match (*kind, *slot) {
            (3, i64::MAX) => 3,
            (3, _) => 4,
            (4, _) => continue,
            (kind, _) => usize::try_from(kind).unwrap(),
        };
        counts[kind] += 1;
    }
    assert_eq!(bounds, counts[4], "one bounds row per sealed block");
    counts
}

/// Checks every block-max skip entry: one bounds row per sealed block, with
/// the block's exact count, last ordinal and maximum frequency, and a minimum
/// length no greater than any of its documents' lengths (likewise for each
/// dictionary's tail). Returns the number of bounds rows.
fn check_block_bounds(db: &Database) -> usize {
    use hawdb_storage::relational::{
        decode_search_sealed_block, search_index_block_fence, search_index_length_block_key,
        RelationalValue, SearchBlockBounds, SearchLengthBlock, SearchTermDictionary,
    };
    let runtime = db.runtime.get().unwrap();
    let state = runtime.store.relational_state();
    let length = |ordinal: u64| {
        let row = state
            .row("events_text", &search_index_length_block_key(ordinal))
            .expect("lengths row");
        let RelationalValue::Bytea(data) = &row.values()[3] else {
            panic!("unexpected lengths payload");
        };
        SearchLengthBlock::decode(data)
            .unwrap()
            .get(ordinal)
            .expect("posting names a live document")
            .length
    };
    let mut blocks = BTreeMap::new();
    let mut bounds = BTreeMap::new();
    for (key, row) in state.rows("events_text") {
        let RelationalValue::Bytea(data) = &row.values()[3] else {
            panic!("unexpected search index payload");
        };
        let RelationalValue::Bytea(term) = &key.0[1] else {
            panic!("unexpected search index key {key:?}");
        };
        match (&key.0[0], &key.0[2]) {
            (RelationalValue::BigInt(3), RelationalValue::BigInt(i64::MAX)) => {
                let dictionary = SearchTermDictionary::decode(data).unwrap();
                for posting in &dictionary.tail {
                    assert!(dictionary.tail_min_length <= length(posting.ordinal));
                }
            }
            (RelationalValue::BigInt(3), slot) => {
                let fence = search_index_block_fence(slot).unwrap();
                let mut postings = Vec::new();
                decode_search_sealed_block(fence, data, &mut postings).unwrap();
                blocks.insert((term.clone(), fence), postings);
            }
            (RelationalValue::BigInt(4), slot) => {
                let fence = search_index_block_fence(slot).unwrap();
                bounds.insert(
                    (term.clone(), fence),
                    SearchBlockBounds::decode(fence, data).unwrap(),
                );
            }
            _ => {}
        }
    }
    assert_eq!(
        blocks.keys().collect::<Vec<_>>(),
        bounds.keys().collect::<Vec<_>>()
    );
    for (key, postings) in &blocks {
        let bound = bounds[key];
        assert!(bound.describes(key.1, postings), "{key:?}: {bound:?}");
        for posting in postings {
            assert!(
                bound.min_length <= length(posting.ordinal),
                "{key:?}: {bound:?} above the length of {}",
                posting.ordinal
            );
        }
    }
    bounds.len()
}

fn row_data(db: &Database, key: &hawdb_storage::relational::RelationalKey) -> Option<Vec<u8>> {
    use hawdb_storage::relational::RelationalValue;
    let runtime = db.runtime.get().unwrap();
    let state = runtime.store.relational_state();
    let row = state.row("events_text", key)?;
    let RelationalValue::Bytea(data) = &row.values()[3] else {
        panic!("unexpected search index payload");
    };
    Some(data.clone())
}

fn next_ordinal(db: &Database) -> u64 {
    use hawdb_storage::relational::{search_index_statistics_key, SearchIndexStatistics};
    SearchIndexStatistics::decode(&row_data(db, &search_index_statistics_key()).unwrap())
        .unwrap()
        .next_ordinal
}

/// Posting counts of a term's sealed blocks in fence order, then its tail.
fn term_blocks(db: &Database, term: &str) -> (Vec<usize>, usize) {
    use hawdb_storage::relational::{
        decode_search_sealed_block, search_index_block_fence, search_index_dictionary_key,
        RelationalValue, SearchTermDictionary,
    };
    let Some(data) = row_data(db, &search_index_dictionary_key(term)) else {
        return (Vec::new(), 0);
    };
    let dictionary = SearchTermDictionary::decode(&data).unwrap();
    let runtime = db.runtime.get().unwrap();
    let state = runtime.store.relational_state();
    let mut sealed = Vec::new();
    for (key, row) in state.rows("events_text") {
        if key.0[0] != RelationalValue::BigInt(3)
            || key.0[1] != RelationalValue::Bytea(term.as_bytes().to_vec())
            || key.0[2] == RelationalValue::BigInt(i64::MAX)
        {
            continue;
        }
        let RelationalValue::Bytea(data) = &row.values()[3] else {
            panic!("unexpected sealed block payload");
        };
        let mut postings = Vec::new();
        decode_search_sealed_block(
            search_index_block_fence(&key.0[2]).unwrap(),
            data,
            &mut postings,
        )
        .unwrap();
        sealed.push(postings.len());
    }
    assert_eq!(sealed.len() as u64, dictionary.sealed_blocks, "{term}");
    assert_eq!(
        sealed.iter().sum::<usize>() + dictionary.tail.len(),
        usize::try_from(dictionary.document_frequency).unwrap(),
        "{term}"
    );
    (sealed, dictionary.tail.len())
}

#[test]
fn search_index_blocks_seal_split_and_route_older_changes_exactly() {
    use hawdb_storage::relational::{
        SEARCH_INDEX_BLOCK_POSTINGS as BLOCK, SEARCH_INDEX_LENGTH_BLOCK_DOCUMENTS,
    };
    let mut db = Database::new();
    db.query_sql(SCHEMA).unwrap();
    db.query_sql(INDEX).unwrap();
    // "common" is in every document, "odd" in every other one and "sparse" in
    // every fourth; one INSERT per document seals tails one posting at a time.
    let total = 520i64;
    let text = |id: i64| {
        format!(
            "common doc{id}{}{}",
            if id % 2 == 1 { " odd" } else { "" },
            if id % 4 == 0 { " sparse" } else { "" }
        )
    };
    for id in 0..total {
        insert(&mut db, id, "s", Some(&text(id)));
    }
    let [statistics, documents, lengths, dictionaries, sealed] = layout_rows(&db);
    assert_eq!((statistics, documents), (1, 520));
    assert_eq!(
        lengths as u64,
        520u64.div_ceil(SEARCH_INDEX_LENGTH_BLOCK_DOCUMENTS)
    );
    assert_eq!(dictionaries, 520 + 3);
    assert_eq!(term_blocks(&db, "common"), (vec![BLOCK; 4], 8));
    assert_eq!(term_blocks(&db, "odd"), (vec![BLOCK; 2], 4));
    assert_eq!(term_blocks(&db, "sparse"), (vec![BLOCK], 2));
    assert_eq!(term_blocks(&db, "doc7"), (vec![], 1));
    assert_eq!(sealed, 7);
    let queries = [
        "common",
        "odd",
        "sparse",
        "doc7",
        "common odd",
        "doc127 doc128 doc511 doc512",
        "sparse odd doc0",
    ];
    for query in queries {
        assert_matches_oracle(&mut db, query);
    }
    // Older documents gain, change and lose terms inside sealed blocks, at
    // and around block boundaries.
    for (id, text) in [
        (0, "common common odd late"),
        (127, "sparse late"),
        (128, "common doc128 odd odd"),
        (255, "doc255"),
        (256, "late"),
        (511, "common sparse sparse"),
    ] {
        db.query_sql_with_params(
            "UPDATE events SET text = $1 WHERE id = $2",
            &[Value::String(text.into()), Value::Int(id)],
        )
        .unwrap();
        for query in queries.iter().chain(&["late"]) {
            assert_matches_oracle(&mut db, query);
        }
    }
    // One transaction adds "sparse" to hundreds of older documents that all
    // belong to its first sealed block: the block splits into full blocks.
    let mut tx = db.begin_transaction().unwrap();
    for id in (1..509).filter(|id| id % 4 != 0) {
        tx.query_sql_with_params(
            "UPDATE events SET text = $1 WHERE id = $2",
            &[
                Value::String(format!("common sparse doc{id}")),
                Value::Int(id),
            ],
        )
        .unwrap();
    }
    tx.commit().unwrap();
    let (blocks, _) = term_blocks(&db, "sparse");
    assert!(blocks.len() >= 4, "{blocks:?}");
    assert!(blocks.iter().all(|count| *count <= 2 * BLOCK), "{blocks:?}");
    for query in queries.iter().chain(&["late"]) {
        assert_matches_oracle(&mut db, query);
    }
    assert_eq!(next_ordinal(&db), 520, "updates keep their ordinals");
}

#[test]
fn search_index_one_document_updated_many_times_keeps_one_ordinal() {
    let mut db = Database::new();
    corpus(&mut db);
    db.query_sql(INDEX).unwrap();
    let before = layout_rows(&db);
    let ordinal = next_ordinal(&db);
    for revision in 0..300 {
        let text = format!(
            "revision{revision} {} hawdb",
            "search ".repeat(revision % 7 + 1)
        );
        db.query_sql_with_params(
            "UPDATE events SET text = $1 WHERE id = 1",
            &[Value::String(text)],
        )
        .unwrap();
        if revision % 50 == 0 {
            for query in QUERIES.iter().chain(&["revision0 search"]) {
                assert_matches_oracle(&mut db, query);
            }
        }
    }
    assert_eq!(next_ordinal(&db), ordinal);
    assert_eq!(ids(&search(&mut db, "revision299", 5)), [1]);
    assert!(search(&mut db, "revision298", 5).is_empty());
    // Earlier revisions' words left the dictionary; rows stay bounded.
    let after = layout_rows(&db);
    assert_eq!(after[..3], before[..3]);
    assert!(after[3] <= before[3] + 2, "{before:?} {after:?}");
    for query in QUERIES {
        assert_matches_oracle(&mut db, query);
    }
}

#[test]
fn search_index_delete_churn_compacts_blocks_and_empties_the_relation() {
    use hawdb_storage::relational::SEARCH_INDEX_BLOCK_POSTINGS as BLOCK;
    let mut db = Database::new();
    db.query_sql(SCHEMA).unwrap();
    db.query_sql(INDEX).unwrap();
    for id in 0..(4 * BLOCK as i64) {
        insert(&mut db, id, "s", Some(&format!("common doc{id} 共同")));
    }
    assert_eq!(term_blocks(&db, "common"), (vec![BLOCK; 4], 0));
    // Delete seven of every eight documents, one statement each.
    for id in (0..(4 * BLOCK as i64)).filter(|id| id % 8 != 0) {
        db.query_sql_with_params("DELETE FROM events WHERE id = $1", &[Value::Int(id)])
            .unwrap();
    }
    let (blocks, tail) = term_blocks(&db, "common");
    assert_eq!(blocks.iter().sum::<usize>() + tail, BLOCK / 2);
    assert!(blocks.len() <= 2, "{blocks:?}");
    for query in ["common", "共同", "doc8 doc16", "doc9"] {
        assert_matches_oracle(&mut db, query);
    }
    // Re-inserting appends new ordinals after the compacted blocks.
    for id in 1000..1010 {
        insert(&mut db, id, "s", Some("common 共同 again"));
    }
    for query in ["common again", "共同"] {
        assert_matches_oracle(&mut db, query);
    }
    db.query_sql("DELETE FROM events WHERE id >= 0").unwrap();
    assert_eq!(layout_rows(&db), [0; 5]);
    assert!(search(&mut db, "common", 5).is_empty());
    insert(&mut db, 1, "s", Some("fresh start"));
    assert_eq!(next_ordinal(&db), 1);
    assert_matches_oracle(&mut db, "fresh");
}

#[test]
fn search_index_compacts_a_populated_block_into_an_empty_first_block() {
    let mut db = Database::new();
    db.query_sql(SCHEMA).unwrap();
    db.query_sql(INDEX).unwrap();
    let values = (0..320)
        .map(|id| {
            let text = if (192..256).contains(&id) {
                "bar"
            } else {
                "foo"
            };
            format!("({id}, 's', {id}, '{text}')")
        })
        .collect::<Vec<_>>()
        .join(", ");
    db.query_sql(&format!(
        "INSERT INTO events (id, stream, seq, text) VALUES {values}"
    ))
    .unwrap();
    assert_eq!(term_blocks(&db, "foo"), (vec![128, 128], 0));
    db.query_sql("UPDATE events SET text = 'foo' WHERE id >= 192 AND id < 256")
        .unwrap();
    assert_eq!(term_blocks(&db, "foo"), (vec![128, 192], 0));
    // The empty first block cannot absorb its oversized successor yet.
    db.query_sql("DELETE FROM events WHERE id < 128").unwrap();
    assert_eq!(term_blocks(&db, "foo"), (vec![0, 192], 0));
    // Once the successor shrinks, its positive length bound must survive
    // merging into the retained empty block's fence.
    db.query_sql("DELETE FROM events WHERE id >= 128 AND id <= 300")
        .unwrap();
    assert_eq!(term_blocks(&db, "foo"), (vec![19], 0));
    layout_rows(&db);
    assert_eq!(
        ids(&search(&mut db, "foo", 100)),
        (301..320).collect::<Vec<_>>()
    );
    assert_matches_oracle(&mut db, "foo");
}

#[test]
fn search_index_chunked_backfill_handles_oversized_corpus_beyond_single_tx_budget() {
    let mut db = Database::new();
    db.query_sql(SCHEMA).unwrap();
    // 2,600 documents x 100 distinct terms exceed the single-transaction
    // 250,000-row work budget for atomic CREATE SEARCH INDEX.
    let mut tx = db.begin_transaction().unwrap();
    for id in 0..2_600i64 {
        let text = (0..100)
            .map(|term| format!("t{id}x{term}"))
            .collect::<Vec<_>>()
            .join(" ");
        tx.query_sql_with_params(
            "INSERT INTO events (id, stream, seq, text) VALUES ($1, 's', $1, $2)",
            &[Value::Int(id), Value::String(text)],
        )
        .unwrap();
    }
    tx.commit().unwrap();
    // Single-transaction CREATE SEARCH INDEX is still atomically refused.
    assert!(db
        .query_sql(INDEX)
        .unwrap_err()
        .to_string()
        .contains("budget"));

    // Chunked backfill completes cleanly across bounded transactions.
    let progress = db
        .create_search_index_chunked(
            INDEX,
            crate::SearchIndexBackfillOptions {
                chunk_rows: 500,
                chunk_work_units: 40_000,
            },
        )
        .unwrap();
    assert_eq!(progress.index, "events_text");
    assert_eq!(progress.rows_backfilled, 2_600);
    assert!(progress.chunks_committed > 5, "{progress:?}");
    assert!(progress.completed);
    assert!(!db.search_index_backfill_pending("events_text").unwrap());
    assert_eq!(ids(&search(&mut db, "t0x0", 5)), [0]);
    assert_eq!(ids(&search(&mut db, "t1337x55", 5)), [1337]);
    assert_eq!(ids(&search(&mut db, "t2599x99", 5)), [2599]);
}

#[test]
fn search_index_deferred_backfill_handles_live_writes_crash_resume_and_drop() {
    let path = unique_test_dir("search_index_deferred_backfill");
    {
        let mut db = Database::open(&path).unwrap();
        db.query_sql(SCHEMA).unwrap();
        for id in 1..=60i64 {
            let text = if id % 15 == 0 {
                None
            } else {
                Some(format!(
                    "deploy chunkdoc{id} {} 数据库",
                    if id % 2 == 0 { "even" } else { "odd" }
                ))
            };
            insert(&mut db, id, "s0", text.as_deref());
        }
        // Deferred creation succeeds in O(1) and marks backfill pending.
        let name = db
            .create_search_index_deferred(
                "CREATE SEARCH INDEX IF NOT EXISTS events_text ON events (text) WITH (analyzer = 'cjk_ngram')",
            )
            .unwrap();
        assert_eq!(name, "events_text");
        assert!(db.search_index_backfill_pending("events_text").unwrap());
        // IF NOT EXISTS is idempotent while backfill is pending.
        db.create_search_index_deferred(
            "CREATE SEARCH INDEX IF NOT EXISTS events_text ON events (text)",
        )
        .unwrap();
        // Querying while backfill is incomplete is refused, never partial.
        let err = db
            .query_sql("SELECT id FROM text_search('events_text', 'deploy', top_k => 5)")
            .unwrap_err()
            .to_string();
        assert!(err.contains("backfill is still in progress"), "{err}");

        // Advance one chunk of 20 rows (ids 1..=20).
        let step1 = db
            .backfill_search_index_chunk(
                "events_text",
                crate::SearchIndexBackfillOptions {
                    chunk_rows: 20,
                    chunk_work_units: 10_000,
                },
            )
            .unwrap();
        assert_eq!(step1.rows_backfilled, 20);
        assert!(!step1.completed);
        assert!(db.search_index_backfill_pending("events_text").unwrap());

        // Interleave live writes BOTH behind the cursor (<= 20) and ahead (> 20):
        // - Behind cursor: INSERT gap id 0, UPDATE id 5, DELETE id 10, UPDATE id 20 (exact cursor key)
        // - Ahead of cursor: INSERT id 100, UPDATE id 45, DELETE id 50
        insert(&mut db, 0, "s0", Some("deploy behind_insert 数据库"));
        db.query_sql("UPDATE events SET text = 'deploy behind_update' WHERE id = 5")
            .unwrap();
        db.query_sql("DELETE FROM events WHERE id = 10").unwrap();
        db.query_sql("UPDATE events SET text = 'deploy cursor_edge' WHERE id = 20")
            .unwrap();
        insert(&mut db, 100, "s0", Some("deploy ahead_insert 数据库"));
        db.query_sql("UPDATE events SET text = 'deploy ahead_update' WHERE id = 45")
            .unwrap();
        db.query_sql("DELETE FROM events WHERE id = 50").unwrap();
    }
    // Reopen mid-backfill from WAL replay, advance another chunk, then checkpoint & reopen.
    {
        let mut reopened = Database::open(&path).unwrap();
        assert!(reopened
            .search_index_backfill_pending("events_text")
            .unwrap());
        assert!(reopened
            .query_sql("SELECT id FROM text_search('events_text', 'deploy', top_k => 5)")
            .is_err());
        let step2 = reopened
            .backfill_search_index_chunk(
                "events_text",
                crate::SearchIndexBackfillOptions {
                    chunk_rows: 20,
                    chunk_work_units: 10_000,
                },
            )
            .unwrap();
        assert_eq!(step2.rows_backfilled, 20);
        assert!(!step2.completed);
        reopened.checkpoint().unwrap();
    }
    // Reopen after checkpoint mid-backfill and finish remaining chunks.
    {
        let mut resumed = Database::open(&path).unwrap();
        assert!(resumed
            .search_index_backfill_pending("events_text")
            .unwrap());
        while resumed
            .search_index_backfill_pending("events_text")
            .unwrap()
        {
            resumed
                .backfill_search_index_chunk(
                    "events_text",
                    crate::SearchIndexBackfillOptions {
                        chunk_rows: 15,
                        chunk_work_units: 10_000,
                    },
                )
                .unwrap();
        }
        assert!(!resumed
            .search_index_backfill_pending("events_text")
            .unwrap());
        // Calling backfill_search_index_chunk on a completed index is a clean no-op.
        let noop = resumed
            .backfill_search_index_chunk("events_text", Default::default())
            .unwrap();
        assert!(noop.completed);
        assert_eq!(noop.rows_backfilled, 0);
        assert_eq!(noop.chunks_committed, 0);

        // Every query must match the brute-force oracle bit-for-bit.
        for query in [
            "deploy",
            "even",
            "odd",
            "数据库",
            "behind_insert",
            "behind_update",
            "cursor_edge",
            "ahead_insert",
            "ahead_update",
            "chunkdoc10",
            "chunkdoc50",
        ] {
            assert_matches_oracle(&mut resumed, query);
        }

        // DROP SEARCH INDEX works cleanly while another deferred backfill is in progress.
        resumed
            .create_search_index_deferred("CREATE SEARCH INDEX events_drop_mid ON events (text)")
            .unwrap();
        assert!(resumed
            .search_index_backfill_pending("events_drop_mid")
            .unwrap());
        resumed
            .query_sql("DROP SEARCH INDEX events_drop_mid")
            .unwrap();
        assert!(resumed
            .search_index_backfill_pending("events_drop_mid")
            .is_err());

        // Deleting every row leaves the finished index relation empty.
        resumed
            .query_sql("DELETE FROM events WHERE id >= 0")
            .unwrap();
        assert_eq!(
            resumed
                .runtime
                .get()
                .unwrap()
                .store
                .relational_state()
                .row_count("events_text"),
            0
        );
    }
    std::fs::remove_dir_all(&path).unwrap();
}

#[test]
fn search_index_chunked_backfill_validates_zero_limits_and_refuses_oversized_first_row() {
    let mut db = Database::new();
    db.query_sql(SCHEMA).unwrap();
    for id in 1..=10i64 {
        insert(&mut db, id, "s0", Some(&format!("deploy alpha{id}")));
    }

    // Zero limits must be rejected BEFORE committing deferred DDL.
    for bad in [
        crate::SearchIndexBackfillOptions {
            chunk_rows: 0,
            chunk_work_units: 100,
        },
        crate::SearchIndexBackfillOptions {
            chunk_rows: 10,
            chunk_work_units: 0,
        },
    ] {
        let error = db
            .create_search_index_chunked(INDEX, bad)
            .unwrap_err()
            .to_string();
        assert!(error.contains("must be positive"), "{bad:?}: {error}");
        assert!(
            db.runtime
                .get()
                .unwrap()
                .store
                .relational_state()
                .table_schema("events_text")
                .is_none(),
            "zero-limit refusal must not commit deferred DDL for {bad:?}"
        );
    }

    // Seed deferred index, then attempt a chunk whose work budget (1) cannot fit
    // even the first document (2 terms => 3 + 2 * 2 = 7 work units).
    db.create_search_index_deferred(INDEX).unwrap();
    assert!(db.search_index_backfill_pending("events_text").unwrap());
    let oversized_err = db
        .backfill_search_index_chunk(
            "events_text",
            crate::SearchIndexBackfillOptions {
                chunk_rows: 10,
                chunk_work_units: 1,
            },
        )
        .unwrap_err()
        .to_string();
    assert!(
        oversized_err.contains("chunk_work_units"),
        "oversized first row must be refused: {oversized_err}"
    );
    // Cursor must not have advanced and no partial postings may exist.
    assert!(db.search_index_backfill_pending("events_text").unwrap());
    assert_eq!(
        db.runtime
            .get()
            .unwrap()
            .store
            .relational_state()
            .row_count("events_text"),
        1,
        "only the initial backfill cursor row should remain after refusal"
    );

    // Retrying with a larger budget that still caps below max_rows succeeds in
    // bounded chunks (14 work units fits 2 documents of cost 7 each, even with
    // chunk_rows = 10_000) and reaches bit-exact parity.
    let mut chunks = 0usize;
    let mut total_rows = 0usize;
    while db.search_index_backfill_pending("events_text").unwrap() {
        let step = db
            .backfill_search_index_chunk(
                "events_text",
                crate::SearchIndexBackfillOptions {
                    chunk_rows: 10_000,
                    chunk_work_units: 14,
                },
            )
            .unwrap();
        assert!(step.rows_backfilled <= 2, "{step:?}");
        chunks += step.chunks_committed;
        total_rows += step.rows_backfilled;
    }
    assert_eq!(total_rows, 10);
    assert!(
        chunks >= 5,
        "expected multiple work-bounded chunks: {chunks}"
    );
    assert_matches_oracle(&mut db, "deploy");
    assert_matches_oracle(&mut db, "alpha1");
    assert_matches_oracle(&mut db, "alpha10");
}

#[test]
fn search_index_pending_checkpoint_retires_wal_gates_older_readers_and_resumes_to_parity() {
    use hawdb_storage::relational::encode_relational_checkpoint;
    let path = unique_test_dir("search_index_pending_checkpoint_gate");
    {
        let mut db = Database::open(&path).unwrap();
        db.query_sql(SCHEMA).unwrap();
        for id in 1..=30i64 {
            insert(
                &mut db,
                id,
                "s0",
                Some(&format!("deploy checkpoint_doc{id} 数据库")),
            );
        }
        db.create_search_index_deferred(INDEX).unwrap();
        let step1 = db
            .backfill_search_index_chunk(
                "events_text",
                crate::SearchIndexBackfillOptions {
                    chunk_rows: 10,
                    chunk_work_units: 10_000,
                },
            )
            .unwrap();
        assert_eq!(step1.rows_backfilled, 10);
        assert!(!step1.completed);
        // Checkpoint retires backfill WAL while the index is still pending.
        db.checkpoint().unwrap();

        // The persisted checkpoint schema must carry pending layout tag 5 (never
        // ordinary layout tag 3) so older readers refuse the incomplete index
        // even with no outstanding backfill WAL.
        let runtime = db.runtime.get().unwrap();
        let state = runtime.store.relational_state();
        assert!(
            state
                .table_schema("events_text")
                .unwrap()
                .search_index()
                .unwrap()
                .backfill_pending
        );
        let encoded = encode_relational_checkpoint(1, state).unwrap();
        let col = b"text";
        let layout_offset = encoded
            .windows(col.len())
            .rposition(|bytes| bytes == col)
            .unwrap()
            + col.len()
            + 1;
        assert_eq!(encoded[layout_offset], 5);
    }

    // Reopen from checkpoint (no backfill WAL), confirm query refusal, resume
    // to completion, and checkpoint the completed layout (tag 3).
    {
        let mut reopened = Database::open(&path).unwrap();
        assert!(reopened
            .search_index_backfill_pending("events_text")
            .unwrap());
        let err = reopened
            .query_sql("SELECT id FROM text_search('events_text', 'deploy', top_k => 10)")
            .unwrap_err()
            .to_string();
        assert!(err.contains("backfill is still in progress"), "{err}");

        while reopened
            .search_index_backfill_pending("events_text")
            .unwrap()
        {
            reopened
                .backfill_search_index_chunk(
                    "events_text",
                    crate::SearchIndexBackfillOptions {
                        chunk_rows: 12,
                        chunk_work_units: 10_000,
                    },
                )
                .unwrap();
        }
        reopened.checkpoint().unwrap();
        let runtime = reopened.runtime.get().unwrap();
        let state = runtime.store.relational_state();
        assert!(
            !state
                .table_schema("events_text")
                .unwrap()
                .search_index()
                .unwrap()
                .backfill_pending
        );
        let encoded = encode_relational_checkpoint(2, state).unwrap();
        let col = b"text";
        let layout_offset = encoded
            .windows(col.len())
            .rposition(|bytes| bytes == col)
            .unwrap()
            + col.len()
            + 1;
        assert_eq!(encoded[layout_offset], 3);
    }

    // Final reopen from completed checkpoint verifies full-result parity.
    {
        let mut final_db = Database::open(&path).unwrap();
        assert!(!final_db
            .search_index_backfill_pending("events_text")
            .unwrap());
        assert_matches_oracle(&mut final_db, "deploy");
        assert_matches_oracle(&mut final_db, "数据库");
        assert_matches_oracle(&mut final_db, "checkpoint_doc1");
        assert_matches_oracle(&mut final_db, "checkpoint_doc30");
    }
    std::fs::remove_dir_all(&path).unwrap();
}

#[test]
fn search_index_chunked_backfill_read_only_refuses_writes_without_advancing() {
    let path = unique_test_dir("search_backfill_read_only");
    let options = crate::SearchIndexBackfillOptions {
        chunk_rows: 1,
        ..Default::default()
    };
    let key = hawdb_storage::relational::search_index_backfill_key();
    let mut db = Database::open(&path).unwrap();
    db.query_sql(SCHEMA).unwrap();
    for id in 1..=3 {
        insert(&mut db, id, "s", Some("deploy"));
    }
    db.create_search_index_deferred(INDEX).unwrap();
    db.backfill_search_index_chunk("events_text", options)
        .unwrap();
    db.checkpoint().unwrap();
    let epoch = db.commit_epoch().unwrap();
    let cursor = row_data(&db, &key).unwrap();
    drop(db);

    let mut db = Database::open_with_config(
        &path,
        DatabaseConfig {
            read_only: true,
            recovery_mode: crate::RecoveryMode::Strict,
            ..Default::default()
        },
    )
    .unwrap();
    assert!(db.search_index_backfill_pending("events_text").unwrap());
    for err in [
        db.create_search_index_deferred(&INDEX.replace("events_text", "deferred_idx"))
            .unwrap_err(),
        db.create_search_index_chunked(&INDEX.replace("events_text", "chunked_idx"), options)
            .unwrap_err(),
        db.backfill_search_index_chunk("events_text", options)
            .unwrap_err(),
    ] {
        assert!(
            matches!(
                &err,
                crate::HawDBError::ReadOnly { operation } if *operation == "database_write"
            ),
            "{err:?}"
        );
        assert!(err.to_string().contains("read-only"), "{err}");
    }
    assert_eq!(db.commit_epoch().unwrap(), epoch);
    drop(db);

    let mut db = Database::open(&path).unwrap();
    assert_eq!(db.commit_epoch().unwrap(), epoch);
    for name in ["deferred_idx", "chunked_idx"] {
        assert!(db
            .runtime
            .get()
            .unwrap()
            .store
            .relational_state()
            .table_schema(name)
            .is_none());
    }
    assert_eq!(row_data(&db, &key).unwrap(), cursor);
    let resumed = db
        .backfill_search_index_chunk("events_text", Default::default())
        .unwrap();
    assert_eq!(resumed.rows_backfilled, 2);
    assert!(resumed.completed);
    assert_matches_oracle(&mut db, "deploy");
    drop(db);
    std::fs::remove_dir_all(path).unwrap();
}

#[test]
fn search_index_chunked_backfill_authoritative_out_of_core_maintains_live_writes_and_completes() {
    use hawdb_storage::config::{RelationalIndexMode, StorageResidencyMode};
    let path = unique_test_dir("search_index_chunked_backfill_authoritative_ooc");
    let authoritative_config = |read_only: bool| DatabaseConfig {
        relational_index_mode: RelationalIndexMode::Authoritative,
        storage_residency_mode: StorageResidencyMode::OutOfCore,
        read_only,
        recovery_mode: if read_only {
            crate::RecoveryMode::Strict
        } else {
            DatabaseConfig::default().recovery_mode
        },
        ..DatabaseConfig::default()
    };
    let cursor_key = hawdb_storage::relational::search_index_backfill_key();
    let cursor;
    {
        let mut db = Database::open(&path).unwrap();
        db.query_sql(SCHEMA).unwrap();
        for id in 1..=40i64 {
            insert(
                &mut db,
                id,
                "s0",
                Some(&format!("deploy authoritative_doc{id} 数据库")),
            );
        }
        db.create_search_index_deferred(INDEX).unwrap();
        let step1 = db
            .backfill_search_index_chunk(
                "events_text",
                crate::SearchIndexBackfillOptions {
                    chunk_rows: 15,
                    chunk_work_units: 10_000,
                },
            )
            .unwrap();
        assert_eq!(step1.rows_backfilled, 15);
        assert!(!step1.completed);
        cursor = row_data(&db, &cursor_key).unwrap();
        // Checkpoint so the database opens in sparse out-of-core metadata-only state
        // while `backfill_pending` is still true.
        db.checkpoint().unwrap();
    }
    {
        let mut db = Database::open_with_config(&path, authoritative_config(false)).unwrap();
        assert!(
            db.runtime
                .get()
                .unwrap()
                .store
                .relational_state()
                .canonical_row_metadata_only(),
            "pending authoritative search index database must stay out-of-core metadata-only"
        );
        let epoch = db.commit_epoch().unwrap();
        let error = db
            .create_search_index_deferred(&INDEX.replace("events_text", "sparse_idx"))
            .unwrap_err();
        assert!(
            error.to_string().contains("schema-changing transactions"),
            "{error:?}"
        );
        // Schema-changing backfill chunks are cleanly rejected (never panic) on
        // sparse metadata-only staging.
        let err = db
            .backfill_search_index_chunk(
                "events_text",
                crate::SearchIndexBackfillOptions {
                    chunk_rows: 15,
                    chunk_work_units: 10_000,
                },
            )
            .unwrap_err()
            .to_string();
        assert!(
            err.contains("schema-changing transactions"),
            "unexpected error for backfill chunk in sparse metadata-only mode: {err}"
        );
        assert_eq!(db.commit_epoch().unwrap(), epoch);
        assert!(db.search_index_backfill_pending("events_text").unwrap());
        // Live writes under Authoritative + OutOfCore while backfill is pending:
        // - id = 5 (behind cursor): text changed -> maintained immediately
        // - id = 6 (behind cursor): non-text column changed -> must still hydrate cursor cleanly
        // - id = 35 (ahead of cursor): text changed -> deferred until backfill reaches it
        // - id = 2 (behind cursor): deleted
        // - id = 50 (ahead of cursor): inserted
        db.query_sql("UPDATE events SET text = 'deploy updated_behind 数据库' WHERE id = 5")
            .unwrap();
        db.query_sql("UPDATE events SET seq = 999 WHERE id = 6")
            .unwrap();
        db.query_sql("UPDATE events SET text = 'deploy updated_ahead 数据库' WHERE id = 35")
            .unwrap();
        db.query_sql("DELETE FROM events WHERE id = 2").unwrap();
        insert(&mut db, 50, "s1", Some("deploy inserted_ahead 数据库"));
    }
    {
        // Reopen in Authoritative + OutOfCore to verify exact WAL replay-access
        // recovery while backfill is pending, then checkpoint.
        let mut db = Database::open_with_config(&path, authoritative_config(false)).unwrap();
        assert!(db.search_index_backfill_pending("events_text").unwrap());
        db.checkpoint().unwrap();
    }
    {
        // Finish remaining chunks in materialized mode and checkpoint to layout tag 3.
        let mut db = Database::open(&path).unwrap();
        assert_eq!(row_data(&db, &cursor_key).unwrap(), cursor);
        assert!(db
            .runtime
            .get()
            .unwrap()
            .store
            .relational_state()
            .table_schema("sparse_idx")
            .is_none());
        while db.search_index_backfill_pending("events_text").unwrap() {
            db.backfill_search_index_chunk(
                "events_text",
                crate::SearchIndexBackfillOptions {
                    chunk_rows: 15,
                    chunk_work_units: 10_000,
                },
            )
            .unwrap();
        }
        assert_matches_oracle(&mut db, "deploy");
        assert_matches_oracle(&mut db, "updated_behind");
        assert_matches_oracle(&mut db, "updated_ahead");
        assert_matches_oracle(&mut db, "inserted_ahead");
        assert_matches_oracle(&mut db, "数据库");
        db.checkpoint().unwrap();
    }
    {
        let mut db = Database::open_with_config(&path, authoritative_config(true)).unwrap();
        assert!(!db.search_index_backfill_pending("events_text").unwrap());
        assert_matches_oracle(&mut db, "deploy");
        assert_matches_oracle(&mut db, "updated_behind");
        assert_matches_oracle(&mut db, "updated_ahead");
        assert_matches_oracle(&mut db, "inserted_ahead");
    }
    std::fs::remove_dir_all(&path).unwrap();
}

#[test]
fn search_index_unicode_fold_oracle_persistence_and_logical_dump() {
    let path = unique_test_dir("search_index_unicode_fold");
    let expected_queries = [
        "verlangern",
        "verlängern",
        "verla\u{0308}ngern",
        "strasse",
        "Straße",
        "cafe",
        "数据库",
        "がっこう",
    ];
    let expected_by_query;
    {
        let mut db = Database::open(&path).unwrap();
        db.query_sql(SCHEMA).unwrap();
        db.query_sql(
            "CREATE SEARCH INDEX events_text ON events (text) WITH (analyzer = 'unicode_fold')",
        )
        .unwrap();
        let indexes = db
            .query_sql("SELECT indexdef FROM pg_indexes WHERE indexname = 'events_text'")
            .unwrap();
        assert_eq!(
            indexes.rows[0]["indexdef"],
            Value::String(
                "CREATE SEARCH INDEX \"events_text\" ON public.\"events\" (\"text\") WITH (analyzer = 'unicode_fold')"
                    .into()
            )
        );
        insert(&mut db, 1, "de", Some("Vertrag verlängern"));
        insert(&mut db, 2, "de", Some("Frist verla\u{0308}ngern"));
        insert(&mut db, 3, "de", Some("Berliner Straße 12"));
        insert(&mut db, 4, "fr", Some("café au lait"));
        insert(&mut db, 5, "cjk", Some("数据库的全文搜索 がっこう"));
        // Exact BM25 oracle parity across every folded and ideographic query.
        for query in expected_queries {
            let actual = search(&mut db, query, 50);
            let mut expected =
                ranked_oracle_with_analyzer(&mut db, SearchIndexAnalyzer::UnicodeFold, query, None);
            expected.truncate(50);
            assert_eq!(ids(&actual), ids(&expected), "query={query}");
            for ((_, a), (_, e)) in actual.iter().zip(&expected) {
                assert_eq!(a.to_bits(), e.to_bits(), "query={query}: {a} != {e}");
            }
        }
        assert_eq!(ids(&search(&mut db, "verlangern", 10)), [1, 2]);
        assert_eq!(ids(&search(&mut db, "strasse", 10)), [3]);
        assert_eq!(ids(&search(&mut db, "cafe", 10)), [4]);
        assert_eq!(ids(&search(&mut db, "数据库", 10)), [5]);
        assert_eq!(ids(&search(&mut db, "がっこう", 10)), [5]);
        expected_by_query = expected_queries
            .iter()
            .map(|query| search(&mut db, query, 50))
            .collect::<Vec<_>>();
    }
    // WAL replay then checkpoint reopen preserve exact rankings and analyzer.
    for checkpoint in [false, true] {
        let mut db = Database::open(&path).unwrap();
        let actual = expected_queries
            .iter()
            .map(|query| search(&mut db, query, 50))
            .collect::<Vec<_>>();
        assert_eq!(actual, expected_by_query, "checkpoint={checkpoint}");
        if !checkpoint {
            db.checkpoint().unwrap();
        }
    }
    // Logical dump archive preserves analyzer = 'unicode_fold' and rankings.
    let db = Database::open(&path).unwrap();
    let (archive, _) = db.export_logical_dump_archive().unwrap();
    drop(db);
    let (mut imported, _) = Database::import_logical_dump_archive_with_config(
        &archive,
        crate::DatabaseConfig::default(),
    )
    .unwrap();
    let imported_actual = expected_queries
        .iter()
        .map(|query| search(&mut imported, query, 50))
        .collect::<Vec<_>>();
    assert_eq!(imported_actual, expected_by_query);
    let indexes = imported
        .query_sql("SELECT indexdef FROM pg_indexes WHERE indexname = 'events_text'")
        .unwrap();
    assert_eq!(
        indexes.rows[0]["indexdef"],
        Value::String(
            "CREATE SEARCH INDEX \"events_text\" ON public.\"events\" (\"text\") WITH (analyzer = 'unicode_fold')"
                .into()
        )
    );
    drop(imported);
    std::fs::remove_dir_all(path).unwrap();
}

#[test]
fn search_index_language_analyzers_stem_oracle_and_dump() {
    let path = unique_test_dir("language-analyzers");
    let expected_queries = [
        "Rechnung",
        "Rechnungen",
        "verlangern",
        "verlaengern",
        "verlängern",
        "verla\u{0308}ngern",
        "strasse",
        "Straße",
        "Quelle",
        "数据库",
    ];
    let expected_by_query;
    {
        let mut db = Database::open(&path).unwrap();
        db.query_sql(SCHEMA).unwrap();
        db.query_sql("CREATE SEARCH INDEX events_text ON events (text) WITH (analyzer = 'german')")
            .unwrap();
        db.query_sql("CREATE TABLE en_docs (id BIGINT PRIMARY KEY, body TEXT)")
            .unwrap();
        db.query_sql("CREATE SEARCH INDEX en_idx ON en_docs (body) WITH (analyzer = 'english')")
            .unwrap();
        db.query_sql("INSERT INTO en_docs (id, body) VALUES (1, 'Monthly invoices arrived')")
            .unwrap();
        let en_hits = db
            .query_sql("SELECT id FROM text_search('en_idx', 'invoice', top_k => 5)")
            .unwrap();
        assert_eq!(en_hits.rows.len(), 1);
        assert_eq!(en_hits.rows[0]["id"], Value::Int(1));

        insert(&mut db, 1, "de", Some("Rechnungen für März"));
        insert(&mut db, 2, "de", Some("Vertrag verlängern"));
        insert(&mut db, 3, "de", Some("Frist verla\u{0308}ngern"));
        insert(&mut db, 4, "de", Some("Berliner Straße 12"));
        insert(&mut db, 5, "de", Some("Quelle und 数据库"));
        for query in expected_queries {
            let actual = search(&mut db, query, 50);
            let mut expected =
                ranked_oracle_with_analyzer(&mut db, SearchIndexAnalyzer::German, query, None);
            expected.truncate(50);
            assert_eq!(ids(&actual), ids(&expected), "query={query}");
            for ((_, a), (_, e)) in actual.iter().zip(&expected) {
                assert_eq!(a.to_bits(), e.to_bits(), "query={query}: {a} != {e}");
            }
        }
        assert_eq!(ids(&search(&mut db, "Rechnung", 10)), [1]);
        assert_eq!(ids(&search(&mut db, "verlaengern", 10)), [2, 3]);
        assert_eq!(ids(&search(&mut db, "strasse", 10)), [4]);
        assert_eq!(ids(&search(&mut db, "Quelle", 10)), [5]);
        assert_eq!(ids(&search(&mut db, "数据库", 10)), [5]);
        expected_by_query = expected_queries
            .iter()
            .map(|query| search(&mut db, query, 50))
            .collect::<Vec<_>>();
    }
    for checkpoint in [false, true] {
        let mut db = Database::open(&path).unwrap();
        let actual = expected_queries
            .iter()
            .map(|query| search(&mut db, query, 50))
            .collect::<Vec<_>>();
        assert_eq!(actual, expected_by_query, "checkpoint={checkpoint}");
        if !checkpoint {
            db.checkpoint().unwrap();
        }
    }
    let db = Database::open(&path).unwrap();
    let (archive, _) = db.export_logical_dump_archive().unwrap();
    drop(db);
    let (mut imported, _) = Database::import_logical_dump_archive_with_config(
        &archive,
        crate::DatabaseConfig::default(),
    )
    .unwrap();
    let imported_actual = expected_queries
        .iter()
        .map(|query| search(&mut imported, query, 50))
        .collect::<Vec<_>>();
    assert_eq!(imported_actual, expected_by_query);
    let indexes = imported
        .query_sql("SELECT indexdef FROM pg_indexes WHERE indexname = 'events_text'")
        .unwrap();
    assert_eq!(
        indexes.rows[0]["indexdef"],
        Value::String(
            "CREATE SEARCH INDEX \"events_text\" ON public.\"events\" (\"text\") WITH (analyzer = 'german')"
                .into()
        )
    );
    let en_indexes = imported
        .query_sql("SELECT indexdef FROM pg_indexes WHERE indexname = 'en_idx'")
        .unwrap();
    assert_eq!(
        en_indexes.rows[0]["indexdef"],
        Value::String(
            "CREATE SEARCH INDEX \"en_idx\" ON public.\"en_docs\" (\"body\") WITH (analyzer = 'english')"
                .into()
        )
    );
    // Verify remaining 6 language analyzers are selectable via SQL DDL and match inflections.
    for (lang, doc, query) in [
        ("french", "factures mensuelles", "facture"),
        ("spanish", "facturas mensuales", "factura"),
        ("italian", "fatture mensili", "fattura"),
        ("portuguese", "informações úteis", "informação"),
        ("dutch", "maandelijkse rekeningen", "rekening"),
        ("swedish", "nya räkningen", "räkning"),
    ] {
        let tbl = format!("t_{lang}");
        let idx = format!("i_{lang}");
        imported
            .query_sql(&format!(
                "CREATE TABLE {tbl} (id BIGINT PRIMARY KEY, body TEXT)"
            ))
            .unwrap();
        imported
            .query_sql(&format!(
                "CREATE SEARCH INDEX {idx} ON {tbl} (body) WITH (analyzer = '{lang}')"
            ))
            .unwrap();
        imported
            .query_sql(&format!("INSERT INTO {tbl} (id, body) VALUES (1, '{doc}')"))
            .unwrap();
        let res = imported
            .query_sql(&format!(
                "SELECT id FROM text_search('{idx}', '{query}', top_k => 5)"
            ))
            .unwrap();
        assert_eq!(res.rows.len(), 1, "lang={lang} doc={doc} query={query}");
        assert_eq!(res.rows[0]["id"], Value::Int(1));
    }
    drop(imported);
    std::fs::remove_dir_all(path).unwrap();
}

#[test]
fn search_index_compound_splitting_bm25_and_logical_dump_round_trip() {
    let path = unique_test_dir("search-index-compound-splitting");
    let cases = [
        (
            "german_compound",
            "Stromrechnung für März",
            "Rechnung",
            "Nur ein Haus",
        ),
        (
            "dutch_compound",
            "stroomrekening januari",
            "rekening",
            "Alleen een huis",
        ),
        (
            "swedish_compound",
            "ny arbetsplats idag",
            "plats",
            "Bara ett hus",
        ),
    ];
    let expected_scores: Vec<(String, Vec<(i64, u64)>)>;
    {
        let mut db = Database::open(&path).unwrap();
        let mut collected = Vec::new();
        for (analyzer, doc_match, query, doc_miss) in cases {
            let tbl = format!("t_{analyzer}");
            let idx = format!("i_{analyzer}");
            db.query_sql(&format!(
                "CREATE TABLE {tbl} (id BIGINT PRIMARY KEY, body TEXT)"
            ))
            .unwrap();
            db.query_sql(&format!(
                "CREATE SEARCH INDEX {idx} ON {tbl} (body) WITH (analyzer = '{analyzer}')"
            ))
            .unwrap();
            db.query_sql(&format!(
                "INSERT INTO {tbl} (id, body) VALUES (1, '{doc_match}'), (2, '{doc_miss}')"
            ))
            .unwrap();
            let res = db
                .query_sql(&format!(
                    "SELECT id, score FROM text_search('{idx}', '{query}', top_k => 5) ORDER BY score DESC, id ASC"
                ))
                .unwrap();
            assert_eq!(res.rows.len(), 1, "analyzer={analyzer} query={query}");
            assert_eq!(res.rows[0]["id"], Value::Int(1));
            let rows = res
                .rows
                .iter()
                .map(|row| {
                    let id = match row["id"] {
                        Value::Int(v) => v,
                        ref other => panic!("unexpected id: {other:?}"),
                    };
                    let bits = match row["score"] {
                        Value::Float(v) => v.to_bits(),
                        ref other => panic!("unexpected score: {other:?}"),
                    };
                    assert!(f64::from_bits(bits) > 0.0);
                    (id, bits)
                })
                .collect::<Vec<_>>();
            collected.push((analyzer.to_owned(), rows));
        }
        db.checkpoint().unwrap();
        expected_scores = collected;
    }
    let db = Database::open(&path).unwrap();
    let (archive, _) = db.export_logical_dump_archive().unwrap();
    drop(db);
    let (mut imported, _) = Database::import_logical_dump_archive_with_config(
        &archive,
        crate::DatabaseConfig::default(),
    )
    .unwrap();
    for (i, (analyzer, _, query, _)) in cases.iter().enumerate() {
        let idx = format!("i_{analyzer}");
        let res = imported
            .query_sql(&format!(
                "SELECT id, score FROM text_search('{idx}', '{query}', top_k => 5) ORDER BY score DESC, id ASC"
            ))
            .unwrap();
        let actual = res
            .rows
            .iter()
            .map(|row| {
                let id = match row["id"] {
                    Value::Int(v) => v,
                    ref other => panic!("unexpected id: {other:?}"),
                };
                let bits = match row["score"] {
                    Value::Float(v) => v.to_bits(),
                    ref other => panic!("unexpected score: {other:?}"),
                };
                (id, bits)
            })
            .collect::<Vec<_>>();
        assert_eq!(
            actual, expected_scores[i].1,
            "logical dump round-trip mismatch for {analyzer}"
        );
        let indexes = imported
            .query_sql(&format!(
                "SELECT indexdef FROM pg_indexes WHERE indexname = '{idx}'"
            ))
            .unwrap();
        assert_eq!(
            indexes.rows[0]["indexdef"],
            Value::String(
                format!(
                    "CREATE SEARCH INDEX \"{idx}\" ON public.\"t_{analyzer}\" (\"body\") WITH (analyzer = '{analyzer}')"
                )
            )
        );
    }
    drop(imported);
    std::fs::remove_dir_all(path).unwrap();
}

mod scan;

#[test]
fn search_graph_join_batches_bm25_and_preserves_limits() {
    use crate::{QueryRequest, ReadSnapshotBudget, SqlQueryRequest};
    let mut db = Database::new();
    db.query_sql(SCHEMA).unwrap();
    for id in 1..=3 {
        insert(&mut db, id, "public", Some("deploy"));
    }
    db.query_sql(INDEX).unwrap();
    for id in [1, 1, 3] {
        db.query(&format!("CREATE (:Message {{id:{id}, space:'public'}})"))
            .unwrap();
    }
    let params = [Value::String("deploy".into()), Value::Int(3)];
    let source = SqlQueryRequest::new(SEARCH).with_params(&params);
    let graph_params =
        std::collections::BTreeMap::from([("space".into(), Value::String("public".into()))]);
    let graph = QueryRequest::new("UNWIND $search_hits AS hit WITH hit.id AS key, hit.score AS score MATCH (m:Message {id:key}) WHERE m.space = $space RETURN m.id AS id, score ORDER BY id").with_params(&graph_params);
    let snapshot = |max_rows| ReadSnapshotBudget {
        max_rows,
        max_payload_bytes: 4096,
    };
    let mut read = db
        .begin_read_transaction()
        .unwrap()
        .into_bounded(snapshot(6));
    let expected = search(&mut db, "deploy", 3);
    db.query("CREATE (:Message {id:2, space:'public'})")
        .unwrap();
    let out = read.query_search_graph_join(source, graph).unwrap().output;
    assert_eq!(out.rows.len(), 3);
    for (row, id) in out.rows.iter().zip([1, 1, 3]) {
        assert_eq!(row["id"], Value::Int(id));
        assert_eq!(
            row["score"],
            Value::Float(expected.iter().find(|(key, _)| *key == id).unwrap().1)
        );
    }
    assert_eq!(read.usage().sql_statement_count, 1);
    assert_eq!(read.usage().cypher_statement_count, 1);
    assert_eq!(read.usage().output_rows, 6);
    let mut short = db
        .begin_read_transaction()
        .unwrap()
        .into_bounded(snapshot(6));
    assert!(short.query_search_graph_join(source, graph).is_err());
    assert_eq!(short.usage().output_rows, 3);
    let conflict = std::collections::BTreeMap::from([("search_hits".into(), Value::Null)]);
    assert!(short
        .query_search_graph_join(source, graph.with_params(&conflict))
        .is_err());
    assert_eq!(short.usage().sql_statement_count, 1);
    let absent = [Value::String("absent".into()), Value::Int(3)];
    let empty = short
        .query_search_graph_join(SqlQueryRequest::new(SEARCH).with_params(&absent), graph)
        .unwrap();
    assert!(empty.output.rows.is_empty());
    assert_eq!(empty.output.schema().columns(), ["id", "score"]);
    let mut tiny = db
        .begin_read_transaction()
        .unwrap()
        .into_bounded(ReadSnapshotBudget {
            max_rows: 8,
            max_payload_bytes: 1,
        });
    assert!(tiny.query_search_graph_join(source, graph).is_err());
    assert_eq!(tiny.usage().output_rows, 0);
}

#[test]
fn search_index_cjk_analyzers_oracle_persistence_and_dump() {
    let path = unique_test_dir("search-index-cjk-analyzers");
    let cases = [
        (
            "chinese",
            SearchIndexAnalyzer::Chinese,
            vec![
                (1i64, "資料庫 與 廣東話 講嘢"),
                (2i64, "數據庫 和 Běijīng 旅遊"),
                (3i64, "無關文件"),
            ],
            vec![
                ("资料库", vec![1]),
                ("广东话", vec![1]),
                ("beijing", vec![2]),
            ],
        ),
        (
            "japanese",
            SearchIndexAnalyzer::Japanese,
            vec![
                (1i64, "ｻｰﾊﾞｰ の 設定"),
                (2i64, "か\u{3099}っこう と 猫がいる"),
                (3i64, "関係ない文書"),
            ],
            vec![
                ("サーバー", vec![1]),
                ("サーバ", vec![1]),
                ("がっこう", vec![2]),
                ("猫を見る", vec![2]),
            ],
        ),
        (
            "korean",
            SearchIndexAnalyzer::Korean,
            vec![
                (1i64, "한국어를 공부하다"),
                (2i64, "집에서 책을 읽고 전기요금에서 확인"),
                (3i64, "사과 나무"),
            ],
            vec![
                ("한국어", vec![1]),
                ("집", vec![2]),
                ("책", vec![2]),
                ("요금", vec![2]),
                ("사과", vec![3]),
            ],
        ),
    ];
    type QueryScores = Vec<(String, Vec<(i64, f64)>)>;
    let expected_by_case: Vec<QueryScores> = {
        let mut db = Database::open(&path).unwrap();
        let mut collected = Vec::new();
        for (lang, analyzer, docs, queries) in &cases {
            let tbl = format!("cjk_{lang}");
            let idx = format!("idx_{lang}");
            db.query_sql(&format!(
                "CREATE TABLE {tbl} (id BIGINT PRIMARY KEY, body TEXT)"
            ))
            .unwrap();
            db.query_sql(&format!(
                "CREATE SEARCH INDEX {idx} ON {tbl} (body) WITH (analyzer = '{lang}')"
            ))
            .unwrap();
            for (id, body) in docs {
                db.query_sql(&format!(
                    "INSERT INTO {tbl} (id, body) VALUES ({id}, '{body}')"
                ))
                .unwrap();
            }
            let mut per_query = Vec::new();
            for (query, want_ids) in queries {
                let res = db
                    .query_sql(&format!(
                        "SELECT id, score FROM text_search('{idx}', '{query}', top_k => 10)"
                    ))
                    .unwrap();
                let actual: Vec<(i64, f64)> = res
                    .rows
                    .iter()
                    .map(|row| {
                        let (Value::Int(id), Value::Float(score)) = (&row["id"], &row["score"])
                        else {
                            panic!("unexpected row {row:?}");
                        };
                        (*id, *score)
                    })
                    .collect();
                assert_eq!(ids(&actual), *want_ids, "lang={lang} query={query}");
                // Exact BM25 oracle parity for the same analyzer.
                let mut oracle = Vec::new();
                let qterms = analyzer.query_terms(query);
                let mut doc_terms = Vec::new();
                let mut df = std::collections::BTreeMap::<String, usize>::new();
                let mut total_len = 0_u64;
                for (id, body) in docs {
                    let (terms, len) = analyzer.document_terms::<()>(body, |_| Ok(())).unwrap();
                    total_len += len;
                    for term in terms.keys() {
                        *df.entry(term.clone()).or_default() += 1;
                    }
                    doc_terms.push((*id, terms, len));
                }
                let n = docs.len() as f64;
                let avgdl = total_len as f64 / n;
                for (id, terms, len) in doc_terms {
                    let mut score = 0.0;
                    for q in &qterms {
                        if let Some(&tf) = terms.get(q) {
                            let d = df.get(q).copied().unwrap_or(0) as f64;
                            let idf = ((n - d + 0.5) / (d + 0.5)).ln_1p();
                            let tf = tf as f64;
                            let norm = 1.2 * (1.0 - 0.75 + 0.75 * len as f64 / avgdl);
                            score += idf * (tf * (1.2 + 1.0)) / (tf + norm);
                        }
                    }
                    if score > 0.0 {
                        oracle.push((id, score));
                    }
                }
                oracle.sort_by(|a, b| b.1.total_cmp(&a.1).then(a.0.cmp(&b.0)));
                assert_eq!(ids(&actual), ids(&oracle), "lang={lang} query={query}");
                for ((_, a), (_, e)) in actual.iter().zip(&oracle) {
                    assert_eq!(a.to_bits(), e.to_bits(), "lang={lang} query={query}");
                }
                per_query.push(((*query).to_owned(), actual));
            }
            collected.push(per_query);
        }
        collected
    };

    for checkpoint in [false, true] {
        let mut db = Database::open(&path).unwrap();
        for (case_idx, (lang, _, _, _)) in cases.iter().enumerate() {
            let idx = format!("idx_{lang}");
            for (query, expected) in &expected_by_case[case_idx] {
                let res = db
                    .query_sql(&format!(
                        "SELECT id, score FROM text_search('{idx}', '{query}', top_k => 10)"
                    ))
                    .unwrap();
                let actual: Vec<(i64, f64)> = res
                    .rows
                    .iter()
                    .map(|row| {
                        let (Value::Int(id), Value::Float(score)) = (&row["id"], &row["score"])
                        else {
                            panic!("unexpected row {row:?}");
                        };
                        (*id, *score)
                    })
                    .collect();
                assert_eq!(
                    &actual, expected,
                    "checkpoint={checkpoint} lang={lang} query={query}"
                );
            }
        }
        if !checkpoint {
            db.checkpoint().unwrap();
        }
    }

    let db = Database::open(&path).unwrap();
    let (archive, _) = db.export_logical_dump_archive().unwrap();
    drop(db);
    let (mut imported, _) = Database::import_logical_dump_archive_with_config(
        &archive,
        crate::DatabaseConfig::default(),
    )
    .unwrap();
    for (case_idx, (lang, _, _, _)) in cases.iter().enumerate() {
        let idx = format!("idx_{lang}");
        let defs = imported
            .query_sql(&format!(
                "SELECT indexdef FROM pg_indexes WHERE indexname = '{idx}'"
            ))
            .unwrap();
        assert_eq!(
            defs.rows[0]["indexdef"],
            Value::String(format!(
                "CREATE SEARCH INDEX \"{idx}\" ON public.\"cjk_{lang}\" (\"body\") WITH (analyzer = '{lang}')"
            ))
        );
        for (query, expected) in &expected_by_case[case_idx] {
            let res = imported
                .query_sql(&format!(
                    "SELECT id, score FROM text_search('{idx}', '{query}', top_k => 10)"
                ))
                .unwrap();
            let actual: Vec<(i64, f64)> = res
                .rows
                .iter()
                .map(|row| {
                    let (Value::Int(id), Value::Float(score)) = (&row["id"], &row["score"]) else {
                        panic!("unexpected row {row:?}");
                    };
                    (*id, *score)
                })
                .collect();
            assert_eq!(&actual, expected, "dump lang={lang} query={query}");
        }
    }
    drop(imported);
    std::fs::remove_dir_all(path).unwrap();
}

#[test]
fn text_search_supports_join_group_by_having_distinct_aggregates_and_cte() {
    let mut db = Database::new();
    db.query_sql(SCHEMA).unwrap();
    for (id, stream, text) in [
        (1, "a", Some("deploy canary service")),
        (2, "a", Some("deploy rollback plan")),
        (3, "b", Some("deploy metrics dashboard")),
        (4, "b", Some("unrelated log line")),
    ] {
        insert(&mut db, id, stream, text);
    }
    db.query_sql("CREATE SEARCH INDEX events_filtered ON events (text) INCLUDE (stream)")
        .unwrap();
    db.query_sql(
        "CREATE TABLE streams (
            name TEXT PRIMARY KEY,
            owner TEXT NOT NULL,
            active BOOLEAN NOT NULL
        )",
    )
    .unwrap();
    db.query_sql(
        "INSERT INTO streams (name, owner, active) VALUES
            ('a', 'alice', true),
            ('b', 'bob', false)",
    )
    .unwrap();

    // INNER JOIN + INCLUDE filter pushdown on search source + joined-table predicate
    let joined = db
        .query_sql(
            "SELECT e.id, e.score, s.owner \
             FROM text_search('events_filtered', 'deploy', top_k => 10) AS e \
             JOIN streams AS s ON e.stream = s.name \
             WHERE e.stream = 'a' AND s.active = true \
             ORDER BY e.score DESC, e.id ASC",
        )
        .unwrap();
    assert_eq!(joined.rows.len(), 2);
    assert_eq!(joined.rows[0]["owner"], Value::String("alice".into()));
    assert_eq!(joined.rows[1]["owner"], Value::String("alice".into()));
    let joined_analyze = db
        .query_sql(
            "EXPLAIN ANALYZE SELECT e.id, e.score, s.owner \
             FROM text_search('events_filtered', 'deploy', top_k => 10) AS e \
             JOIN streams AS s ON e.stream = s.name \
             WHERE e.stream = 'a' AND s.active = true \
             ORDER BY e.score DESC, e.id ASC",
        )
        .unwrap();
    assert!(
        joined_analyze.rows.iter().any(|row| {
            matches!(row.get("execution info"), Some(Value::String(info)) if info.contains("pushed_filters=1"))
        }),
        "expected pushed INCLUDE filter in joined text_search EXPLAIN ANALYZE: {:?}",
        joined_analyze.rows
    );

    // Self-join with underlying source table
    let self_join = db
        .query_sql(
            "SELECT e.id, o.seq \
             FROM text_search('events_filtered', 'deploy', top_k => 10) AS e \
             JOIN events AS o ON o.id = e.id \
             ORDER BY e.id ASC",
        )
        .unwrap();
    assert_eq!(self_join.rows.len(), 3);

    // LEFT JOIN preserving unmatched search rows + cross-table OR predicate
    db.query_sql(
        "INSERT INTO events (id, stream, seq, text) VALUES (99, 'orphan', 1, 'deploy canary')",
    )
    .unwrap();
    let left_join = db
        .query_sql(
            "SELECT e.id, s.owner \
             FROM text_search('events_filtered', 'deploy', top_k => 10) AS e \
             LEFT JOIN streams AS s ON e.stream = s.name \
             WHERE e.stream = 'orphan' OR s.active = true \
             ORDER BY e.id ASC",
        )
        .unwrap();
    assert_eq!(left_join.rows.len(), 3);
    assert_eq!(left_join.rows[2]["id"], Value::Int(99));
    assert_eq!(left_join.rows[2]["owner"], Value::Null);

    // Unaliased text_search with COUNT(*), GROUP BY, HAVING, MAX(score)
    let count_all = db
        .query_sql(
            "SELECT COUNT(*) AS hits FROM text_search('events_filtered', 'deploy', top_k => 10)",
        )
        .unwrap();
    assert_eq!(count_all.rows.len(), 1);
    assert_eq!(count_all.rows[0]["hits"], Value::Int(4));

    let grouped = db
        .query_sql(
            "SELECT stream, COUNT(*) AS hits, MAX(score) AS best_score \
             FROM text_search('events_filtered', 'deploy', top_k => 10) \
             GROUP BY stream \
             HAVING COUNT(*) >= 2",
        )
        .unwrap();
    assert_eq!(grouped.rows.len(), 1);
    assert_eq!(grouped.rows[0]["stream"], Value::String("a".into()));
    assert_eq!(grouped.rows[0]["hits"], Value::Int(2));

    // JOIN + GROUP BY + LIMIT
    let joined_grouped = db
        .query_sql(
            "SELECT s.owner, COUNT(*) AS hits \
             FROM text_search('events_filtered', 'deploy', top_k => 10) AS e \
             JOIN streams AS s ON e.stream = s.name \
             GROUP BY s.owner \
             LIMIT 1",
        )
        .unwrap();
    assert_eq!(joined_grouped.rows.len(), 1);
    assert_eq!(
        joined_grouped.rows[0]["owner"],
        Value::String("alice".into())
    );
    assert_eq!(joined_grouped.rows[0]["hits"], Value::Int(2));

    // DISTINCT over text_search
    let distinct = db
        .query_sql(
            "SELECT DISTINCT stream \
             FROM text_search('events_filtered', 'deploy', top_k => 10) \
             ORDER BY stream ASC",
        )
        .unwrap();
    let streams: Vec<String> = distinct
        .rows
        .iter()
        .map(|row| match &row["stream"] {
            Value::String(value) => value.clone(),
            other => panic!("expected string stream, got {other:?}"),
        })
        .collect();
    assert_eq!(streams, vec!["a", "b", "orphan"]);

    // CTE over composed text_search
    let cte = db
        .query_sql(
            "WITH hits AS ( \
                SELECT e.id, e.score, s.owner \
                FROM text_search('events_filtered', 'deploy', top_k => 10) AS e \
                JOIN streams AS s ON e.stream = s.name \
             ) \
             SELECT owner, COUNT(*) AS n FROM hits GROUP BY owner",
        )
        .unwrap();
    assert_eq!(cte.rows.len(), 2);
    assert_eq!(cte.rows[0]["owner"], Value::String("alice".into()));
    assert_eq!(cte.rows[0]["n"], Value::Int(2));
    assert_eq!(cte.rows[1]["owner"], Value::String("bob".into()));
    assert_eq!(cte.rows[1]["n"], Value::Int(1));

    // Transaction read-dependency tracking for joined text_search
    let mut tx = db.begin_transaction().unwrap();
    let tx_rows = tx
        .query_sql(
            "SELECT e.id, s.owner \
             FROM text_search('events_filtered', 'deploy', top_k => 10) AS e \
             JOIN streams AS s ON e.stream = s.name \
             WHERE s.active = true \
             ORDER BY e.id ASC",
        )
        .unwrap();
    assert_eq!(tx_rows.rows.len(), 2);
    tx.commit().unwrap();

    // EXPLAIN and EXPLAIN ANALYZE on composed text_search
    let explain = db
        .query_sql(
            "EXPLAIN SELECT s.owner, COUNT(*) AS hits \
             FROM text_search('events_filtered', 'deploy', top_k => 10) AS e \
             JOIN streams AS s ON e.stream = s.name \
             WHERE e.stream = 'a' AND s.active = true \
             GROUP BY s.owner",
        )
        .unwrap();
    assert!(explain.rows.iter().any(|row| {
        matches!(row.get("id"), Some(Value::String(id)) if id.contains("JoinExec"))
    }));
    assert!(explain.rows.iter().any(|row| {
        matches!(row.get("id"), Some(Value::String(id)) if id.contains("AggregateExec"))
    }));
    assert!(explain.rows.iter().any(|row| {
        matches!(row.get("access object"), Some(Value::String(obj)) if obj.contains("events_filtered"))
    }));

    let analyze = db
        .query_sql(
            "EXPLAIN ANALYZE SELECT DISTINCT e.stream \
             FROM text_search('events_filtered', 'deploy', top_k => 10) AS e \
             JOIN streams AS s ON e.stream = s.name",
        )
        .unwrap();
    assert!(analyze.rows.iter().any(|row| {
        matches!(row.get("id"), Some(Value::String(id)) if id.contains("DistinctExec"))
    }));
    assert!(analyze.rows.iter().any(|row| {
        matches!(row.get("execution info"), Some(Value::String(info)) if info.contains("postings_visited="))
    }));

    // EXPLAIN still rejects unknown joined tables and unknown columns without scanning
    let bad_table = db
        .query_sql(
            "EXPLAIN SELECT e.id FROM text_search('events_filtered', 'deploy', top_k => 5) AS e \
             JOIN nonexistent AS n ON e.id = n.id",
        )
        .unwrap_err()
        .to_string();
    assert!(bad_table.contains("nonexistent"), "{bad_table}");
}

#[test]
fn search_index_korean_jeju_bidirectional_ranking_and_reopen() {
    let path = unique_test_dir("search-index-korean-jeju");
    let analyzer = SearchIndexAnalyzer::Korean;
    let docs = [(1i64, "제주"), (2, "제주도"), (3, "제주도를")];
    let queries = ["제주", "제주도", "제주도를"];

    type QueryScores = Vec<(String, Vec<(i64, f64)>)>;
    let expected: QueryScores = {
        let mut db = Database::open(&path).unwrap();
        db.query_sql("CREATE TABLE kr_jeju (id BIGINT PRIMARY KEY, body TEXT)")
            .unwrap();
        db.query_sql(
            "CREATE SEARCH INDEX idx_kr_jeju ON kr_jeju (body) WITH (analyzer = 'korean')",
        )
        .unwrap();
        for (id, body) in docs {
            db.query_sql(&format!(
                "INSERT INTO kr_jeju (id, body) VALUES ({id}, '{body}')"
            ))
            .unwrap();
        }
        let mut collected = Vec::new();
        for query in queries {
            let res = db
                .query_sql(&format!(
                    "SELECT id, score FROM text_search('idx_kr_jeju', '{query}', top_k => 10)"
                ))
                .unwrap();
            let actual: Vec<(i64, f64)> = res
                .rows
                .iter()
                .map(|row| {
                    let (Value::Int(id), Value::Float(score)) = (&row["id"], &row["score"]) else {
                        panic!("unexpected row {row:?}");
                    };
                    (*id, *score)
                })
                .collect();

            // Exact BM25 oracle for frozen tag 16 Korean analyzer.
            let qterms = analyzer.query_terms(query);
            let mut doc_terms = Vec::new();
            let mut df = std::collections::BTreeMap::<String, usize>::new();
            let mut total_len = 0_u64;
            for (id, body) in docs {
                let (terms, len) = analyzer.document_terms::<()>(body, |_| Ok(())).unwrap();
                total_len += len;
                for term in terms.keys() {
                    *df.entry(term.clone()).or_default() += 1;
                }
                doc_terms.push((id, terms, len));
            }
            let n = docs.len() as f64;
            let avgdl = total_len as f64 / n;
            let mut oracle = Vec::new();
            for (id, terms, len) in doc_terms {
                let mut score = 0.0;
                for q in &qterms {
                    if let Some(&tf) = terms.get(q) {
                        let d = df.get(q).copied().unwrap_or(0) as f64;
                        let idf = ((n - d + 0.5) / (d + 0.5)).ln_1p();
                        let tf = tf as f64;
                        let norm = 1.2 * (1.0 - 0.75 + 0.75 * len as f64 / avgdl);
                        score += idf * (tf * (1.2 + 1.0)) / (tf + norm);
                    }
                }
                if score > 0.0 {
                    oracle.push((id, score));
                }
            }
            oracle.sort_by(|a, b| b.1.total_cmp(&a.1).then(a.0.cmp(&b.0)));
            assert_eq!(ids(&actual), ids(&oracle), "query={query}");
            for ((_, a), (_, e)) in actual.iter().zip(&oracle) {
                assert_eq!(a.to_bits(), e.to_bits(), "query={query}");
            }

            // Lock frozen v14 asymmetry: bare "제주도" (doc 2) drops "주도", so it ties
            // control "제주" (doc 1) on every query while "제주도를" (doc 3) leads on "제주도를".
            let score_of = |target: i64| actual.iter().find(|(id, _)| *id == target).unwrap().1;
            assert_eq!(
                score_of(1).to_bits(),
                score_of(2).to_bits(),
                "frozen v14 strips '-도' from bare '제주도'; query={query}"
            );
            if query == "제주도를" {
                assert_eq!(ids(&actual), vec![3, 1, 2], "query={query}");
            } else {
                assert_eq!(ids(&actual), vec![1, 2, 3], "query={query}");
            }
            collected.push((query.to_owned(), actual));
        }
        collected
    };

    for checkpoint in [false, true] {
        let mut db = Database::open(&path).unwrap();
        for (query, want) in &expected {
            let res = db
                .query_sql(&format!(
                    "SELECT id, score FROM text_search('idx_kr_jeju', '{query}', top_k => 10)"
                ))
                .unwrap();
            let actual: Vec<(i64, f64)> = res
                .rows
                .iter()
                .map(|row| {
                    let (Value::Int(id), Value::Float(score)) = (&row["id"], &row["score"]) else {
                        panic!("unexpected row {row:?}");
                    };
                    (*id, *score)
                })
                .collect();
            assert_eq!(
                ids(&actual),
                ids(want),
                "checkpoint={checkpoint} query={query}"
            );
            for ((_, a), (_, e)) in actual.iter().zip(want) {
                assert_eq!(
                    a.to_bits(),
                    e.to_bits(),
                    "checkpoint={checkpoint} query={query}"
                );
            }
        }
        if !checkpoint {
            db.checkpoint().unwrap();
        }
    }
    std::fs::remove_dir_all(path).unwrap();
}

#[test]
fn search_index_indic_analyzers_oracle_persistence_and_dump() {
    let path = unique_test_dir("indic-analyzers");
    let cases = [
        (
            "malayalam",
            SearchIndexAnalyzer::Malayalam,
            vec![
                (1i64, "കേരളം മനോഹരമാണ്"),
                (2, "അവന\u{0D4D}\u{200D} കൊച്ചി സന്ദർശിച്ചു"),
                (3, "വീടുകളിൽ വിഷയങ്ങൾ"),
            ],
            vec![
                ("കേരളത്തിൽ", vec![1]),
                ("കേരളത്തിന്റെ", vec![1]),
                ("അവൻ", vec![2]),
                ("ക\u{0D46}\u{0D3E}ച്ചി", vec![2]),
                ("വീട്", vec![3]),
                ("വിഷയം", vec![3]),
            ],
        ),
        (
            "tamil",
            SearchIndexAnalyzer::Tamil,
            vec![
                (1i64, "தமிழ்நாடு அழகானது"),
                (2, "ஶ்ரீ புத்தகங்கள்"),
                (3, "மலை மற்றும் தலை"),
            ],
            vec![
                ("தமிழ்நாட்டில்", vec![1]),
                ("ஸ்ரீ", vec![2]),
                ("புத்தகம்", vec![2]),
                ("மலை", vec![3]),
                ("தலை", vec![3]),
            ],
        ),
        (
            "hindi",
            SearchIndexAnalyzer::Hindi,
            vec![
                (1i64, "किताबें और फ़ाइलें"),
                (2, "चाँद और डॉक्टरों"),
                (3, "विद्यार्थी घर में"),
            ],
            vec![
                ("किताब", vec![1]),
                ("फाइल", vec![1]),
                ("चांद", vec![2]),
                ("डोक्टर", vec![2]),
                ("विद्यार्थियों", vec![3]),
                ("घर", vec![3]),
            ],
        ),
    ];
    type QueryScores = Vec<(String, Vec<(i64, f64)>)>;
    let expected_by_case: Vec<QueryScores> = {
        let mut db = Database::open(&path).unwrap();
        let mut collected = Vec::new();
        for (lang, analyzer, docs, queries) in &cases {
            let tbl = format!("indic_{lang}");
            let idx = format!("idx_{lang}");
            db.query_sql(&format!(
                "CREATE TABLE {tbl} (id BIGINT PRIMARY KEY, body TEXT)"
            ))
            .unwrap();
            db.query_sql(&format!(
                "CREATE SEARCH INDEX {idx} ON {tbl} (body) WITH (analyzer = '{lang}')"
            ))
            .unwrap();
            for (id, body) in docs {
                db.query_sql(&format!(
                    "INSERT INTO {tbl} (id, body) VALUES ({id}, '{body}')"
                ))
                .unwrap();
            }
            let mut per_query = Vec::new();
            for (query, want_ids) in queries {
                let res = db
                    .query_sql(&format!(
                        "SELECT id, score FROM text_search('{idx}', '{query}', top_k => 10)"
                    ))
                    .unwrap();
                let actual: Vec<(i64, f64)> = res
                    .rows
                    .iter()
                    .map(|row| {
                        let (Value::Int(id), Value::Float(score)) = (&row["id"], &row["score"])
                        else {
                            panic!("unexpected row {row:?}");
                        };
                        (*id, *score)
                    })
                    .collect();
                assert_eq!(ids(&actual), *want_ids, "lang={lang} query={query}");
                let mut oracle = Vec::new();
                let qterms = analyzer.query_terms(query);
                let mut doc_terms = Vec::new();
                let mut df = std::collections::BTreeMap::<String, usize>::new();
                let mut total_len = 0_u64;
                for (id, body) in docs {
                    let (terms, len) = analyzer.document_terms::<()>(body, |_| Ok(())).unwrap();
                    total_len += len;
                    for term in terms.keys() {
                        *df.entry(term.clone()).or_default() += 1;
                    }
                    doc_terms.push((*id, terms, len));
                }
                let n = docs.len() as f64;
                let avgdl = total_len as f64 / n;
                for (id, terms, len) in doc_terms {
                    let mut score = 0.0;
                    for q in &qterms {
                        if let Some(&tf) = terms.get(q) {
                            let d = df.get(q).copied().unwrap_or(0) as f64;
                            let idf = ((n - d + 0.5) / (d + 0.5)).ln_1p();
                            let tf = tf as f64;
                            let norm = 1.2 * (1.0 - 0.75 + 0.75 * len as f64 / avgdl);
                            score += idf * (tf * (1.2 + 1.0)) / (tf + norm);
                        }
                    }
                    if score > 0.0 {
                        oracle.push((id, score));
                    }
                }
                oracle.sort_by(|a, b| b.1.total_cmp(&a.1).then(a.0.cmp(&b.0)));
                assert_eq!(ids(&actual), ids(&oracle), "lang={lang} query={query}");
                for ((_, a), (_, e)) in actual.iter().zip(&oracle) {
                    assert_eq!(a.to_bits(), e.to_bits(), "lang={lang} query={query}");
                }
                per_query.push(((*query).to_owned(), actual));
            }
            collected.push(per_query);
        }
        collected
    };

    for checkpoint in [false, true] {
        let mut db = Database::open(&path).unwrap();
        for (case_idx, (lang, _, _, _)) in cases.iter().enumerate() {
            let idx = format!("idx_{lang}");
            for (query, expected) in &expected_by_case[case_idx] {
                let res = db
                    .query_sql(&format!(
                        "SELECT id, score FROM text_search('{idx}', '{query}', top_k => 10)"
                    ))
                    .unwrap();
                let actual: Vec<(i64, f64)> = res
                    .rows
                    .iter()
                    .map(|row| {
                        let (Value::Int(id), Value::Float(score)) = (&row["id"], &row["score"])
                        else {
                            panic!("unexpected row {row:?}");
                        };
                        (*id, *score)
                    })
                    .collect();
                assert_eq!(
                    &actual, expected,
                    "checkpoint={checkpoint} lang={lang} query={query}"
                );
            }
        }
        if !checkpoint {
            db.checkpoint().unwrap();
        }
    }

    let db = Database::open(&path).unwrap();
    let (archive, _) = db.export_logical_dump_archive().unwrap();
    drop(db);
    let (mut imported, _) = Database::import_logical_dump_archive_with_config(
        &archive,
        crate::DatabaseConfig::default(),
    )
    .unwrap();
    for (case_idx, (lang, _, _, _)) in cases.iter().enumerate() {
        let idx = format!("idx_{lang}");
        let defs = imported
            .query_sql(&format!(
                "SELECT indexdef FROM pg_indexes WHERE indexname = '{idx}'"
            ))
            .unwrap();
        assert_eq!(
            defs.rows[0]["indexdef"],
            Value::String(format!(
                "CREATE SEARCH INDEX \"{idx}\" ON public.\"indic_{lang}\" (\"body\") WITH (analyzer = '{lang}')"
            ))
        );
        for (query, expected) in &expected_by_case[case_idx] {
            let res = imported
                .query_sql(&format!(
                    "SELECT id, score FROM text_search('{idx}', '{query}', top_k => 10)"
                ))
                .unwrap();
            let actual: Vec<(i64, f64)> = res
                .rows
                .iter()
                .map(|row| {
                    let (Value::Int(id), Value::Float(score)) = (&row["id"], &row["score"]) else {
                        panic!("unexpected row {row:?}");
                    };
                    (*id, *score)
                })
                .collect();
            assert_eq!(&actual, expected, "dump lang={lang} query={query}");
        }
    }
    drop(imported);
    std::fs::remove_dir_all(path).unwrap();
}
