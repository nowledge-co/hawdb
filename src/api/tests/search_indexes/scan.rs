// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

//! The `Bm25IndexScan` access path: exact Block-Max WAND top-k against the
//! brute-force oracle after shortening churn (and, manually, on generated
//! corpora and churn), block skipping, filters
//! by bounded over-fetch, LIMIT pushdown, EXPLAIN, and the narrow
//! concurrency footprint of a search index source.

use super::*;
use crate::api::ConcurrentTransactionOptions;
use crate::TransactionIsolation;

struct Rng(u64);

impl Rng {
    fn next(&mut self) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0
    }

    fn below(&mut self, bound: u64) -> u64 {
        self.next() % bound.max(1)
    }
}

const ZH: [&str; 4] = ["数据库", "全文搜索", "任务完成", "上下文"];

/// Zipf-like words, some repeated, varying lengths, sometimes Chinese.
fn random_text(rng: &mut Rng) -> String {
    let mut words = Vec::new();
    for _ in 0..1 + rng.below(24) {
        let spread = 1 + rng.below(30);
        let word = rng.below(spread);
        let repeats = if rng.below(10) == 0 {
            1 + rng.below(4)
        } else {
            1
        };
        for _ in 0..repeats {
            words.push(format!("t{word}"));
        }
    }
    if rng.below(3) == 0 {
        words.push(ZH[rng.below(ZH.len() as u64) as usize].to_owned());
    }
    words.join(" ")
}

fn random_query(rng: &mut Rng) -> String {
    match rng.below(6) {
        0 => ZH[rng.below(ZH.len() as u64) as usize].to_owned(),
        1 => "absent".to_owned(),
        _ => (0..1 + rng.below(3))
            .map(|_| {
                let spread = 1 + rng.below(30);
                format!("t{}", rng.below(spread))
            })
            .collect::<Vec<_>>()
            .join(" "),
    }
}

fn insert_rows(db: &mut Database, rows: &[(i64, String, String)]) {
    for chunk in rows.chunks(50) {
        let values = (0..chunk.len())
            .map(|row| {
                let base = row * 3;
                format!(
                    "(${}, ${}, ${}, ${})",
                    base + 1,
                    base + 2,
                    base + 1,
                    base + 3
                )
            })
            .collect::<Vec<_>>()
            .join(", ");
        let parameters = chunk
            .iter()
            .flat_map(|(id, stream, text)| {
                [
                    Value::Int(*id),
                    Value::String(stream.clone()),
                    Value::String(text.clone()),
                ]
            })
            .collect::<Vec<_>>();
        db.query_sql_with_params(
            &format!("INSERT INTO events (id, stream, seq, text) VALUES {values}"),
            &parameters,
        )
        .unwrap();
    }
}

fn filtered_search(db: &mut Database, query: &str, top_k: i64, stream: &str) -> Vec<(i64, f64)> {
    db.query_sql_with_params(
        "SELECT id, score FROM text_search('events_text', $1, top_k => $2) AS e \
         WHERE e.stream = $3 ORDER BY score DESC, id",
        &[
            Value::String(query.into()),
            Value::Int(top_k),
            Value::String(stream.into()),
        ],
    )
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

fn assert_bit_exact(actual: &[(i64, f64)], expected: &[(i64, f64)], context: &str) {
    assert_eq!(ids(actual), ids(expected), "{context}");
    for ((_, actual), (_, expected)) in actual.iter().zip(expected) {
        assert_eq!(actual.to_bits(), expected.to_bits(), "{context}");
    }
}

/// `key=value` pairs of the `Bm25IndexScan` row of `EXPLAIN ANALYZE sql`.
fn scan_evidence(db: &mut Database, sql: &str, parameters: &[Value]) -> BTreeMap<String, String> {
    let rows = db
        .query_sql_with_params(&format!("EXPLAIN ANALYZE {sql}"), parameters)
        .unwrap()
        .rows;
    let scan = rows
        .iter()
        .find(|row| matches!(&row["id"], Value::String(id) if id.contains("Bm25IndexScan")))
        .expect("Bm25IndexScan row");
    let Value::String(info) = &scan["execution info"] else {
        panic!("no execution info: {scan:?}");
    };
    info.split(", ")
        .map(|pair| {
            let (key, value) = pair.split_once('=').expect("key=value");
            (key.to_owned(), value.to_owned())
        })
        .collect()
}

fn fraction(evidence: &BTreeMap<String, String>, key: &str) -> (u64, u64) {
    let (part, whole) = evidence[key].split_once('/').expect("part/whole");
    (part.parse().unwrap(), whole.parse().unwrap())
}

fn number(evidence: &BTreeMap<String, String>, key: &str) -> u64 {
    evidence[key].parse().unwrap()
}

/// A shortened document keeps some terms with their old frequencies, so its
/// blocks' length bounds must drop: otherwise Block-Max WAND would skip the
/// block that now holds the best (shortest) match.
#[test]
fn search_index_scan_stays_exact_after_documents_shorten() {
    let mut db = Database::new();
    db.query_sql(SCHEMA).unwrap();
    db.query_sql(INDEX).unwrap();
    let filler = "w ".repeat(40);
    let rows = (0..600)
        .map(|id| {
            (
                id,
                format!("s{}", id % 4),
                format!("deploy failed {filler}"),
            )
        })
        .collect::<Vec<_>>();
    insert_rows(&mut db, &rows);
    let queries = ["deploy", "deploy failed", "failed"];
    for query in queries {
        assert_matches_oracle(&mut db, query);
    }
    // Late, middle and first-block documents shrink to their two terms.
    for id in [599, 300, 129, 3] {
        db.query_sql_with_params(
            "UPDATE events SET text = 'deploy failed' WHERE id = $1",
            &[Value::Int(id)],
        )
        .unwrap();
    }
    check_block_bounds(&db);
    for (query, k) in [("deploy", 1), ("deploy failed", 4), ("failed", 5)] {
        assert_bit_exact(
            &search(&mut db, query, k),
            &oracle(&mut db, query, k as usize),
            &format!("{query:?} k={k}"),
        );
    }
    let mut expected = ranked_oracle(&mut db, "deploy failed", Some("s1"));
    expected.truncate(2);
    assert_bit_exact(
        &filtered_search(&mut db, "deploy failed", 2, "s1"),
        &expected,
        "filtered rank after shortening",
    );
    assert_eq!(ids(&search(&mut db, "deploy", 4)), [3, 129, 300, 599]);
}

/// The generated differential campaign: random corpora, queries, filters
/// and churn against the brute-force oracle. Manual only, not part of
/// ordinary unit runs or CI: `cargo test --locked -p hawdb --lib
/// search_index_scan_generated_campaign -- --ignored`. The failure message
/// names the corpus seed; `oracle_campaign(seed)` replays it.
#[test]
#[ignore = "explicit local differential campaign"]
fn search_index_scan_generated_campaign() {
    let mut seeds = Rng(0x2545_f491_4f6c_dd1d);
    for corpus in 0..4 {
        oracle_campaign(seeds.next(), corpus);
    }
}

fn oracle_campaign(seed: u64, corpus: i64) {
    let mut rng = Rng(seed | 1);
    {
        let mut db = Database::new();
        db.query_sql(SCHEMA).unwrap();
        db.query_sql(INDEX).unwrap();
        let documents = 300 + 120 * corpus;
        let rows = (0..documents)
            .map(|id| (id, format!("s{}", id % 4), random_text(&mut rng)))
            .collect::<Vec<_>>();
        insert_rows(&mut db, &rows);
        let mut next_id = documents;
        for phase in 0..3 {
            for _ in 0..12 {
                let query = random_query(&mut rng);
                let k = 1 + rng.below(40) as usize;
                let context =
                    format!("seed {seed:#x} corpus {corpus} phase {phase} query {query:?} k={k}");
                assert_bit_exact(
                    &search(&mut db, &query, k as i64),
                    &oracle(&mut db, &query, k),
                    &context,
                );
                let stream = format!("s{}", rng.below(4));
                let mut expected = ranked_oracle(&mut db, &query, Some(&stream));
                expected.truncate(k);
                assert_bit_exact(
                    &filtered_search(&mut db, &query, k as i64, &stream),
                    &expected,
                    &format!("{context} stream {stream}"),
                );
            }
            // Every skip entry still bounds its block.
            layout_rows(&db);
            // Churn: rewrites, shortened documents, deletes and inserts.
            for _ in 0..80 {
                let id = rng.below(next_id as u64) as i64;
                match rng.below(5) {
                    0 => {
                        db.query_sql_with_params(
                            "DELETE FROM events WHERE id = $1",
                            &[Value::Int(id)],
                        )
                        .unwrap();
                    }
                    1 => {
                        // Shorter text keeps some terms with their old
                        // frequencies: their blocks' length bounds must drop.
                        db.query_sql_with_params(
                            "UPDATE events SET text = $1 WHERE id = $2",
                            &[Value::String("t0 t1".into()), Value::Int(id)],
                        )
                        .unwrap();
                    }
                    2 => {
                        insert_rows(
                            &mut db,
                            &[(next_id, format!("s{}", next_id % 4), random_text(&mut rng))],
                        );
                        next_id += 1;
                    }
                    _ => {
                        db.query_sql_with_params(
                            "UPDATE events SET text = $1 WHERE id = $2",
                            &[Value::String(random_text(&mut rng)), Value::Int(id)],
                        )
                        .unwrap();
                    }
                }
            }
        }
    }
}

/// 3,000 documents of varying length share one term; three repeat it, the
/// best early in the corpus. Once the best is retained, a one-row top-k
/// skips every later block that cannot beat it without reading it.
fn dense_corpus(db: &mut Database) {
    db.query_sql(SCHEMA).unwrap();
    db.query_sql(INDEX).unwrap();
    let rows = (0..3_000)
        .map(|id| {
            let text = match id {
                40 => "deploy deploy deploy failed".to_owned(),
                2_200 | 2_900 => "deploy deploy failed".to_owned(),
                _ => {
                    let filler = (0..id % 9)
                        .map(|word| format!("f{}", (id + word) % 101))
                        .collect::<Vec<_>>()
                        .join(" ");
                    format!("deploy step w{} {filler}", id % 97)
                }
            };
            (id, format!("s{}", id % 20), text)
        })
        .collect::<Vec<_>>();
    insert_rows(db, &rows);
}

#[test]
fn search_index_scan_one_row_top_k_skips_most_blocks() {
    let mut db = Database::new();
    dense_corpus(&mut db);
    for (query, k) in [("deploy", 3), ("deploy failed", 3), ("failed", 2)] {
        assert_bit_exact(
            &search(&mut db, query, k),
            &oracle(&mut db, query, k as usize),
            query,
        );
    }
    for (query, k) in [("deploy", 1), ("deploy failed", 1)] {
        assert_bit_exact(
            &search(&mut db, query, k),
            &oracle(&mut db, query, k as usize),
            query,
        );
        let evidence = scan_evidence(
            &mut db,
            "SELECT id, score FROM text_search('events_text', $1, top_k => $2)",
            &[Value::String(query.into()), Value::Int(k)],
        );
        let (visited, total) = fraction(&evidence, "postings_visited");
        assert!(visited * 4 < total, "{query} k={k}: {evidence:?}");
        assert!(
            number(&evidence, "blocks_skipped") * 2 > number(&evidence, "blocks_total"),
            "{query} k={k}: {evidence:?}"
        );
        // Pruned by block bounds, or by term bounds once nothing left could
        // reach the floor.
        assert!(
            number(&evidence, "block_skips") > 0 || evidence["terminated_early"] == "true",
            "{evidence:?}"
        );
        assert_eq!(number(&evidence, "rounds"), 1);
    }
    // The top-1 is the one document repeating the term three times.
    assert_eq!(ids(&search(&mut db, "deploy", 1)), [40]);
}

#[test]
fn search_index_scan_filters_by_bounded_over_fetch() {
    let mut db = Database::new();
    dense_corpus(&mut db);
    // Stream s7 holds none of the best documents: hydrated candidates fail
    // WHERE, and each further round ranks a prefix twice as long. The result
    // is the stream's own top-k under the whole corpus's statistics.
    for (stream, k) in [("s7", 5), ("s0", 2), ("s7", 40)] {
        let mut expected = ranked_oracle(&mut db, "deploy failed", Some(stream));
        expected.truncate(k);
        assert_bit_exact(
            &filtered_search(&mut db, "deploy failed", k as i64, stream),
            &expected,
            stream,
        );
    }
    let evidence = scan_evidence(
        &mut db,
        "SELECT id FROM text_search('events_text', 'deploy', top_k => 5) AS e WHERE e.stream = 's7'",
        &[],
    );
    assert!(number(&evidence, "rounds") > 1, "{evidence:?}");
    // Rounds stop as soon as five s7 rows are accepted: far fewer candidates
    // than the 3,000 matches are ranked, and no round ranks everything.
    assert!(number(&evidence, "final_k") < 3_000, "{evidence:?}");
    let hydration = db
        .query_sql(
            "EXPLAIN ANALYZE SELECT id FROM text_search('events_text', 'deploy', top_k => 5) AS e \
             WHERE e.stream = 's7'",
        )
        .unwrap()
        .rows
        .into_iter()
        .find(|row| matches!(&row["id"], Value::String(id) if id.contains("SearchHydrationExec")))
        .unwrap();
    let Value::Int(hydrated) = hydration["actRows"] else {
        panic!("{hydration:?}");
    };
    assert!((5..=200).contains(&hydrated), "{hydration:?}");
    // A filter nothing satisfies exhausts the ranking and returns no rows.
    let none = db
        .query_sql(
            "SELECT id FROM text_search('events_text', 'failed', top_k => 5) AS e \
             WHERE e.stream = 'nowhere'",
        )
        .unwrap();
    assert!(none.rows.is_empty());
    let evidence = scan_evidence(
        &mut db,
        "SELECT id FROM text_search('events_text', 'failed', top_k => 5) AS e WHERE e.stream = 'nowhere'",
        &[],
    );
    assert_eq!(number(&evidence, "ranked_rows"), 3, "{evidence:?}");
}

#[test]
fn search_index_scan_pushes_limit_in_rank_order_only() {
    let mut db = Database::new();
    dense_corpus(&mut db);
    let expected = oracle(&mut db, "deploy failed", 50);
    for (sql, k, pushed, expected) in [
        (
            "SELECT id, score FROM text_search('events_text', 'deploy failed', top_k => 50) LIMIT 3",
            3,
            true,
            expected[..3].to_vec(),
        ),
        (
            "SELECT id, score FROM text_search('events_text', 'deploy failed', top_k => 50) \
             ORDER BY score DESC LIMIT 2 OFFSET 2",
            4,
            true,
            expected[2..4].to_vec(),
        ),
        (
            // Another order needs the whole top_k window.
            "SELECT id, score FROM text_search('events_text', 'deploy failed', top_k => 50) \
             ORDER BY id LIMIT 3",
            50,
            false,
            {
                let mut window = expected.clone();
                window.sort_by_key(|(id, _)| *id);
                window.truncate(3);
                window
            },
        ),
    ] {
        let rows = db
            .query_sql(sql)
            .unwrap()
            .rows
            .iter()
            .map(|row| {
                let (Value::Int(id), Value::Float(score)) = (&row["id"], &row["score"]) else {
                    panic!("{row:?}");
                };
                (*id, *score)
            })
            .collect::<Vec<_>>();
        assert_bit_exact(&rows, &expected, sql);
        let plan = db.query_sql(&format!("EXPLAIN {sql}")).unwrap().rows;
        let scan = plan
            .iter()
            .find(|row| matches!(&row["id"], Value::String(id) if id.contains("Bm25IndexScan")))
            .unwrap();
        let Value::String(info) = &scan["operator info"] else {
            panic!("{scan:?}");
        };
        assert!(
            info.contains(&format!("top_k=50, k={k}, limit_pushdown={pushed}")),
            "{sql}: {info}"
        );
    }
}

#[test]
fn search_index_scan_explains_its_plan() {
    let mut db = Database::new();
    dense_corpus(&mut db);
    let rows = db
        .query_sql(
            "EXPLAIN SELECT e.id, score FROM text_search('events_text', '数据库 deploy', top_k => 7) AS e \
             WHERE e.stream = 's1' ORDER BY e.seq LIMIT 5",
        )
        .unwrap()
        .rows;
    let lines = rows
        .iter()
        .map(|row| {
            let text = |column: &str| match &row[column] {
                Value::String(text) => text.clone(),
                other => panic!("{column}: {other:?}"),
            };
            format!(
                "{} | {} | {}",
                text("id"),
                text("access object"),
                text("operator info")
            )
        })
        .collect::<Vec<_>>();
    let operators = lines
        .iter()
        .map(|line| {
            line.split('_')
                .next()
                .unwrap()
                .trim_start_matches(['└', '─', ' '])
        })
        .collect::<Vec<_>>();
    assert_eq!(
        operators,
        [
            "LimitExec",
            "TopNExec",
            "ProjectionExec",
            "SelectionExec",
            "SearchHydrationExec",
            "Bm25IndexScan",
        ],
        "{lines:#?}"
    );
    let scan = lines.last().unwrap();
    assert!(
        scan.contains("table:events, search_index:events_text(text)")
            && scan.contains("algorithm=block_max_wand, analyzer=cjk_ngram")
            && scan.contains("terms=[deploy,据库,数据], top_k=7, k=7, limit_pushdown=false"),
        "{scan}"
    );
    assert!(
        lines[3].contains("strategy=bounded_over_fetch"),
        "{}",
        lines[3]
    );
    // ANALYZE adds the scan's work; the statement still runs.
    let evidence = scan_evidence(
        &mut db,
        "SELECT e.id FROM text_search('events_text', 'deploy', top_k => 2) AS e",
        &[],
    );
    for key in [
        "rounds",
        "final_k",
        "ranked_rows",
        "blocks_decoded",
        "blocks_read",
        "blocks_skipped",
        "blocks_total",
        "block_skips",
        "documents_scored",
        "lengths_rows_read",
    ] {
        number(&evidence, key);
    }
    fraction(&evidence, "postings_visited");
    fraction(&evidence, "matched_terms");
}

#[test]
fn search_index_source_writers_take_row_footprints_and_readers_the_source_domain() {
    let mut db = Database::new();
    db.query_sql(SCHEMA).unwrap();
    db.query_sql(INDEX).unwrap();
    db.query_sql("CREATE TABLE other (id BIGINT PRIMARY KEY)")
        .unwrap();
    db.query_sql("CREATE TABLE elsewhere (id BIGINT PRIMARY KEY)")
        .unwrap();
    insert(&mut db, 1, "s", Some("deploy failed"));
    let db = db.into_concurrent();
    // A writer to the indexed table no longer takes a database-wide
    // footprint: a concurrent writer to another table commits.
    let mut other = db
        .begin_transaction(ConcurrentTransactionOptions::optimistic())
        .unwrap();
    other
        .query_sql("INSERT INTO other (id) VALUES (1)")
        .unwrap();
    db.query_sql("INSERT INTO events (id, stream, seq, text) VALUES (2, 's', 2, 'deploy again')")
        .unwrap();
    other.commit().unwrap();
    // Two writers to the source table with disjoint keys both commit; each
    // commit derives its postings from the latest state.
    let mut first = db
        .begin_transaction(ConcurrentTransactionOptions::optimistic())
        .unwrap();
    first
        .query_sql("INSERT INTO events (id, stream, seq, text) VALUES (3, 's', 3, 'deploy three')")
        .unwrap();
    db.query_sql("INSERT INTO events (id, stream, seq, text) VALUES (4, 's', 4, 'deploy four')")
        .unwrap();
    first.commit().unwrap();
    let all = db
        .query_sql("SELECT id FROM text_search('events_text', 'deploy', top_k => 10)")
        .unwrap();
    assert_eq!(all.rows.len(), 4);
    // A serializable transaction that ranked the corpus conflicts with a
    // concurrent change to it: every score depends on the corpus statistics.
    let serializable = ConcurrentTransactionOptions::optimistic()
        .with_isolation(TransactionIsolation::Serializable);
    let mut reader = db.begin_transaction(serializable).unwrap();
    reader
        .query_sql("SELECT id FROM text_search('events_text', 'deploy', top_k => 1)")
        .unwrap();
    reader
        .query_sql("INSERT INTO other (id) VALUES (2)")
        .unwrap();
    db.query_sql(
        "INSERT INTO events (id, stream, seq, text) VALUES (5, 's', 5, 'unrelated words')",
    )
    .unwrap();
    assert!(
        reader
            .commit()
            .unwrap_err()
            .is_retryable_transaction_conflict(),
        "a ranking read must be invalidated by a corpus change"
    );
    // A concurrent write elsewhere does not invalidate it.
    let mut reader = db.begin_transaction(serializable).unwrap();
    reader
        .query_sql("SELECT id FROM text_search('events_text', 'deploy', top_k => 1)")
        .unwrap();
    reader
        .query_sql("INSERT INTO other (id) VALUES (3)")
        .unwrap();
    db.query_sql("INSERT INTO elsewhere (id) VALUES (4)")
        .unwrap();
    reader.commit().unwrap();
}

#[test]
fn search_index_include_filter_columns_pre_filter_wand_and_persist() {
    let path = unique_test_dir("search_index_include_filter");
    let mut db = Database::open(&path).unwrap();
    db.query_sql(
        "CREATE TABLE docs (
            id BIGINT PRIMARY KEY,
            stream TEXT NOT NULL,
            tenant TEXT,
            seq BIGINT NOT NULL,
            score_extra DOUBLE PRECISION,
            body TEXT
        )",
    )
    .unwrap();
    // DDL validation guards for INCLUDE filter columns.
    for (sql, expected) in [
        (
            "CREATE SEARCH INDEX bad ON docs (body) INCLUDE (body)",
            "cannot repeat the indexed text column",
        ),
        (
            "CREATE SEARCH INDEX bad ON docs (body) INCLUDE (stream, stream)",
            "duplicate search index INCLUDE column",
        ),
        (
            "CREATE SEARCH INDEX bad ON docs (body) INCLUDE (missing_col)",
            "missing_col",
        ),
        (
            "CREATE SEARCH INDEX bad ON docs (body) INCLUDE (score_extra)",
            "unsupported filter type",
        ),
    ] {
        let error = db.query_sql(sql).unwrap_err().to_string();
        assert!(error.contains(expected), "{sql}: {error}");
    }
    // Create both an unfiltered index (Layout 3 oracle) and a filtered index (Layout 4).
    db.query_sql("CREATE SEARCH INDEX docs_plain ON docs (body) WITH (analyzer = 'cjk_ngram')")
        .unwrap();
    db.query_sql(
        "CREATE SEARCH INDEX docs_filtered ON docs (body) INCLUDE (stream, tenant) WITH (analyzer = 'cjk_ngram')",
    )
    .unwrap();

    // Populate > 512 rows so both term and filter posting lists flush multiple sealed blocks.
    let mut values = Vec::new();
    for id in 0..600i64 {
        let stream = match id % 20 {
            0 => "rare",
            1..=10 => "common",
            _ => "other",
        };
        let tenant = match id % 7 {
            0 => "NULL".to_owned(),
            1 | 2 => "'t1'".to_owned(),
            _ => "'t2'".to_owned(),
        };
        let body = if id % 29 == 0 {
            "NULL".to_owned()
        } else {
            let extra = "filler ".repeat((id % 9) as usize);
            format!("'deploy failed {extra} doc{id}'")
        };
        values.push(format!("({id}, '{stream}', {tenant}, {id}, 1.5, {body})"));
    }
    for chunk in values.chunks(100) {
        db.query_sql(&format!(
            "INSERT INTO docs (id, stream, tenant, seq, score_extra, body) VALUES {}",
            chunk.join(", ")
        ))
        .unwrap();
    }

    let query_pairs = |db: &mut Database, sql: &str, params: &[Value]| -> Vec<(i64, f64)> {
        db.query_sql_with_params(sql, params)
            .unwrap()
            .rows
            .iter()
            .map(|row| {
                let (Value::Int(id), Value::Float(score)) = (&row["id"], &row["score"]) else {
                    panic!("unexpected row {row:?}");
                };
                (*id, *score)
            })
            .collect()
    };

    // 1. Reject-all filter (`stream = 's3'`): 0 rounds, 0 term blocks read, 0 hydrated rows.
    let empty_sql =
        "SELECT id, score FROM text_search('docs_filtered', 'deploy failed', top_k => 10) WHERE stream = 's3'";
    assert!(query_pairs(&mut db, empty_sql, &[]).is_empty());
    let empty_ev = scan_evidence(&mut db, empty_sql, &[]);
    assert_eq!(number(&empty_ev, "rounds"), 0, "{empty_ev:?}");
    assert_eq!(number(&empty_ev, "blocks_read"), 0, "{empty_ev:?}");
    assert_eq!(number(&empty_ev, "blocks_decoded"), 0, "{empty_ev:?}");
    assert_eq!(number(&empty_ev, "documents_scored"), 0, "{empty_ev:?}");

    // 2. Selective single-column equality (`stream = 'rare'`): bit-exact vs plain index,
    // 1 round, no 4x over-fetch, no SelectionExec in EXPLAIN, filter_skips > 0.
    let plain_rare = query_pairs(
        &mut db,
        "SELECT id, score FROM text_search('docs_plain', 'deploy failed', top_k => 5) WHERE stream = 'rare'",
        &[],
    );
    let filtered_rare_sql =
        "SELECT id, score FROM text_search('docs_filtered', 'deploy failed', top_k => 5) WHERE stream = $1";
    let filtered_rare = query_pairs(&mut db, filtered_rare_sql, &[Value::String("rare".into())]);
    assert_eq!(filtered_rare.len(), 5);
    assert_bit_exact(&filtered_rare, &plain_rare, "stream = 'rare'");
    // Reversed equality (`'rare' = stream`) also pushes down identically.
    let reversed_rare = query_pairs(
        &mut db,
        "SELECT id, score FROM text_search('docs_filtered', 'deploy failed', top_k => 5) WHERE 'rare' = stream",
        &[],
    );
    assert_bit_exact(&reversed_rare, &plain_rare, "'rare' = stream");
    let rare_explain = db
        .query_sql_with_params(
            &format!("EXPLAIN {filtered_rare_sql}"),
            &[Value::String("rare".into())],
        )
        .unwrap();
    assert!(
        rare_explain
            .rows
            .iter()
            .all(|row| !matches!(&row["id"], Value::String(id) if id.contains("SelectionExec"))),
        "fully pushed filter should not emit post-filter SelectionExec: {:?}",
        rare_explain.rows
    );
    let rare_ev = scan_evidence(&mut db, filtered_rare_sql, &[Value::String("rare".into())]);
    assert_eq!(number(&rare_ev, "rounds"), 1, "{rare_ev:?}");
    assert_eq!(number(&rare_ev, "final_k"), 5, "{rare_ev:?}");
    assert_eq!(number(&rare_ev, "pushed_filters"), 1, "{rare_ev:?}");
    assert!(number(&rare_ev, "filter_skips") > 0, "{rare_ev:?}");

    // 3. Disjunction (`IN`) with missing value & NULL, `IS NULL`, and compound `AND`.
    for (label, where_clause) in [
        ("in_list", "stream IN ('rare', 'other', 'missing', NULL)"),
        ("is_null", "tenant IS NULL"),
        ("compound_and", "stream = 'rare' AND tenant = 't1'"),
        ("mixed_residual", "stream = 'rare' AND seq > 200"),
    ] {
        let plain = query_pairs(
            &mut db,
            &format!(
                "SELECT id, score FROM text_search('docs_plain', 'deploy failed', top_k => 8) WHERE {where_clause}"
            ),
            &[],
        );
        let filtered_sql = format!(
            "SELECT id, score FROM text_search('docs_filtered', 'deploy failed', top_k => 8) WHERE {where_clause}"
        );
        let filtered = query_pairs(&mut db, &filtered_sql, &[]);
        assert!(!filtered.is_empty(), "{label} should match rows");
        assert_bit_exact(&filtered, &plain, label);
        let ev = scan_evidence(&mut db, &filtered_sql, &[]);
        if label != "mixed_residual" {
            assert_eq!(number(&ev, "rounds"), 1, "{label}: {ev:?}");
        }
    }

    // 4. Unsatisfiable `= NULL` / `IN (NULL)` returns 0 rows without decoding blocks,
    // while invalid column names still fail semantic binding.
    for unsatisfiable in ["stream = NULL", "stream IN (NULL)"] {
        let sql = format!(
            "SELECT id, score FROM text_search('docs_filtered', 'deploy', top_k => 5) WHERE {unsatisfiable}"
        );
        assert!(query_pairs(&mut db, &sql, &[]).is_empty());
        let ev = scan_evidence(&mut db, &sql, &[]);
        assert_eq!(number(&ev, "rounds"), 0, "{unsatisfiable}: {ev:?}");
        assert_eq!(number(&ev, "blocks_decoded"), 0, "{unsatisfiable}: {ev:?}");
    }
    assert!(db
        .query_sql(
            "SELECT absent FROM text_search('docs_filtered', 'deploy', top_k => 5) WHERE stream = NULL"
        )
        .is_err());

    // 5. Filter-only UPDATE (text unchanged), text NULL <-> non-NULL transitions, and DELETEs.
    db.query_sql("UPDATE docs SET stream = 'migrated', tenant = 't_new' WHERE id IN (1, 2, 3)")
        .unwrap();
    db.query_sql("UPDATE docs SET body = NULL WHERE id = 20")
        .unwrap();
    db.query_sql("DELETE FROM docs WHERE id IN (40, 60)")
        .unwrap();
    for where_clause in [
        "stream = 'migrated'",
        "stream = 'migrated' AND tenant = 't_new'",
        "stream = 'rare'",
        "stream = 'common'",
    ] {
        let plain = query_pairs(
            &mut db,
            &format!(
                "SELECT id, score FROM text_search('docs_plain', 'deploy failed', top_k => 15) WHERE {where_clause}"
            ),
            &[],
        );
        let filtered = query_pairs(
            &mut db,
            &format!(
                "SELECT id, score FROM text_search('docs_filtered', 'deploy failed', top_k => 15) WHERE {where_clause}"
            ),
            &[],
        );
        assert_bit_exact(&filtered, &plain, &format!("after dml: {where_clause}"));
    }

    // 6. Verify pg_indexes DDL, WAL replay reopen, and checkpoint + reopen.
    let check_pg_indexes = |db: &mut Database| {
        let defs = db
            .query_sql(
                "SELECT indexname, indexdef FROM pg_indexes WHERE tablename = 'docs' ORDER BY indexname",
            )
            .unwrap();
        let filtered_def = defs
            .rows
            .iter()
            .find(|r| r["indexname"] == Value::String("docs_filtered".into()))
            .expect("docs_filtered in pg_indexes");
        assert_eq!(
            filtered_def["indexdef"],
            Value::String(
                "CREATE SEARCH INDEX \"docs_filtered\" ON public.\"docs\" (\"body\") INCLUDE (\"stream\", \"tenant\") WITH (analyzer = 'cjk_ngram')"
                    .into()
            )
        );
    };
    check_pg_indexes(&mut db);
    let expected_migrated = query_pairs(
        &mut db,
        "SELECT id, score FROM text_search('docs_filtered', 'deploy failed', top_k => 10) WHERE stream = 'migrated'",
        &[],
    );
    drop(db);
    // Reopen from WAL replay.
    let mut reopened = Database::open(&path).unwrap();
    check_pg_indexes(&mut reopened);
    assert_bit_exact(
        &query_pairs(
            &mut reopened,
            "SELECT id, score FROM text_search('docs_filtered', 'deploy failed', top_k => 10) WHERE stream = 'migrated'",
            &[],
        ),
        &expected_migrated,
        "after WAL reopen",
    );
    // Checkpoint and reopen again.
    reopened.checkpoint().unwrap();
    drop(reopened);
    let mut checkpointed = Database::open(&path).unwrap();
    check_pg_indexes(&mut checkpointed);
    assert_bit_exact(
        &query_pairs(
            &mut checkpointed,
            "SELECT id, score FROM text_search('docs_filtered', 'deploy failed', top_k => 10) WHERE stream = 'migrated'",
            &[],
        ),
        &expected_migrated,
        "after checkpoint reopen",
    );

    // 7. Deleting every row leaves the filtered index completely empty.
    checkpointed
        .query_sql("DELETE FROM docs WHERE id >= 0")
        .unwrap();
    assert_eq!(
        checkpointed
            .runtime
            .get()
            .unwrap()
            .store
            .relational_state()
            .row_count("docs_filtered"),
        0
    );
    drop(checkpointed);
    std::fs::remove_dir_all(&path).unwrap();
}

#[test]
fn search_index_include_filter_keys_respect_blocking_memory_budget() {
    let path = unique_test_dir("search_index_filter_budget");
    let mut db = Database::open(&path).unwrap();
    db.query_sql(
        "CREATE TABLE docs (
            id BIGINT PRIMARY KEY,
            tenant TEXT NOT NULL,
            body TEXT NOT NULL
        )",
    )
    .unwrap();
    db.query_sql("CREATE SEARCH INDEX docs_filtered ON docs (body) INCLUDE (tenant)")
        .unwrap();

    let large = "x".repeat(16 * 1024);
    let missing_a = "m".repeat(12 * 1024);
    let missing_b = "n".repeat(12 * 1024);
    let repeated_where = (0..12)
        .map(|_| "tenant = $1")
        .collect::<Vec<_>>()
        .join(" AND ");
    let repeated_sql = format!(
        "SELECT id, score FROM text_search('docs_filtered', 'deploy', top_k => 5) WHERE {repeated_where}"
    );
    let missing_in_sql = "SELECT id, score FROM text_search('docs_filtered', 'deploy', top_k => 5) WHERE tenant IN ($1, $2)";

    // Under a small blocking budget on an empty corpus, planning must not allocate
    // filter keys ahead of query memory admission, and both SELECT and EXPLAIN ANALYZE
    // must deterministically enforce the blocking budget.
    let saved_blocking = db.config.execution_memory.blocking_operator_bytes;
    db.config.execution_memory.blocking_operator_bytes =
        std::num::NonZeroUsize::new(8 * 1024).unwrap();
    for sql in [
        repeated_sql.as_str(),
        &format!("EXPLAIN ANALYZE {repeated_sql}"),
    ] {
        let error = db
            .query_sql_with_params(sql, &[Value::String(large.clone())])
            .unwrap_err()
            .to_string();
        assert!(
            error.contains("blocking_state") && error.contains("8192-byte budget"),
            "empty corpus repeated large param must enforce blocking budget ({sql}): {error}"
        );
    }

    // Populate documents (including one matching a moderately large tenant value).
    db.config.execution_memory.blocking_operator_bytes = saved_blocking;
    let medium = "k".repeat(12 * 1024);
    db.query_sql_with_params(
        "INSERT INTO docs (id, tenant, body) VALUES (1, $1, 'deploy service'), (2, 'other', 'deploy service')",
        &[Value::String(medium.clone())],
    )
    .unwrap();

    // Populated corpus with a tight blocking budget (8 KiB < encoded filter key):
    // both repeated large parameters and missing IN values must fail admission
    // before encoding/dictionary lookup, including under EXPLAIN ANALYZE.
    db.config.execution_memory.blocking_operator_bytes =
        std::num::NonZeroUsize::new(8 * 1024).unwrap();
    for (label, sql, params) in [
        (
            "repeated_param_select",
            repeated_sql.clone(),
            vec![Value::String(large.clone())],
        ),
        (
            "repeated_param_explain_analyze",
            format!("EXPLAIN ANALYZE {repeated_sql}"),
            vec![Value::String(large)],
        ),
        (
            "missing_in_select",
            missing_in_sql.to_owned(),
            vec![
                Value::String(missing_a.clone()),
                Value::String(missing_b.clone()),
            ],
        ),
        (
            "missing_in_explain_analyze",
            format!("EXPLAIN ANALYZE {missing_in_sql}"),
            vec![Value::String(missing_a), Value::String(missing_b)],
        ),
    ] {
        let error = db
            .query_sql_with_params(&sql, &params)
            .unwrap_err()
            .to_string();
        assert!(
            error.contains("Bm25IndexScan")
                && error.contains("blocking_state")
                && error.contains("8192-byte budget"),
            "{label} must fail Bm25IndexScan blocking_state admission: {error}"
        );
    }

    // With a budget that admits the single retained key + scan overhead (while
    // borrowing the missing IN key so misses retain zero key bytes), the query succeeds.
    db.config.execution_memory.blocking_operator_bytes =
        std::num::NonZeroUsize::new(128 * 1024).unwrap();
    let rows = db
        .query_sql_with_params(
            missing_in_sql,
            &[Value::String(medium), Value::String("m".repeat(12 * 1024))],
        )
        .unwrap()
        .rows;
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0]["id"], Value::Int(1));

    drop(db);
    std::fs::remove_dir_all(&path).unwrap();
}

#[test]
fn search_index_include_filter_high_cardinality_in_list_uses_ordered_union_and_accounts_work() {
    let path = unique_test_dir("search_index_filter_high_card_in");
    let mut db = Database::open(&path).unwrap();
    db.query_sql(
        "CREATE TABLE docs (
            id BIGINT PRIMARY KEY,
            tenant TEXT NOT NULL,
            body TEXT NOT NULL
        )",
    )
    .unwrap();
    db.query_sql("CREATE SEARCH INDEX docs_plain ON docs (body)")
        .unwrap();
    db.query_sql("CREATE SEARCH INDEX docs_filtered ON docs (body) INCLUDE (tenant)")
        .unwrap();

    // N distinct included values all matching `'deploy'`. An IN list covering
    // N - 1 values avoids the all-documents shortcut while exercising a wide
    // FilterDisjunction::Union across every document.
    const N: usize = 256;
    let mut values = Vec::with_capacity(N);
    for id in 0..N {
        let extra = "pad ".repeat(id % 7);
        values.push(format!("({id}, 't{id}', 'deploy {extra} item{id}')"));
    }
    for chunk in values.chunks(64) {
        db.query_sql(&format!(
            "INSERT INTO docs (id, tenant, body) VALUES {}",
            chunk.join(", ")
        ))
        .unwrap();
    }

    let in_list = (0..(N - 1))
        .map(|id| format!("'t{id}'"))
        .collect::<Vec<_>>()
        .join(", ");
    let plain_sql = format!(
        "SELECT id, score FROM text_search('docs_plain', 'deploy', top_k => {N}) WHERE tenant IN ({in_list})"
    );
    let filtered_sql = format!(
        "SELECT id, score FROM text_search('docs_filtered', 'deploy', top_k => {N}) WHERE tenant IN ({in_list})"
    );

    let query_pairs = |db: &mut Database, sql: &str| -> Vec<(i64, f64)> {
        db.query_sql(sql)
            .unwrap()
            .rows
            .iter()
            .map(|row| {
                let (Value::Int(id), Value::Float(score)) = (&row["id"], &row["score"]) else {
                    panic!("unexpected row {row:?}");
                };
                (*id, *score)
            })
            .collect()
    };
    let plain = query_pairs(&mut db, &plain_sql);
    let filtered = query_pairs(&mut db, &filtered_sql);
    assert_eq!(filtered.len(), N - 1);
    assert_bit_exact(&filtered, &plain, "high-cardinality IN(N-1)");

    // With an ordered min-heap union, each branch is probed once on init and
    // once when advancing/exhausting (O(N) probes vs O(N^2) = 65,025).
    let ev = scan_evidence(&mut db, &filtered_sql, &[]);
    let probes = number(&ev, "filter_probes");
    assert!(
        probes <= (3 * N) as u64,
        "ordered union probes must stay linear in N (got {probes}, N={N}): {ev:?}"
    );
    assert_eq!(number(&ev, "rounds"), 1, "{ev:?}");

    // Tightening candidate work admission must deterministically refuse the
    // high-cardinality IN scan through work accounting.
    let saved_work = db.config.max_read_intermediate_rows;
    db.config.max_read_intermediate_rows = Some(200);
    let error = db.query_sql(&filtered_sql).unwrap_err().to_string();
    assert!(
        error.contains("candidate work admission") || error.contains("read budget"),
        "tight candidate work budget must refuse wide IN disjunction: {error}"
    );
    db.config.max_read_intermediate_rows = saved_work;

    drop(db);
    std::fs::remove_dir_all(&path).unwrap();
}

#[test]
fn search_index_include_filter_mixed_numeric_equality_stays_residual_and_matches_plain() {
    let path = unique_test_dir("search_index_filter_mixed_numeric");
    let mut db = Database::open(&path).unwrap();
    db.query_sql(
        "CREATE TABLE docs (
            id BIGINT PRIMARY KEY,
            tenant BIGINT NOT NULL,
            body TEXT NOT NULL
        )",
    )
    .unwrap();
    db.query_sql("CREATE SEARCH INDEX docs_plain ON docs (body)")
        .unwrap();
    db.query_sql("CREATE SEARCH INDEX docs_filtered ON docs (body) INCLUDE (tenant)")
        .unwrap();

    db.query_sql(
        "INSERT INTO docs (id, tenant, body) VALUES
            (1, 1, 'deploy service alpha'),
            (2, 7, 'deploy service beta beta'),
            (3, 7, 'deploy service gamma'),
            (4, 8, 'deploy service delta')",
    )
    .unwrap();

    let query_pairs = |db: &mut Database, sql: &str, params: &[Value]| -> Vec<(i64, f64)> {
        db.query_sql_with_params(sql, params)
            .unwrap()
            .rows
            .iter()
            .map(|row| {
                let (Value::Int(id), Value::Float(score)) = (&row["id"], &row["score"]) else {
                    panic!("unexpected row {row:?}");
                };
                (*id, *score)
            })
            .collect()
    };

    // Mixed BIGINT = DOUBLE PRECISION equality, reversed equality, and mixed IN list
    // (including a fractional float that must not match) must stay residual and match
    // the plain index bit-for-bit on IDs and scores.
    for (label, where_clause, params, expected_len) in [
        ("eq_float_whole", "tenant = $1", vec![Value::Float(7.0)], 2),
        (
            "eq_float_fractional",
            "tenant = $1",
            vec![Value::Float(7.5)],
            0,
        ),
        (
            "rev_eq_float_whole",
            "$1 = tenant",
            vec![Value::Float(7.0)],
            2,
        ),
        (
            "rev_eq_float_fractional",
            "$1 = tenant",
            vec![Value::Float(7.5)],
            0,
        ),
        (
            "mixed_in_list",
            "tenant IN (1, $1, $2)",
            vec![Value::Float(7.0), Value::Float(7.5)],
            3,
        ),
    ] {
        let plain_sql = format!(
            "SELECT id, score FROM text_search('docs_plain', 'deploy', top_k => 10) WHERE {where_clause}"
        );
        let filtered_sql = format!(
            "SELECT id, score FROM text_search('docs_filtered', 'deploy', top_k => 10) WHERE {where_clause}"
        );
        let plain = query_pairs(&mut db, &plain_sql, &params);
        let filtered = query_pairs(&mut db, &filtered_sql, &params);
        assert_eq!(filtered.len(), expected_len, "{label}");
        assert_bit_exact(&filtered, &plain, label);

        // Confirm the mixed-type predicate remained residual (not pushed into the index).
        let ev = scan_evidence(&mut db, &filtered_sql, &params);
        assert!(
            !ev.contains_key("pushed_filters"),
            "{label} should stay residual instead of pushing unsafe float key: {ev:?}"
        );
    }

    // Exact BIGINT equality still pushes down cleanly.
    let exact_sql =
        "SELECT id, score FROM text_search('docs_filtered', 'deploy', top_k => 10) WHERE tenant = $1";
    let exact_plain = query_pairs(
        &mut db,
        "SELECT id, score FROM text_search('docs_plain', 'deploy', top_k => 10) WHERE tenant = $1",
        &[Value::Int(7)],
    );
    let exact_filtered = query_pairs(&mut db, exact_sql, &[Value::Int(7)]);
    assert_eq!(exact_filtered.len(), 2);
    assert_bit_exact(&exact_filtered, &exact_plain, "exact BIGINT = $1");
    let exact_ev = scan_evidence(&mut db, exact_sql, &[Value::Int(7)]);
    assert_eq!(number(&exact_ev, "pushed_filters"), 1, "{exact_ev:?}");

    drop(db);
    std::fs::remove_dir_all(&path).unwrap();
}

#[test]
fn search_index_include_filter_authoritative_out_of_core_maintains_and_reopens() {
    use hawdb_storage::config::{RelationalIndexMode, StorageResidencyMode};
    let path = unique_test_dir("search_index_filter_authoritative_ooc");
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
        let mut db = Database::open(&path).unwrap();
        db.query_sql(
            "CREATE TABLE docs (
                id BIGINT PRIMARY KEY,
                space_id TEXT NOT NULL,
                status TEXT,
                body TEXT NOT NULL
            )",
        )
        .unwrap();
        db.query_sql("CREATE SEARCH INDEX docs_plain ON docs (body)")
            .unwrap();
        db.query_sql("CREATE SEARCH INDEX docs_filtered ON docs (body) INCLUDE (space_id, status)")
            .unwrap();
        db.query_sql(
            "INSERT INTO docs (id, space_id, status, body) VALUES
                (1, 's1', 'active', 'deploy service alpha'),
                (2, 's2', NULL, 'deploy service beta')",
        )
        .unwrap();
        db.checkpoint().unwrap();
    }

    let assert_parity = |db: &mut Database, label: &str| {
        for (where_clause, expected_pushed) in [
            ("space_id = 's1'", 1u64),
            ("space_id = 's1' AND status = 'active'", 2u64),
            ("space_id IN ('s1', 's3') AND status IS NULL", 2u64),
        ] {
            let plain_sql = format!(
                "SELECT id, score FROM text_search('docs_plain', 'deploy', top_k => 50) WHERE {where_clause}"
            );
            let filtered_sql = format!(
                "SELECT id, score FROM text_search('docs_filtered', 'deploy', top_k => 50) WHERE {where_clause}"
            );
            let query_pairs = |db: &mut Database, sql: &str| -> Vec<(i64, f64)> {
                db.query_sql(sql)
                    .unwrap()
                    .rows
                    .iter()
                    .map(|row| {
                        let (Value::Int(id), Value::Float(score)) = (&row["id"], &row["score"])
                        else {
                            panic!("unexpected row {row:?}");
                        };
                        (*id, *score)
                    })
                    .collect()
            };
            let plain = query_pairs(db, &plain_sql);
            let filtered = query_pairs(db, &filtered_sql);
            assert_bit_exact(&filtered, &plain, &format!("{label} ({where_clause})"));
            let ev = scan_evidence(db, &filtered_sql, &[]);
            assert_eq!(number(&ev, "pushed_filters"), expected_pushed, "{ev:?}");
        }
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
            "authoritative INCLUDE search index must stay out-of-core metadata-only"
        );
        // Bulk insert > 300 rows so both term and filter posting tails flush
        // into sealed blocks under sparse hydration.
        for chunk_start in (10..330i64).step_by(64) {
            let chunk_end = (chunk_start + 64).min(330);
            let values = (chunk_start..chunk_end)
                .map(|id| {
                    let space = if id % 3 == 0 { "s1" } else { "s2" };
                    let status = if id % 5 == 0 {
                        "NULL"
                    } else if id % 2 == 0 {
                        "'active'"
                    } else {
                        "'archived'"
                    };
                    format!("({id}, '{space}', {status}, 'deploy batch doc{id}')")
                })
                .collect::<Vec<_>>()
                .join(", ");
            db.query_sql(&format!(
                "INSERT INTO docs (id, space_id, status, body) VALUES {values}"
            ))
            .unwrap();
        }
        assert_parity(&mut db, "after bulk insert");
        // Filter-only UPDATE (text unchanged), text+filter UPDATE, and DELETE
        // on rows whose postings live in sealed filter blocks.
        db.query_sql("UPDATE docs SET space_id = 's3', status = NULL WHERE id = 12")
            .unwrap();
        db.query_sql(
            "UPDATE docs SET space_id = 's1', status = 'active', body = 'deploy deploy updated' WHERE id = 15",
        )
        .unwrap();
        db.query_sql("DELETE FROM docs WHERE id IN (10, 18, 24)")
            .unwrap();
        assert_parity(&mut db, "after filter-only update, full update, and delete");
        db.checkpoint().unwrap();
        // Additional uncheckpointed WAL writes (including filter-only UPDATE)
        // to exercise exact WAL replay-access recovery under Authoritative + OutOfCore.
        db.query_sql("UPDATE docs SET status = 'active' WHERE id = 20")
            .unwrap();
        db.query_sql("DELETE FROM docs WHERE id = 12").unwrap();
        assert_parity(&mut db, "after post-checkpoint WAL mutations");
    }

    // Reopen read-write (replays WAL tail under Authoritative + OutOfCore) and verify parity.
    {
        let mut db = Database::open_with_config(&path, authoritative_config(false)).unwrap();
        assert_parity(&mut db, "after WAL reopen");
        db.checkpoint().unwrap();
    }
    // Reopen strict read-only after checkpoint.
    {
        let mut db = Database::open_with_config(&path, authoritative_config(true)).unwrap();
        assert_parity(&mut db, "after strict read-only reopen");
    }

    drop(std::fs::remove_dir_all(&path));
}

#[test]
fn search_index_include_filter_write_path_admits_zero_heavy_bytea_before_allocating() {
    use hawdb_storage::relational::{
        search_index_filter_key_encoded_len, RelationalMutationLimits, RelationalOverflowConfig,
        RelationalValueRef,
    };

    let mut db = Database::new();
    db.query_sql(
        "CREATE TABLE docs (
            id BIGINT PRIMARY KEY,
            tag TEXT NOT NULL,
            blob BYTEA NOT NULL,
            body TEXT NOT NULL
        )",
    )
    .unwrap();
    db.query_sql("CREATE SEARCH INDEX docs_filtered ON docs (body) INCLUDE (tag, blob)")
        .unwrap();

    let seed_blob = vec![1u8; 32];
    db.query_sql_with_params(
        "INSERT INTO docs (id, tag, blob, body) VALUES (1, 'seed', $1, 'deploy baseline')",
        &[Value::Binary(seed_blob)],
    )
    .unwrap();

    // A zero-filled N-byte BYTEA expands to 2N + 12 encoded bytes in the
    // ordered filter key. Pick a maintenance payload budget large enough to
    // read the source row and admit the first INCLUDE column, but smaller than
    // adding the 2N + 12 encoded key for the second column.
    let tag = "a".repeat(8 * 1024);
    let zero_heavy = vec![0u8; 64 * 1024];
    let encoded_blob_len =
        search_index_filter_key_encoded_len(RelationalValueRef::Bytea(&zero_heavy));
    assert_eq!(encoded_blob_len, 2 * zero_heavy.len() + 12);

    let state = db.runtime.get().unwrap().store.relational_state().clone();
    let before_docs_rows = state.row_count("docs");
    let before_index_rows = state.row_count("docs_filtered");

    let insert = crate::relational_sql::compile_relational_statement_sql(
        "INSERT INTO docs (id, tag, blob, body) VALUES (2, $1, $2, 'deploy zero')",
        &[
            Value::String(tag.clone()),
            Value::Binary(zero_heavy.clone()),
        ],
        &state,
    )
    .unwrap();

    let tight_limits = RelationalMutationLimits {
        max_rows: std::num::NonZeroUsize::new(64).unwrap(),
        max_payload_bytes: std::num::NonZeroUsize::new(128 * 1024).unwrap(),
    };
    let error = state
        .stage_transaction(
            insert.clone(),
            tight_limits,
            RelationalOverflowConfig::default(),
        )
        .unwrap_err()
        .to_string();
    assert!(
        error.contains("payload budget"),
        "zero-heavy BYTEA INCLUDE write must refuse under tight maintenance payload budget: {error}"
    );

    // Source table and search index state remain completely unchanged.
    assert_eq!(state.row_count("docs"), before_docs_rows);
    assert_eq!(state.row_count("docs_filtered"), before_index_rows);
    assert!(db
        .query_sql("SELECT id FROM docs WHERE id = 2")
        .unwrap()
        .rows
        .is_empty());
    let before_search = db
        .query_sql("SELECT id FROM text_search('docs_filtered', 'deploy', top_k => 10)")
        .unwrap()
        .rows;
    assert_eq!(before_search.len(), 1);
    assert_eq!(before_search[0]["id"], Value::Int(1));

    // Retrying with sufficient payload headroom stages cleanly, and committing
    // makes the zero-heavy BYTEA filter value queryable via pushed-down search.
    let generous_limits = RelationalMutationLimits {
        max_rows: std::num::NonZeroUsize::new(64).unwrap(),
        max_payload_bytes: std::num::NonZeroUsize::new(1024 * 1024).unwrap(),
    };
    let staged = state
        .stage_transaction(insert, generous_limits, RelationalOverflowConfig::default())
        .expect("retry with sufficient headroom must succeed");
    assert_eq!(staged.row_count("docs"), before_docs_rows + 1);
    assert!(staged.row_count("docs_filtered") > before_index_rows);

    db.query_sql_with_params(
        "INSERT INTO docs (id, tag, blob, body) VALUES (2, $1, $2, 'deploy zero')",
        &[Value::String(tag), Value::Binary(zero_heavy.clone())],
    )
    .unwrap();
    let sql = "SELECT id FROM text_search('docs_filtered', 'deploy', top_k => 10) WHERE blob = $1";
    let matched = db
        .query_sql_with_params(sql, &[Value::Binary(zero_heavy.clone())])
        .unwrap()
        .rows;
    assert_eq!(matched.len(), 1);
    assert_eq!(matched[0]["id"], Value::Int(2));
    let ev = scan_evidence(&mut db, sql, &[Value::Binary(zero_heavy)]);
    assert_eq!(number(&ev, "pushed_filters"), 1, "{ev:?}");
}

#[test]
fn search_index_include_filter_chunked_resumable_backfill_persists_and_matches_plain() {
    use crate::SearchIndexBackfillOptions;

    let path = unique_test_dir("search_index_filter_chunked_backfill");
    {
        let mut db = Database::open(&path).unwrap();
        db.query_sql(
            "CREATE TABLE docs (
                id BIGINT PRIMARY KEY,
                tenant TEXT NOT NULL,
                status TEXT,
                body TEXT NOT NULL
            )",
        )
        .unwrap();
        let values = (1..=20i64)
            .map(|id| {
                let tenant = if id % 2 == 0 { "t1" } else { "t2" };
                let status = if id % 5 == 0 {
                    "NULL"
                } else if id % 3 == 0 {
                    "'archived'"
                } else {
                    "'active'"
                };
                format!("({id}, '{tenant}', {status}, 'deploy service doc{id}')")
            })
            .collect::<Vec<_>>()
            .join(", ");
        db.query_sql(&format!(
            "INSERT INTO docs (id, tenant, status, body) VALUES {values}"
        ))
        .unwrap();
        db.query_sql("CREATE SEARCH INDEX docs_plain ON docs (body)")
            .unwrap();

        let created = db
            .create_search_index_deferred(
                "CREATE SEARCH INDEX docs_filtered ON docs (body) INCLUDE (tenant, status)",
            )
            .unwrap();
        assert_eq!(created, "docs_filtered");
        assert!(db.search_index_backfill_pending("docs_filtered").unwrap());
        let err = db
            .query_sql("SELECT id FROM text_search('docs_filtered', 'deploy', top_k => 5)")
            .unwrap_err()
            .to_string();
        assert!(err.contains("backfill is still in progress"), "{err}");

        let step1 = db
            .backfill_search_index_chunk(
                "docs_filtered",
                SearchIndexBackfillOptions {
                    chunk_rows: 5,
                    chunk_work_units: 1000,
                },
            )
            .unwrap();
        assert_eq!(step1.rows_backfilled, 5);
        assert!(!step1.completed);
        assert!(db.search_index_backfill_pending("docs_filtered").unwrap());

        // Live writes mid-backfill: filter-only UPDATE & DELETE behind cursor,
        // UPDATE & INSERT ahead of cursor.
        db.query_sql("UPDATE docs SET tenant = 't1', status = 'active' WHERE id = 1")
            .unwrap();
        db.query_sql("DELETE FROM docs WHERE id = 3").unwrap();
        db.query_sql(
            "UPDATE docs SET tenant = 't1', status = 'active', body = 'deploy deploy boosted' WHERE id = 15",
        )
        .unwrap();
        db.query_sql(
            "INSERT INTO docs (id, tenant, status, body) VALUES (25, 't1', NULL, 'deploy late')",
        )
        .unwrap();

        // Checkpoint mid-backfill (persists layout tag 6).
        db.checkpoint().unwrap();
    }

    // Reopen mid-backfill: layout tag 6 preserves INCLUDE columns and pending state.
    {
        let mut db = Database::open(&path).unwrap();
        assert!(db.search_index_backfill_pending("docs_filtered").unwrap());
        assert!(db
            .query_sql("SELECT id FROM text_search('docs_filtered', 'deploy', top_k => 5)")
            .is_err());

        loop {
            let step = db
                .backfill_search_index_chunk(
                    "docs_filtered",
                    SearchIndexBackfillOptions {
                        chunk_rows: 6,
                        chunk_work_units: 1000,
                    },
                )
                .unwrap();
            if step.completed {
                break;
            }
        }
        assert!(!db.search_index_backfill_pending("docs_filtered").unwrap());
        // Checkpoint completed index (flips layout tag 6 -> 4).
        db.checkpoint().unwrap();
    }

    // Reopen after completion and verify bit-exact parity + pushed-down filters.
    {
        let mut db = Database::open(&path).unwrap();
        assert!(!db.search_index_backfill_pending("docs_filtered").unwrap());
        for (where_clause, expected_pushed) in [
            ("tenant = 't1' AND status = 'active'", 2u64),
            ("tenant = 't1' AND status IS NULL", 2u64),
            ("tenant = 't2'", 1u64),
        ] {
            let plain_sql = format!(
                "SELECT id, score FROM text_search('docs_plain', 'deploy', top_k => 50) WHERE {where_clause}"
            );
            let filtered_sql = format!(
                "SELECT id, score FROM text_search('docs_filtered', 'deploy', top_k => 50) WHERE {where_clause}"
            );
            let query_pairs = |db: &mut Database, sql: &str| -> Vec<(i64, f64)> {
                db.query_sql(sql)
                    .unwrap()
                    .rows
                    .iter()
                    .map(|row| {
                        let (Value::Int(id), Value::Float(score)) = (&row["id"], &row["score"])
                        else {
                            panic!("unexpected row {row:?}");
                        };
                        (*id, *score)
                    })
                    .collect()
            };
            let plain = query_pairs(&mut db, &plain_sql);
            let filtered = query_pairs(&mut db, &filtered_sql);
            assert!(!filtered.is_empty(), "{where_clause}");
            assert_bit_exact(&filtered, &plain, where_clause);
            let ev = scan_evidence(&mut db, &filtered_sql, &[]);
            assert_eq!(number(&ev, "pushed_filters"), expected_pushed, "{ev:?}");
        }
    }

    std::fs::remove_dir_all(&path).unwrap();
}

#[test]
fn search_index_unicode_fold_include_deferred_backfill_and_reopen() {
    use crate::SearchIndexBackfillOptions;

    let path = unique_test_dir("search_index_unicode_fold_include_deferred");
    {
        let mut db = Database::open(&path).unwrap();
        db.query_sql(
            "CREATE TABLE docs (
                id BIGINT PRIMARY KEY,
                tenant TEXT NOT NULL,
                status TEXT,
                body TEXT NOT NULL
            )",
        )
        .unwrap();
        let values = (1..=20i64)
            .map(|id| {
                let tenant = if id % 2 == 0 { "t1" } else { "t2" };
                let status = if id % 5 == 0 {
                    "NULL"
                } else if id % 3 == 0 {
                    "'archived'"
                } else {
                    "'active'"
                };
                let body = match id % 3 {
                    0 => format!("Vertrag verlängern Berliner Straße Café öffnen 数据库 doc{id}"),
                    1 => format!("Frist verla\u{0308}ngern Hauptstraße Cafe öffnen 数据库 doc{id}"),
                    _ => format!(
                        "Frist verla\u{0308}ngern Berliner Straße Café öffnen 数据库 doc{id}"
                    ),
                };
                format!("({id}, '{tenant}', {status}, '{body}')")
            })
            .collect::<Vec<_>>()
            .join(", ");
        db.query_sql(&format!(
            "INSERT INTO docs (id, tenant, status, body) VALUES {values}"
        ))
        .unwrap();
        db.query_sql(
            "CREATE SEARCH INDEX docs_plain ON docs (body) WITH (analyzer = 'unicode_fold')",
        )
        .unwrap();

        let created = db
            .create_search_index_deferred(
                "CREATE SEARCH INDEX docs_filtered ON docs (body) INCLUDE (tenant, status) WITH (analyzer = 'unicode_fold')",
            )
            .unwrap();
        assert_eq!(created, "docs_filtered");
        assert!(db.search_index_backfill_pending("docs_filtered").unwrap());
        let err = db
            .query_sql("SELECT id FROM text_search('docs_filtered', 'verlangern', top_k => 5)")
            .unwrap_err()
            .to_string();
        assert!(err.contains("backfill is still in progress"), "{err}");

        let step1 = db
            .backfill_search_index_chunk(
                "docs_filtered",
                SearchIndexBackfillOptions {
                    chunk_rows: 5,
                    chunk_work_units: 1000,
                },
            )
            .unwrap();
        assert_eq!(step1.rows_backfilled, 5);
        assert!(!step1.completed);
        assert!(db.search_index_backfill_pending("docs_filtered").unwrap());

        // Live writes mid-backfill: filter-only UPDATE & DELETE behind cursor,
        // NFD UPDATE & INSERT ahead of cursor.
        db.query_sql("UPDATE docs SET tenant = 't1', status = 'active' WHERE id = 1")
            .unwrap();
        db.query_sql("DELETE FROM docs WHERE id = 3").unwrap();
        db.query_sql(
            "UPDATE docs SET tenant = 't1', status = 'active', body = 'verla\u{0308}ngern straße verla\u{0308}ngern café 数据库' WHERE id = 15",
        )
        .unwrap();
        db.query_sql(
            "INSERT INTO docs (id, tenant, status, body) VALUES (25, 't1', NULL, 'Café verlängern straße 数据库')",
        )
        .unwrap();

        db.checkpoint().unwrap();
    }

    // Reopen mid-backfill: INCLUDE columns, unicode_fold analyzer, and pending state persist.
    {
        let mut db = Database::open(&path).unwrap();
        assert!(db.search_index_backfill_pending("docs_filtered").unwrap());
        assert!(db
            .query_sql("SELECT id FROM text_search('docs_filtered', 'verlangern', top_k => 5)")
            .is_err());

        loop {
            let step = db
                .backfill_search_index_chunk(
                    "docs_filtered",
                    SearchIndexBackfillOptions {
                        chunk_rows: 6,
                        chunk_work_units: 1000,
                    },
                )
                .unwrap();
            if step.completed {
                break;
            }
        }
        assert!(!db.search_index_backfill_pending("docs_filtered").unwrap());
        db.checkpoint().unwrap();
    }

    // Reopen after completion: verify pg_indexes, bit-exact parity, and pushed-down filters.
    {
        let mut db = Database::open(&path).unwrap();
        assert!(!db.search_index_backfill_pending("docs_filtered").unwrap());
        let defs = db
            .query_sql(
                "SELECT indexname, indexdef FROM pg_indexes WHERE tablename = 'docs' ORDER BY indexname",
            )
            .unwrap();
        let filtered_def = defs
            .rows
            .iter()
            .find(|r| r["indexname"] == Value::String("docs_filtered".into()))
            .expect("docs_filtered in pg_indexes");
        assert_eq!(
            filtered_def["indexdef"],
            Value::String(
                "CREATE SEARCH INDEX \"docs_filtered\" ON public.\"docs\" (\"body\") INCLUDE (\"tenant\", \"status\") WITH (analyzer = 'unicode_fold')"
                    .into()
            )
        );
        for query in ["verlangern", "strasse", "cafe", "数据库"] {
            for (where_clause, expected_pushed) in [
                ("tenant = 't1' AND status = 'active'", 2u64),
                ("tenant = 't1' AND status IS NULL", 2u64),
                ("tenant = 't2'", 1u64),
            ] {
                let plain_sql = format!(
                    "SELECT id, score FROM text_search('docs_plain', '{query}', top_k => 50) WHERE {where_clause}"
                );
                let filtered_sql = format!(
                    "SELECT id, score FROM text_search('docs_filtered', '{query}', top_k => 50) WHERE {where_clause}"
                );
                let query_pairs = |db: &mut Database, sql: &str| -> Vec<(i64, f64)> {
                    db.query_sql(sql)
                        .unwrap()
                        .rows
                        .iter()
                        .map(|row| {
                            let (Value::Int(id), Value::Float(score)) = (&row["id"], &row["score"])
                            else {
                                panic!("unexpected row {row:?}");
                            };
                            (*id, *score)
                        })
                        .collect()
                };
                let plain = query_pairs(&mut db, &plain_sql);
                let filtered = query_pairs(&mut db, &filtered_sql);
                assert!(!filtered.is_empty(), "{query} / {where_clause}");
                assert_bit_exact(&filtered, &plain, &format!("{query} / {where_clause}"));
                let ev = scan_evidence(&mut db, &filtered_sql, &[]);
                assert_eq!(
                    number(&ev, "pushed_filters"),
                    expected_pushed,
                    "{query} / {where_clause}: {ev:?}"
                );
            }
        }
    }

    std::fs::remove_dir_all(&path).unwrap();
}

#[test]
fn search_index_german_include_deferred_backfill_and_reopen() {
    use crate::SearchIndexBackfillOptions;

    let path = unique_test_dir("german-include-deferred-backfill");
    {
        let mut db = Database::open(&path).unwrap();
        db.query_sql(
            "CREATE TABLE docs (id BIGINT PRIMARY KEY, tenant TEXT NOT NULL, status TEXT, body TEXT)",
        )
        .unwrap();
        let values = (1..=16)
            .map(|id| {
                let tenant = if id % 2 == 0 { "t1" } else { "t2" };
                let status = if id % 4 == 0 { "NULL" } else { "'active'" };
                let body = match id % 3 {
                    0 => format!("Rechnungen verla\u{0308}ngern Berliner Straße doc{id}"),
                    1 => format!("Rechnung verlaengern Hauptstrasse doc{id}"),
                    _ => format!("Rechnungen verlängern Quelle Datenbank doc{id}"),
                };
                format!("({id}, '{tenant}', {status}, '{body}')")
            })
            .collect::<Vec<_>>()
            .join(", ");
        db.query_sql(&format!(
            "INSERT INTO docs (id, tenant, status, body) VALUES {values}"
        ))
        .unwrap();
        db.query_sql("CREATE SEARCH INDEX docs_plain ON docs (body) WITH (analyzer = 'german')")
            .unwrap();
        db.create_search_index_deferred(
            "CREATE SEARCH INDEX docs_filtered ON docs (body) INCLUDE (tenant, status) WITH (analyzer = 'german')",
        )
        .unwrap();
        assert!(db.search_index_backfill_pending("docs_filtered").unwrap());
        let step1 = db
            .backfill_search_index_chunk(
                "docs_filtered",
                SearchIndexBackfillOptions {
                    chunk_rows: 5,
                    chunk_work_units: 1000,
                },
            )
            .unwrap();
        assert!(!step1.completed);
        db.query_sql(
            "INSERT INTO docs (id, tenant, status, body) VALUES (17, 't1', 'active', 'Rechnungen verla\u{0308}ngern')",
        )
        .unwrap();
        db.checkpoint().unwrap();
    }
    {
        let mut db = Database::open(&path).unwrap();
        assert!(db.search_index_backfill_pending("docs_filtered").unwrap());
        loop {
            let step = db
                .backfill_search_index_chunk(
                    "docs_filtered",
                    SearchIndexBackfillOptions {
                        chunk_rows: 6,
                        chunk_work_units: 1000,
                    },
                )
                .unwrap();
            if step.completed {
                break;
            }
        }
        db.checkpoint().unwrap();
    }
    {
        let mut db = Database::open(&path).unwrap();
        let defs = db
            .query_sql("SELECT indexdef FROM pg_indexes WHERE indexname = 'docs_filtered'")
            .unwrap();
        assert_eq!(
            defs.rows[0]["indexdef"],
            Value::String(
                "CREATE SEARCH INDEX \"docs_filtered\" ON public.\"docs\" (\"body\") INCLUDE (\"tenant\", \"status\") WITH (analyzer = 'german')"
                    .into()
            )
        );
        for query in ["Rechnung", "verlangern", "strasse"] {
            let where_clause = "tenant = 't1' AND status = 'active'";
            let plain_sql = format!(
                "SELECT id, score FROM text_search('docs_plain', '{query}', top_k => 50) WHERE {where_clause}"
            );
            let filtered_sql = format!(
                "SELECT id, score FROM text_search('docs_filtered', '{query}', top_k => 50) WHERE {where_clause}"
            );
            let pairs = |db: &mut Database, sql: &str| -> Vec<(i64, f64)> {
                db.query_sql(sql)
                    .unwrap()
                    .rows
                    .iter()
                    .map(|row| {
                        let (Value::Int(id), Value::Float(score)) = (&row["id"], &row["score"])
                        else {
                            panic!("unexpected row {row:?}");
                        };
                        (*id, *score)
                    })
                    .collect()
            };
            let plain = pairs(&mut db, &plain_sql);
            let filtered = pairs(&mut db, &filtered_sql);
            assert!(!filtered.is_empty(), "query={query}");
            assert_bit_exact(&filtered, &plain, query);
            let ev = scan_evidence(&mut db, &filtered_sql, &[]);
            assert_eq!(number(&ev, "pushed_filters"), 2, "{query}: {ev:?}");
        }
    }
    std::fs::remove_dir_all(&path).unwrap();
}

#[test]
fn search_index_chinese_include_deferred_backfill_and_reopen() {
    use crate::SearchIndexBackfillOptions;

    let path = unique_test_dir("search_index_chinese_include_deferred");
    {
        let mut db = Database::open(&path).unwrap();
        db.query_sql(
            "CREATE TABLE docs (
                id BIGINT PRIMARY KEY,
                tenant TEXT NOT NULL,
                status TEXT,
                body TEXT NOT NULL
            )",
        )
        .unwrap();
        for id in 1..=12i64 {
            let tenant = if id % 2 == 0 { "t1" } else { "t2" };
            let status = if id % 3 == 0 { "archived" } else { "active" };
            let body = if id % 2 == 0 {
                "資料庫 廣東話 講嘢"
            } else {
                "數據庫 說明"
            };
            db.query_sql(&format!(
                "INSERT INTO docs (id, tenant, status, body) VALUES ({id}, '{tenant}', '{status}', '{body}')"
            ))
            .unwrap();
        }
        db.query_sql("CREATE SEARCH INDEX docs_plain ON docs (body) WITH (analyzer = 'chinese')")
            .unwrap();
        db.create_search_index_deferred(
            "CREATE SEARCH INDEX docs_filtered ON docs (body) INCLUDE (tenant, status) WITH (analyzer = 'chinese')",
        )
        .unwrap();
        assert!(db.search_index_backfill_pending("docs_filtered").unwrap());
        let step1 = db
            .backfill_search_index_chunk(
                "docs_filtered",
                SearchIndexBackfillOptions {
                    chunk_rows: 5,
                    chunk_work_units: 1000,
                },
            )
            .unwrap();
        assert!(!step1.completed);
        db.query_sql(
            "INSERT INTO docs (id, tenant, status, body) VALUES (17, 't1', 'active', '資料庫 粵語')",
        )
        .unwrap();
        db.checkpoint().unwrap();
    }
    {
        let mut db = Database::open(&path).unwrap();
        assert!(db.search_index_backfill_pending("docs_filtered").unwrap());
        loop {
            let step = db
                .backfill_search_index_chunk(
                    "docs_filtered",
                    SearchIndexBackfillOptions {
                        chunk_rows: 6,
                        chunk_work_units: 1000,
                    },
                )
                .unwrap();
            if step.completed {
                break;
            }
        }
        db.checkpoint().unwrap();
    }
    {
        let mut db = Database::open(&path).unwrap();
        let defs = db
            .query_sql("SELECT indexdef FROM pg_indexes WHERE indexname = 'docs_filtered'")
            .unwrap();
        assert_eq!(
            defs.rows[0]["indexdef"],
            Value::String(
                "CREATE SEARCH INDEX \"docs_filtered\" ON public.\"docs\" (\"body\") INCLUDE (\"tenant\", \"status\") WITH (analyzer = 'chinese')"
                    .into()
            )
        );
        for query in ["资料库", "广东话", "粤语"] {
            let where_clause = "tenant = 't1' AND status = 'active'";
            let plain_sql = format!(
                "SELECT id, score FROM text_search('docs_plain', '{query}', top_k => 50) WHERE {where_clause}"
            );
            let filtered_sql = format!(
                "SELECT id, score FROM text_search('docs_filtered', '{query}', top_k => 50) WHERE {where_clause}"
            );
            let pairs = |db: &mut Database, sql: &str| -> Vec<(i64, f64)> {
                db.query_sql(sql)
                    .unwrap()
                    .rows
                    .iter()
                    .map(|row| {
                        let (Value::Int(id), Value::Float(score)) = (&row["id"], &row["score"])
                        else {
                            panic!("unexpected row {row:?}");
                        };
                        (*id, *score)
                    })
                    .collect()
            };
            let plain = pairs(&mut db, &plain_sql);
            let filtered = pairs(&mut db, &filtered_sql);
            assert!(!filtered.is_empty(), "query={query}");
            assert_bit_exact(&filtered, &plain, query);
            let ev = scan_evidence(&mut db, &filtered_sql, &[]);
            assert_eq!(number(&ev, "pushed_filters"), 2, "{query}: {ev:?}");
        }
    }
    std::fs::remove_dir_all(&path).unwrap();
}

#[test]
fn search_index_malayalam_include_deferred_backfill_and_reopen() {
    use crate::SearchIndexBackfillOptions;

    let path = unique_test_dir("search_index_malayalam_include_deferred");
    {
        let mut db = Database::open(&path).unwrap();
        db.query_sql(
            "CREATE TABLE docs (
                id BIGINT PRIMARY KEY,
                tenant TEXT NOT NULL,
                status TEXT,
                body TEXT NOT NULL
            )",
        )
        .unwrap();
        for id in 1..=12i64 {
            let tenant = if id % 2 == 0 { "t1" } else { "t2" };
            let status = if id % 3 == 0 { "archived" } else { "active" };
            let body = if id % 2 == 0 {
                "കേരളം അവന\u{0D4D}\u{200D} കൊച്ചി"
            } else {
                "വിഷയങ്ങൾ വീടുകളിൽ"
            };
            db.query_sql(&format!(
                "INSERT INTO docs (id, tenant, status, body) VALUES ({id}, '{tenant}', '{status}', '{body}')"
            ))
            .unwrap();
        }
        db.query_sql("CREATE SEARCH INDEX docs_plain ON docs (body) WITH (analyzer = 'malayalam')")
            .unwrap();
        db.create_search_index_deferred(
            "CREATE SEARCH INDEX docs_filtered ON docs (body) INCLUDE (tenant, status) WITH (analyzer = 'malayalam')",
        )
        .unwrap();
        assert!(db.search_index_backfill_pending("docs_filtered").unwrap());
        let step1 = db
            .backfill_search_index_chunk(
                "docs_filtered",
                SearchIndexBackfillOptions {
                    chunk_rows: 5,
                    chunk_work_units: 1000,
                },
            )
            .unwrap();
        assert!(!step1.completed);
        db.query_sql(
            "INSERT INTO docs (id, tenant, status, body) VALUES (17, 't1', 'active', 'മലയാളം കേരളം')",
        )
        .unwrap();
        db.checkpoint().unwrap();
    }
    {
        let mut db = Database::open(&path).unwrap();
        assert!(db.search_index_backfill_pending("docs_filtered").unwrap());
        loop {
            let step = db
                .backfill_search_index_chunk(
                    "docs_filtered",
                    SearchIndexBackfillOptions {
                        chunk_rows: 6,
                        chunk_work_units: 1000,
                    },
                )
                .unwrap();
            if step.completed {
                break;
            }
        }
        db.checkpoint().unwrap();
    }
    {
        let mut db = Database::open(&path).unwrap();
        let defs = db
            .query_sql("SELECT indexdef FROM pg_indexes WHERE indexname = 'docs_filtered'")
            .unwrap();
        assert_eq!(
            defs.rows[0]["indexdef"],
            Value::String(
                "CREATE SEARCH INDEX \"docs_filtered\" ON public.\"docs\" (\"body\") INCLUDE (\"tenant\", \"status\") WITH (analyzer = 'malayalam')"
                    .into()
            )
        );
        for query in ["കേരളത്തിൽ", "അവൻ", "ക\u{0D46}\u{0D3E}ച്ചി", "മലയാളം"]
        {
            let where_clause = "tenant = 't1' AND status = 'active'";
            let plain_sql = format!(
                "SELECT id, score FROM text_search('docs_plain', '{query}', top_k => 50) WHERE {where_clause}"
            );
            let filtered_sql = format!(
                "SELECT id, score FROM text_search('docs_filtered', '{query}', top_k => 50) WHERE {where_clause}"
            );
            let pairs = |db: &mut Database, sql: &str| -> Vec<(i64, f64)> {
                db.query_sql(sql)
                    .unwrap()
                    .rows
                    .iter()
                    .map(|row| {
                        let (Value::Int(id), Value::Float(score)) = (&row["id"], &row["score"])
                        else {
                            panic!("unexpected row {row:?}");
                        };
                        (*id, *score)
                    })
                    .collect()
            };
            let plain = pairs(&mut db, &plain_sql);
            let filtered = pairs(&mut db, &filtered_sql);
            assert!(!filtered.is_empty(), "query={query}");
            assert_bit_exact(&filtered, &plain, query);
            let ev = scan_evidence(&mut db, &filtered_sql, &[]);
            assert_eq!(number(&ev, "pushed_filters"), 2, "{query}: {ev:?}");
        }
    }
    std::fs::remove_dir_all(&path).unwrap();
}

#[test]
fn search_index_hindi_include_deferred_backfill_and_reopen() {
    use crate::SearchIndexBackfillOptions;

    let path = unique_test_dir("search_index_hindi_include_deferred");
    {
        let mut db = Database::open(&path).unwrap();
        db.query_sql(
            "CREATE TABLE docs (
                id BIGINT PRIMARY KEY,
                tenant TEXT NOT NULL,
                status TEXT,
                body TEXT NOT NULL
            )",
        )
        .unwrap();
        for id in 1..=12i64 {
            let tenant = if id % 2 == 0 { "t1" } else { "t2" };
            let status = if id % 3 == 0 { "archived" } else { "active" };
            let body = if id % 2 == 0 {
                "किताबें फ़ाइल चाँद"
            } else {
                "विद्यार्थी डॉक्टरों घर"
            };
            db.query_sql(&format!(
                "INSERT INTO docs (id, tenant, status, body) VALUES ({id}, '{tenant}', '{status}', '{body}')"
            ))
            .unwrap();
        }
        db.query_sql("CREATE SEARCH INDEX docs_plain ON docs (body) WITH (analyzer = 'hindi')")
            .unwrap();
        db.create_search_index_deferred(
            "CREATE SEARCH INDEX docs_filtered ON docs (body) INCLUDE (tenant, status) WITH (analyzer = 'hindi')",
        )
        .unwrap();
        assert!(db.search_index_backfill_pending("docs_filtered").unwrap());
        let step1 = db
            .backfill_search_index_chunk(
                "docs_filtered",
                SearchIndexBackfillOptions {
                    chunk_rows: 5,
                    chunk_work_units: 1000,
                },
            )
            .unwrap();
        assert!(!step1.completed);
        db.query_sql(
            "INSERT INTO docs (id, tenant, status, body) VALUES (17, 't1', 'active', 'क\u{093C}\u{200D}िताबें विद्यार्थी')",
        )
        .unwrap();
        db.checkpoint().unwrap();
    }
    {
        let mut db = Database::open(&path).unwrap();
        assert!(db.search_index_backfill_pending("docs_filtered").unwrap());
        loop {
            let step = db
                .backfill_search_index_chunk(
                    "docs_filtered",
                    SearchIndexBackfillOptions {
                        chunk_rows: 6,
                        chunk_work_units: 1000,
                    },
                )
                .unwrap();
            if step.completed {
                break;
            }
        }
        db.checkpoint().unwrap();
    }
    {
        let mut db = Database::open(&path).unwrap();
        let defs = db
            .query_sql("SELECT indexdef FROM pg_indexes WHERE indexname = 'docs_filtered'")
            .unwrap();
        assert_eq!(
            defs.rows[0]["indexdef"],
            Value::String(
                "CREATE SEARCH INDEX \"docs_filtered\" ON public.\"docs\" (\"body\") INCLUDE (\"tenant\", \"status\") WITH (analyzer = 'hindi')"
                    .into()
            )
        );
        for query in ["किताब", "फाइल", "चांद", "विद्यार्थियों"]
        {
            let where_clause = "tenant = 't1' AND status = 'active'";
            let plain_sql = format!(
                "SELECT id, score FROM text_search('docs_plain', '{query}', top_k => 50) WHERE {where_clause}"
            );
            let filtered_sql = format!(
                "SELECT id, score FROM text_search('docs_filtered', '{query}', top_k => 50) WHERE {where_clause}"
            );
            let pairs = |db: &mut Database, sql: &str| -> Vec<(i64, f64)> {
                db.query_sql(sql)
                    .unwrap()
                    .rows
                    .iter()
                    .map(|row| {
                        let (Value::Int(id), Value::Float(score)) = (&row["id"], &row["score"])
                        else {
                            panic!("unexpected row {row:?}");
                        };
                        (*id, *score)
                    })
                    .collect()
            };
            let plain = pairs(&mut db, &plain_sql);
            let filtered = pairs(&mut db, &filtered_sql);
            assert!(!filtered.is_empty(), "query={query}");
            assert_bit_exact(&filtered, &plain, query);
            let ev = scan_evidence(&mut db, &filtered_sql, &[]);
            assert_eq!(number(&ev, "pushed_filters"), 2, "{query}: {ev:?}");
        }
    }
    std::fs::remove_dir_all(&path).unwrap();
}
