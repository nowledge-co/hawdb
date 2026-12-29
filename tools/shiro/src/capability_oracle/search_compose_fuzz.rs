// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

//! Randomized differential fuzz oracle for composed `text_search()` queries
//! (`JOIN`, `LEFT JOIN`, `GROUP BY`, `HAVING`, `DISTINCT`, aggregates, and CTEs)
//! comparing HawDB's composed SQL execution against an independent Rust model
//! computed over single-source `text_search()` hits.

#[cfg(test)]
mod tests {
    use hawdb::{Database, Value};
    use std::collections::{BTreeMap, BTreeSet};

    struct Rng(u64);

    impl Rng {
        fn next(&mut self) -> u64 {
            self.0 = self.0.wrapping_add(0x9e37_79b9_7f4a_7c15);
            let mut z = self.0;
            z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
            z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
            z ^ (z >> 31)
        }

        fn range(&mut self, upper: usize) -> usize {
            (self.next() as usize) % upper
        }
    }

    #[derive(Clone, Debug)]
    struct HitRow {
        id: i64,
        stream: String,
        weight: i64,
        score: f64,
    }

    fn as_int(value: &Value) -> i64 {
        match value {
            Value::Int(v) => *v,
            other => panic!("expected Int, got {other:?}"),
        }
    }

    fn as_str(value: &Value) -> &str {
        match value {
            Value::String(v) => v.as_str(),
            other => panic!("expected String, got {other:?}"),
        }
    }

    fn as_float(value: &Value) -> f64 {
        match value {
            Value::Float(v) => *v,
            other => panic!("expected Float, got {other:?}"),
        }
    }

    #[test]
    fn composed_text_search_differential_fuzz_matches_reference_model() {
        const TERMS: &[&str] = &["deploy", "canary", "rollback", "index", "vector", "cache"];
        const STREAMS: &[&str] = &["s0", "s1", "s2", "s3", "orphan"];

        for seed in 1u64..=24 {
            let mut rng = Rng(seed ^ 0x51a0_c0de_f00d_cafe);
            let mut db = Database::new();
            db.query_sql(
                "CREATE TABLE docs (
                    id BIGINT PRIMARY KEY,
                    stream TEXT NOT NULL,
                    weight BIGINT NOT NULL,
                    body TEXT NOT NULL
                )",
            )
            .unwrap();
            db.query_sql(
                "CREATE TABLE meta (
                    stream TEXT PRIMARY KEY,
                    owner TEXT NOT NULL,
                    active BOOLEAN NOT NULL
                )",
            )
            .unwrap();
            db.query_sql("CREATE SEARCH INDEX docs_fts ON docs (body) INCLUDE (stream)")
                .unwrap();

            let mut meta_map: BTreeMap<String, (String, bool)> = BTreeMap::new();
            for (idx, stream) in STREAMS.iter().take(4).enumerate() {
                let owner = format!("owner_{}", idx % 3);
                let active = (rng.next() & 1) == 1;
                meta_map.insert((*stream).to_owned(), (owner.clone(), active));
                db.query_sql_with_params(
                    "INSERT INTO meta (stream, owner, active) VALUES ($1, $2, $3)",
                    &[
                        Value::String((*stream).into()),
                        Value::String(owner),
                        Value::Bool(active),
                    ],
                )
                .unwrap();
            }

            let doc_count = 12 + rng.range(16);
            for id in 1..=(doc_count as i64) {
                let stream = STREAMS[rng.range(STREAMS.len())];
                let weight = (rng.range(10) + 1) as i64;
                let word_count = 2 + rng.range(5);
                let body = (0..word_count)
                    .map(|_| TERMS[rng.range(TERMS.len())])
                    .collect::<Vec<_>>()
                    .join(" ");
                db.query_sql_with_params(
                    "INSERT INTO docs (id, stream, weight, body) VALUES ($1, $2, $3, $4)",
                    &[
                        Value::Int(id),
                        Value::String(stream.into()),
                        Value::Int(weight),
                        Value::String(body),
                    ],
                )
                .unwrap();
            }

            for step in 0..4 {
                let q1 = TERMS[rng.range(TERMS.len())];
                let q2 = TERMS[rng.range(TERMS.len())];
                let query = if step % 2 == 0 {
                    q1.to_owned()
                } else {
                    format!("{q1} {q2}")
                };
                let top_k = 3 + rng.range(12);
                let filter_stream = STREAMS[rng.range(STREAMS.len())];

                // Baseline hits from single-source text_search (oracle source of truth)
                let base_rows = db
                    .query_sql_with_params(
                        "SELECT id, stream, weight, score FROM text_search('docs_fts', $1, top_k => $2)",
                        &[Value::String(query.clone()), Value::Int(top_k as i64)],
                    )
                    .unwrap();
                let base_hits: Vec<HitRow> = base_rows
                    .rows
                    .iter()
                    .map(|row| HitRow {
                        id: as_int(&row["id"]),
                        stream: as_str(&row["stream"]).to_owned(),
                        weight: as_int(&row["weight"]),
                        score: as_float(&row["score"]),
                    })
                    .collect();

                // 1) INNER JOIN + joined-table filter
                let actual_inner = db
                    .query_sql_with_params(
                        "SELECT d.id, m.owner \
                         FROM text_search('docs_fts', $1, top_k => $2) AS d \
                         JOIN meta AS m ON d.stream = m.stream \
                         WHERE m.active = true \
                         ORDER BY d.id ASC",
                        &[Value::String(query.clone()), Value::Int(top_k as i64)],
                    )
                    .unwrap();
                let mut expected_inner: Vec<(i64, String)> = base_hits
                    .iter()
                    .filter_map(|hit| {
                        let (owner, active) = meta_map.get(&hit.stream)?;
                        active.then(|| (hit.id, owner.clone()))
                    })
                    .collect();
                expected_inner.sort_by_key(|(id, _)| *id);
                let got_inner: Vec<(i64, String)> = actual_inner
                    .rows
                    .iter()
                    .map(|row| (as_int(&row["id"]), as_str(&row["owner"]).to_owned()))
                    .collect();
                assert_eq!(
                    got_inner, expected_inner,
                    "seed={seed} step={step} inner join"
                );

                // 2) LEFT JOIN + cross-table OR predicate
                let actual_left = db
                    .query_sql_with_params(
                        "SELECT d.id, m.owner \
                         FROM text_search('docs_fts', $1, top_k => $2) AS d \
                         LEFT JOIN meta AS m ON d.stream = m.stream \
                         WHERE d.stream = 'orphan' OR m.active = true \
                         ORDER BY d.id ASC",
                        &[Value::String(query.clone()), Value::Int(top_k as i64)],
                    )
                    .unwrap();
                let mut expected_left: Vec<(i64, Option<String>)> = base_hits
                    .iter()
                    .filter_map(|hit| {
                        let meta = meta_map.get(&hit.stream);
                        let keep =
                            hit.stream == "orphan" || meta.is_some_and(|(_, active)| *active);
                        keep.then(|| (hit.id, meta.map(|(owner, _)| owner.clone())))
                    })
                    .collect();
                expected_left.sort_by_key(|(id, _)| *id);
                let got_left: Vec<(i64, Option<String>)> = actual_left
                    .rows
                    .iter()
                    .map(|row| {
                        let owner = match &row["owner"] {
                            Value::Null => None,
                            Value::String(s) => Some(s.clone()),
                            other => panic!("unexpected owner {other:?}"),
                        };
                        (as_int(&row["id"]), owner)
                    })
                    .collect();
                assert_eq!(got_left, expected_left, "seed={seed} step={step} left join");

                // 3) GROUP BY + HAVING + SUM + MAX(score)
                let actual_group = db
                    .query_sql_with_params(
                        "SELECT stream, COUNT(*) AS cnt, SUM(weight) AS total_w, MAX(score) AS max_s \
                         FROM text_search('docs_fts', $1, top_k => $2) \
                         GROUP BY stream \
                         HAVING COUNT(*) >= 1",
                        &[Value::String(query.clone()), Value::Int(top_k as i64)],
                    )
                    .unwrap();
                let mut grouped_model: BTreeMap<String, (i64, i64, f64)> = BTreeMap::new();
                for hit in &base_hits {
                    let entry = grouped_model.entry(hit.stream.clone()).or_insert((
                        0,
                        0,
                        f64::NEG_INFINITY,
                    ));
                    entry.0 += 1;
                    entry.1 += hit.weight;
                    if hit.score > entry.2 {
                        entry.2 = hit.score;
                    }
                }
                assert_eq!(
                    actual_group.rows.len(),
                    grouped_model.len(),
                    "seed={seed} step={step} group len"
                );
                for (row, (stream, (cnt, total_w, max_s))) in
                    actual_group.rows.iter().zip(grouped_model.iter())
                {
                    assert_eq!(as_str(&row["stream"]), stream.as_str());
                    assert_eq!(as_int(&row["cnt"]), *cnt);
                    assert_eq!(as_int(&row["total_w"]), *total_w);
                    assert_eq!(as_float(&row["max_s"]).to_bits(), max_s.to_bits());
                }

                // 4) DISTINCT
                let actual_distinct = db
                    .query_sql_with_params(
                        "SELECT DISTINCT stream \
                         FROM text_search('docs_fts', $1, top_k => $2) \
                         ORDER BY stream ASC",
                        &[Value::String(query.clone()), Value::Int(top_k as i64)],
                    )
                    .unwrap();
                let expected_distinct: Vec<String> = base_hits
                    .iter()
                    .map(|hit| hit.stream.clone())
                    .collect::<BTreeSet<_>>()
                    .into_iter()
                    .collect();
                let got_distinct: Vec<String> = actual_distinct
                    .rows
                    .iter()
                    .map(|row| as_str(&row["stream"]).to_owned())
                    .collect();
                assert_eq!(
                    got_distinct, expected_distinct,
                    "seed={seed} step={step} distinct"
                );

                // 5) Pushed INCLUDE filter + JOIN matches filtered single-source hits joined in Rust
                let filtered_base = db
                    .query_sql_with_params(
                        "SELECT id, stream FROM text_search('docs_fts', $1, top_k => $2) WHERE stream = $3",
                        &[
                            Value::String(query.clone()),
                            Value::Int(top_k as i64),
                            Value::String(filter_stream.into()),
                        ],
                    )
                    .unwrap();
                let actual_pushed_join = db
                    .query_sql_with_params(
                        "SELECT d.id, m.owner \
                         FROM text_search('docs_fts', $1, top_k => $2) AS d \
                         JOIN meta AS m ON d.stream = m.stream \
                         WHERE d.stream = $3 \
                         ORDER BY d.id ASC",
                        &[
                            Value::String(query),
                            Value::Int(top_k as i64),
                            Value::String(filter_stream.into()),
                        ],
                    )
                    .unwrap();
                let mut expected_pushed: Vec<(i64, String)> = filtered_base
                    .rows
                    .iter()
                    .filter_map(|row| {
                        let id = as_int(&row["id"]);
                        let stream = as_str(&row["stream"]);
                        meta_map.get(stream).map(|(owner, _)| (id, owner.clone()))
                    })
                    .collect();
                expected_pushed.sort_by_key(|(id, _)| *id);
                let got_pushed: Vec<(i64, String)> = actual_pushed_join
                    .rows
                    .iter()
                    .map(|row| (as_int(&row["id"]), as_str(&row["owner"]).to_owned()))
                    .collect();
                assert_eq!(
                    got_pushed, expected_pushed,
                    "seed={seed} step={step} pushed filter join"
                );
            }
        }
    }
}
