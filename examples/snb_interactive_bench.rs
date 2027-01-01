// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

//! Synthetic SNB-inspired regression microbenchmark. No official LDBC score.
//! Run with cargo run --release --example snb_interactive_bench.

use hawdb::{Database, Value};
use std::time::Instant;
type Result<T> = std::result::Result<T, Box<dyn std::error::Error>>;
const IC3: &str = "MATCH (a:Person {id:$v})-[:KNOWS*1..2]-(b:Person)
WHERE b.id <> $v AND b.home <> $cx AND b.home <> $cy
WITH DISTINCT b MATCH (b)<-[:HAS_CREATOR]-(m:Message)
WHERE m.created >= $lo AND m.created < $hi AND (m.country = $cx OR m.country = $cy)
WITH b.id + 0 AS pid, CASE WHEN m.country = $cx THEN 1 ELSE 0 END AS mx, CASE WHEN m.country = $cy THEN 1 ELSE 0 END AS my
WITH pid, sum(mx) AS nx, sum(my) AS ny
WHERE nx > 0 AND ny > 0
RETURN pid, nx, ny, nx + ny AS total ORDER BY total DESC, pid LIMIT 20";
const IC9: &str = "MATCH (a:Person {id:$v})-[:KNOWS*1..2]-(b:Person)
WHERE b.id <> $v
WITH DISTINCT b MATCH (b)<-[:HAS_CREATOR]-(m:Message)
WHERE m.created < $hi
RETURN b.id AS x, m.id AS y, m.created AS z ORDER BY z DESC, y LIMIT 20";
const IC14: &str = "MATCH path = allShortestPaths((a:Person {id:$v})-[:KNOWS*..6]-(b:Person {id:$w}))
WITH properties(nodes(path), 'id') AS ids, relationships(path) AS rels
WITH ids, [r IN rels | reduce(w=0, val IN [(x:Person)<-[:HAS_CREATOR]-(:Message)-[:REPLY_OF]->(parent:Message)-[:HAS_CREATOR]->(y:Person)
WHERE (x.id = startNode(r).id AND y.id = endNode(r).id) OR (x.id = endNode(r).id AND y.id = startNode(r).id) | 1 + parent.ispost] | w + val)] AS weights
RETURN ids, reduce(total=0, w IN weights | total + w) AS weight ORDER BY weight DESC";

fn fixture() -> Result<Database> {
    let mut db = Database::new();
    for id in 1..=4 {
        db.query(&format!("CREATE (:Person {{id:{id}, home:0}})"))?;
    }
    for (a, b) in [(1, 2), (2, 4), (1, 3), (3, 4)] {
        db.query(&format!(
            "MATCH (a:Person {{id:{a}}}), (b:Person {{id:{b}}}) CREATE (a)-[:KNOWS]->(b)"
        ))?;
    }
    // A reply to a post contributes two half-units to path 1-2-4.
    // Person 4 is reachable twice. Message 14 lies on the excluded upper bound.
    for (id, author, country, created, ispost) in [
        (10, 1, 1, 1, 1),
        (11, 2, 1, 2, 0),
        (12, 2, 2, 3, 1),
        (13, 4, 1, 3, 1),
        (14, 4, 2, 4, 1),
    ] {
        db.query(&format!(
            "CREATE (:Message {{id:{id}, country:{country}, created:{created}, ispost:{ispost}}})"
        ))?;
        db.query(&format!("MATCH (m:Message {{id:{id}}}), (p:Person {{id:{author}}}) CREATE (m)-[:HAS_CREATOR]->(p)"))?;
    }
    db.query("MATCH (m:Message {id:11}), (p:Message {id:10}) CREATE (m)-[:REPLY_OF]->(p)")?;
    Ok(db)
}

fn run(samples: usize) -> Result<()> {
    use Value::{Int, List};
    let db = fixture()?;
    let params = [
        ("v", 1),
        ("w", 4),
        ("lo", 1),
        ("hi", 4),
        ("cx", 1),
        ("cy", 2),
    ]
    .into_iter()
    .map(|(k, v)| (k.to_string(), Int(v)))
    .collect();
    let mut results = Vec::new();
    for (name, query, expected) in [
        ("IC3", IC3, vec![vec![Int(2), Int(1), Int(1), Int(2)]]),
        (
            "IC9",
            IC9,
            vec![
                vec![Int(2), Int(12), Int(3)],
                vec![Int(4), Int(13), Int(3)],
                vec![Int(2), Int(11), Int(2)],
            ],
        ),
        (
            "IC14",
            IC14,
            vec![
                vec![List(vec![Int(1), Int(2), Int(4)]), Int(2)],
                vec![List(vec![Int(1), Int(3), Int(4)]), Int(0)],
            ],
        ),
    ] {
        let mut times = Vec::new();
        for i in 0..=samples {
            let start = Instant::now();
            let out =
                db.begin_read_transaction()?
                    .query_with_params_bounded(query, &params, Some(21))?;
            let elapsed = start.elapsed();
            let rows: Vec<Vec<_>> = out
                .rows
                .iter()
                .map(|r| r.values().cloned().collect())
                .collect();
            if rows != expected {
                return Err(format!("{name} expected {expected:?}, got {rows:?}").into());
            }
            if i > 0 {
                times.push(elapsed);
            }
        }
        times.sort_unstable();
        results.push((name, times[samples / 2]));
    }
    for (name, median) in results {
        println!("{name} samples={samples} median={median:?}");
    }
    Ok(())
}
fn main() -> Result<()> {
    run(31)
}
#[test]
fn ordered_results() -> Result<()> {
    run(1)
}
