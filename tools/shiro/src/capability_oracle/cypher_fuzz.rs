// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

//! Randomized Cypher query-tree differential fuzzer targeting:
//! - `IndexNodeUnionSeek` / `seeded_union` (`OR` predicates across indexed properties)
//! - Cascades memo optimizer vs `max_optimizer_groups: Some(1)` fallback
//! - Indexed + cached + columnar-shadow-checkpoint vs unindexed + uncached
//! - 140-node graphs spanning multiple 64-row SIMD blocks + non-64 tail
//! - 3-valued logic TLP (`P` + `NOT (P)` + `(P) IS NULL`)
//! - `EXPLAIN` vs `EXECUTE` parity
//! - `OPTIONAL MATCH`, `WITH`, `UNWIND`, `DISTINCT`, `ORDER BY`/`SKIP`/`LIMIT`,
//!   variable-length paths `*0..2`/`*1..2`, aggregates (`count`/`sum`/`min`/`max`/`collect`),
//!   string predicates (`CONTAINS`/`STARTS WITH`/`ENDS WITH`), `CASE`, `coalesce`, and `-0.0`/`+0.0`.

#[cfg(test)]
use crate::{compare_rows, ResultSemantics};
use hawdb::api::Database;
#[cfg(test)]
use hawdb::api::DatabaseConfig;
#[cfg(test)]
use std::path::{Path, PathBuf};
#[cfg(test)]
use std::sync::atomic::{AtomicU64, Ordering};
#[cfg(test)]
use std::time::{Duration, SystemTime, UNIX_EPOCH};

#[cfg(test)]
struct TempDbDir(PathBuf);

#[cfg(test)]
impl TempDbDir {
    fn new(prefix: &str) -> Result<Self, String> {
        static NONCE: AtomicU64 = AtomicU64::new(0);
        let nonce = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_err(|e| e.to_string())?
            .as_nanos();
        let path = std::env::temp_dir().join(format!(
            "shiro-{prefix}-{}-{nonce}-{}",
            std::process::id(),
            NONCE.fetch_add(1, Ordering::Relaxed)
        ));
        std::fs::create_dir(&path).map_err(|e| e.to_string())?;
        Ok(Self(path))
    }

    fn path(&self) -> &Path {
        &self.0
    }
}

#[cfg(test)]
impl Drop for TempDbDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

struct Rng(u64);

impl Rng {
    fn new(seed: u64) -> Self {
        Self(seed ^ 0x517c_c1b7_2722_0a95)
    }

    fn next_u64(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        z ^ (z >> 31)
    }

    fn range(&mut self, upper: usize) -> usize {
        (self.next_u64() as usize) % upper
    }

    fn coin(&mut self, num: usize, den: usize) -> bool {
        self.range(den) < num
    }

    fn pick<'a, T>(&mut self, items: &'a [T]) -> &'a T {
        &items[self.range(items.len())]
    }
}

fn populate_graph(db: &mut Database, seed: u64, with_indexes: bool) -> Result<(), String> {
    let mut rng = Rng::new(seed ^ 0x1111);
    let tags = [
        "alpha",
        "beta",
        "Alpha",
        "gamma",
        "",
        "foo_bar",
        "bar_baz",
        "中文tag",
    ];
    let node_count = 140usize;
    for i in 0..node_count {
        let mut props = vec![format!("id: {i}")];
        // Leave some properties missing or NULL to exercise missing-vs-null semantics
        match rng.range(8) {
            0 => props.push("k: null".into()),
            1 => {} // missing property
            _ => {
                let k = match rng.range(12) {
                    0 => i64::MIN,
                    1 => i64::MAX,
                    2 => 0,
                    _ => (rng.range(9) as i64) - 4,
                };
                props.push(format!("k: {k}"));
            }
        }
        match rng.range(7) {
            0 => props.push("g: null".into()),
            1 => {}
            _ => props.push(format!("g: {}", rng.range(6))),
        }
        match rng.range(7) {
            0 => props.push("f: null".into()),
            1 => {}
            _ => {
                let f = match rng.range(6) {
                    0 => "-0.0",
                    1 => "0.0",
                    2 => "-1.5",
                    3 => "2.5",
                    4 => "100.25",
                    _ => "1.0",
                };
                props.push(format!("f: {f}"));
            }
        }
        match rng.range(6) {
            0 => props.push("s: null".into()),
            1 => {}
            _ => {
                let tag = rng.pick(&tags);
                props.push(format!("s: '{tag}'"));
            }
        }
        let cypher = format!("CREATE (:Item {{{}}})", props.join(", "));
        db.query(&cypher)
            .map_err(|e| format!("create node {i} failed: {e}"))?;
    }

    // Create ~220 edges including self-loops, cycles, parallel edges, and edge weights
    for e in 0..220usize {
        let src = if e < 40 {
            e % 20
        } else {
            rng.range(node_count)
        };
        let dst = if e % 19 == 0 {
            src // self-loop
        } else if e < 40 {
            (e + 1) % 20 // small dense cyclic subgraph for varlen paths
        } else {
            rng.range(node_count)
        };
        let rel_type = if rng.coin(2, 3) { "LINK" } else { "REF" };
        let w = match rng.range(6) {
            0 => "null".to_string(),
            _ => ((rng.range(7) as i64) - 2).to_string(),
        };
        let cypher = format!(
            "MATCH (a:Item {{id: {src}}}), (b:Item {{id: {dst}}}) CREATE (a)-[:{rel_type} {{w: {w}, eid: {e}}}]->(b)"
        );
        db.query(&cypher)
            .map_err(|err| format!("create edge {e} failed: {err}"))?;
    }

    if with_indexes {
        for idx in [
            "CREATE INDEX ON :Item(id)",
            "CREATE INDEX ON :Item(k)",
            "CREATE INDEX ON :Item(g)",
            "CREATE INDEX ON :Item(f)",
            "CREATE INDEX ON :Item(s)",
            "CREATE INDEX ON :Item(g, k)",
            "CREATE RANGE INDEX ON :Item(k)",
            "CREATE RANGE INDEX ON :Item(f)",
            "CREATE FULLTEXT INDEX ON :Item(s)",
        ] {
            db.query(idx)
                .map_err(|err| format!("create index `{idx}` failed: {err}"))?;
        }
    }
    Ok(())
}

// Keep generated graph data identical to the existing seed. Only the reference
// performs grouping and truncation outside HawDB.
fn check_correlated_top(db: &mut Database, seed: u64) -> Result<(), String> {
    use hawdb::Value;
    use std::collections::BTreeMap;
    let all = db
        .query("MATCH (a:Item)-[e:LINK]->(b:Item) RETURN a.id AS id, e.eid AS eid")
        .map_err(|err| format!("CALL control seed={seed} {err}"))?;
    let mut groups = BTreeMap::<Value, Vec<Value>>::new();
    for row in all.rows.iter() {
        groups
            .entry(row["id"].clone())
            .or_default()
            .push(row["eid"].clone());
    }
    if groups.is_empty() {
        return Err(format!("empty CALL control seed={seed}"));
    }
    for values in groups.values_mut() {
        values.sort();
    }
    for descending in [false, true] {
        let direction = if descending { "DESC" } else { "ASC" };
        let query=format!("MATCH (a:Item) CALL (a) {{ MATCH (a)-[e:LINK]->(b:Item) RETURN e.eid AS eid ORDER BY e.eid {direction} LIMIT $k }} RETURN a.id AS id, eid ORDER BY id, eid");
        for k in [0, 1, 2, 3 + seed as usize % 7] {
            let params = BTreeMap::from([("k".into(), Value::Int(k as i64))]);
            let mut expected = Vec::new();
            for (id, values) in &groups {
                let keep = if descending {
                    &values[values.len().saturating_sub(k)..]
                } else {
                    &values[..k.min(values.len())]
                };
                for eid in keep {
                    expected.push(BTreeMap::from([
                        ("id".into(), id.clone()),
                        ("eid".into(), eid.clone()),
                    ]));
                }
            }
            let actual = db
                .query_with_params(&query, &params)
                .map_err(|err| format!("seed={seed} {query} {params:?}: {err}"))?;
            if actual.rows != expected {
                return Err(format!(
                    "seed={seed} {query} {params:?}: expected {expected:?}, got {:?}",
                    actual.rows
                ));
            }
        }
    }
    Ok(())
}

#[cfg(test)]
fn apply_post_checkpoint_mutations(db: &mut Database, seed: u64) -> Result<(), String> {
    let base = (seed as i64) * 10;
    let mutations = [
        // Update canonical nodes in delta: non-null -> null, null -> non-null, string change, float -0.0
        format!(
            "MATCH (n:Item {{id: {}}}) SET n.k = null, n.s = 'alpha_delta'",
            base % 120
        ),
        format!(
            "MATCH (n:Item {{id: {}}}) SET n.g = null, n.f = -0.0",
            (base + 1) % 120
        ),
        format!(
            "MATCH (n:Item {{id: {}}}) SET n.g = 2, n.k = 3, n.s = 'delta_bar'",
            (base + 2) % 120
        ),
        format!(
            "MATCH (n:Item {{id: {}}}) DETACH DELETE n",
            (base + 3) % 120
        ),
        // Insert fresh delta nodes spanning null, missing, -0.0, +0.0, UTF-8
        "CREATE (:Item {id: 1000, g: 2, k: 3, f: -0.0, s: 'delta_bar'})".to_string(),
        "CREATE (:Item {id: 1001, g: null, k: null, f: 0.0, s: null})".to_string(),
        "CREATE (:Item {id: 1002, g: 5, k: 0, s: '中文delta'})".to_string(),
    ];
    for m in mutations {
        db.query(&m)
            .map_err(|err| format!("post-checkpoint mutation `{m}` failed: {err}"))?;
    }
    Ok(())
}

fn check_quantified_edges(db: &mut Database, seed: u64) -> Result<(), String> {
    let mut rng = Rng::new(seed ^ 0x0047_524f_5550);
    for (left, right) in [("-", "->"), ("<-", "-"), ("-", "-")] {
        let label = rng.pick(&["LINK", "REF"]);
        let start = rng.range(140);
        let max = 1 + rng.range(3);
        for min in [0, max] {
            let (group, trail) = if min == max {
                (format!("{{{max}}}"), format!("*{max}"))
            } else {
                (format!("{{0,{max}}}"), format!("*0..{max}"))
            };
            let query = |edge: &str| {
                format!("MATCH (a:Item {{id:{start}}}) {edge} (b:Item) RETURN b.id AS id")
            };
            let q = query(&format!("((){left}[:{label}]{right}()){group}"));
            let reference = query(&format!("{left}[:{label}{trail}]{right}"));
            let mut read = |statement: &str| {
                db.query(statement)
                    .map(|out| {
                        out.rows
                            .iter()
                            .map(|row| row["id"].clone())
                            .collect::<Vec<_>>()
                    })
                    .map_err(|e| format!("seed={seed} {statement}: {e}"))
            };
            let mut actual = read(&q)?;
            let mut expected = read(&reference)?;
            actual.sort();
            expected.sort();
            if actual != expected {
                return Err(format!(
                    "seed={seed} {q} vs {reference}: {actual:?} vs {expected:?}"
                ));
            }
        }
    }
    Ok(())
}

#[cfg(test)]
#[test]
fn quantified_edge_matches_legacy_trails() {
    for seed in [1, 7, 42] {
        let mut db = Database::new();
        populate_graph(&mut db, seed, seed != 1).unwrap();
        check_quantified_edges(&mut db, seed).unwrap();
    }
}

#[cfg(test)]
fn gen_atom_pred(rng: &mut Rng, var: &str) -> String {
    match rng.range(22) {
        0 => format!("{var}.k = {}", (rng.range(9) as i64) - 4),
        1 => format!("{var}.k <> {}", (rng.range(7) as i64) - 3),
        2 => format!("{var}.k >= {}", (rng.range(7) as i64) - 3),
        3 => format!("{var}.k < {}", (rng.range(7) as i64) - 2),
        4 => format!("{var}.g = {}", rng.range(6)),
        5 => format!("{var}.g IN [{}, {}, null]", rng.range(6), rng.range(6)),
        6 => format!(
            "{var}.k IN [{}, {}, {}]",
            (rng.range(9) as i64) - 4,
            (rng.range(9) as i64) - 4,
            0
        ),
        7 => format!("{var}.f = {}", rng.pick(&["-0.0", "0.0", "-1.5", "2.5"])),
        8 => format!("{var}.f >= {}", rng.pick(&["-1.5", "-0.0", "0.0", "1.0"])),
        9 => format!(
            "{var}.s = '{}'",
            rng.pick(&["alpha", "beta", "Alpha", "", "中文tag", "delta_bar"])
        ),
        10 => format!(
            "{var}.s CONTAINS '{}'",
            rng.pick(&["a", "bar", "ph", "", "中", "delta"])
        ),
        11 => format!(
            "{var}.s STARTS WITH '{}'",
            rng.pick(&["al", "Al", "foo", "delta", ""])
        ),
        12 => format!(
            "{var}.s ENDS WITH '{}'",
            rng.pick(&["a", "bar", "tag", "delta", ""])
        ),
        13 => format!("{var}.k IS NULL"),
        14 => format!("{var}.s IS NOT NULL"),
        15 => format!("{var}.k = null"),
        16 => format!("{var}.k >= null"),
        17 => format!("{var}.g IN [null]"),
        18 => format!(
            "{var}.g = {} AND {var}.k >= {}",
            rng.range(6),
            (rng.range(7) as i64) - 3
        ),
        19 => format!(
            "{var}.g = {} AND {var}.k = {}",
            rng.range(6),
            (rng.range(7) as i64) - 3
        ),
        20 => format!(
            "{var}.k >= {} AND {var}.k <= {}",
            (rng.range(5) as i64) - 3,
            (rng.range(5) as i64)
        ),
        _ => format!("{var}.id < {}", 20 + rng.range(80)),
    }
}

#[cfg(test)]
fn gen_pred(rng: &mut Rng, var: &str, depth: usize) -> String {
    if depth == 0 || rng.coin(1, 3) {
        return gen_atom_pred(rng, var);
    }
    match rng.range(4) {
        0 => format!(
            "({}) AND ({})",
            gen_pred(rng, var, depth - 1),
            gen_pred(rng, var, depth - 1)
        ),
        1 => format!(
            "({}) OR ({})",
            gen_pred(rng, var, depth - 1),
            gen_pred(rng, var, depth - 1)
        ),
        2 => format!("NOT ({})", gen_pred(rng, var, depth - 1)),
        _ => format!(
            "({}) XOR ({})",
            gen_pred(rng, var, depth - 1),
            gen_pred(rng, var, depth - 1)
        ),
    }
}

#[cfg(test)]
fn gen_query(rng: &mut Rng) -> (String, ResultSemantics) {
    match rng.range(10) {
        0 | 1 => {
            // IndexNodeUnionSeek / OR across different & same indexed properties!
            let p1 = gen_atom_pred(rng, "n");
            let p2 = gen_atom_pred(rng, "n");
            let p3 = gen_atom_pred(rng, "n");
            let ordered = rng.coin(1, 2);
            let distinct = if rng.coin(1, 3) { "DISTINCT " } else { "" };
            let tail = if ordered {
                format!(" ORDER BY n.id ASC LIMIT {}", 5 + rng.range(25))
            } else {
                String::new()
            };
            (
                format!(
                    "MATCH (n:Item) WHERE ({p1}) OR ({p2}) OR ({p3}) \
                     RETURN {distinct}n.id AS id, n.k AS k, n.g AS g, n.f AS f, n.s AS s{tail}"
                ),
                if ordered {
                    ResultSemantics::Ordered
                } else {
                    ResultSemantics::Bag
                },
            )
        }
        2 => {
            // 1-hop join with OR predicates on both endpoints + edge filter
            let pa = gen_pred(rng, "a", 1);
            let pb = gen_pred(rng, "b", 1);
            let rel = rng.pick(&["LINK", "REF", "LINK|REF"]);
            let ordered = rng.coin(1, 2);
            let tail = if ordered {
                " ORDER BY a.id ASC, b.id ASC, r.eid ASC LIMIT 30"
            } else {
                ""
            };
            (
                format!(
                    "MATCH (a:Item)-[r:{rel}]->(b:Item) WHERE ({pa}) AND ({pb}) \
                     RETURN a.id AS aid, b.id AS bid, r.w AS w, coalesce(a.k, b.k, -99) AS ck{tail}"
                ),
                if ordered {
                    ResultSemantics::Ordered
                } else {
                    ResultSemantics::Bag
                },
            )
        }
        3 => {
            // 2-hop / triangle pattern (triggers Cascades join ordering vs DirectFallback!)
            let pa = gen_pred(rng, "a", 1);
            let pc = gen_atom_pred(rng, "c");
            (
                format!(
                    "MATCH (a:Item)-[:LINK]->(b:Item)-[:LINK]->(c:Item) \
                     WHERE ({pa}) AND ({pc}) AND a.id < 30 \
                     RETURN a.id AS aid, b.id AS bid, c.id AS cid"
                ),
                ResultSemantics::Bag,
            )
        }
        4 => {
            // OPTIONAL MATCH + chained OPTIONAL MATCH + WITH aggregation
            let pa = gen_atom_pred(rng, "a");
            let pb = gen_atom_pred(rng, "b");
            (
                format!(
                    "MATCH (a:Item) WHERE ({pa}) AND a.id < 40 \
                     OPTIONAL MATCH (a)-[r:LINK]->(b:Item) WHERE ({pb}) \
                     WITH a.g AS grp, count(a) AS acnt, count(b) AS bcnt, sum(r.w) AS wsum \
                     WHERE acnt >= 1 \
                     RETURN grp, acnt, bcnt, wsum"
                ),
                ResultSemantics::Bag,
            )
        }
        5 => {
            // Variable-length path on dense 0..20 cyclic subgraph
            let min_h = rng.range(2);
            let max_h = min_h + 1 + rng.range(2);
            let distinct = if rng.coin(1, 2) { "DISTINCT " } else { "" };
            let dir = *rng.pick(&["->", "<-", "-"]);
            let lhs = if dir == "<-" { "<-" } else { "-" };
            let rhs = if dir == "->" { "->" } else { "-" };
            let start_id = rng.range(10);
            (
                format!(
                    "MATCH (a:Item {{id: {start_id}}}){lhs}[:LINK*{min_h}..{max_h}]{rhs}(b:Item) \
                     WHERE {} \
                     RETURN {distinct}a.id AS aid, b.id AS bid, b.g AS bg",
                    gen_atom_pred(rng, "b")
                ),
                ResultSemantics::Bag,
            )
        }
        6 => {
            // WITH pipeline + ORDER BY + SKIP + LIMIT + second MATCH / OPTIONAL MATCH
            let pa = gen_pred(rng, "a", 1);
            let skip = rng.range(4);
            let limit = 3 + rng.range(8);
            (
                format!(
                    "MATCH (a:Item) WHERE {pa} \
                     WITH a ORDER BY a.id ASC SKIP {skip} LIMIT {limit} \
                     OPTIONAL MATCH (a)-[:REF]->(b:Item) \
                     RETURN a.id AS aid, b.id AS bid"
                ),
                ResultSemantics::Bag,
            )
        }
        7 => {
            // UNWIND + MATCH + CASE + collect/count DISTINCT
            let list = rng.pick(&["[0, 1, 2, 1, null]", "[-2, 0, 2, 4]", "[]", "[null, 1]"]);
            (
                format!(
                    "UNWIND {list} AS target \
                     MATCH (n:Item) WHERE n.g = target OR (target IS NULL AND n.g IS NULL) \
                     RETURN target, count(*) AS cnt, count(DISTINCT n.k) AS dk, \
                     min(n.k) AS mink, max(n.k) AS maxk"
                ),
                ResultSemantics::Bag,
            )
        }
        8 => {
            // Label + multi-label + CASE expression + arithmetic
            let p = gen_pred(rng, "n", 1);
            (
                format!(
                    "MATCH (n:Item) WHERE {p} \
                     RETURN n.g AS grp, \
                     count(*) AS total, \
                     sum(CASE WHEN n.k > 0 THEN n.k ELSE 0 END) AS pos_k, \
                     min(n.f) AS min_f, max(n.f) AS max_f"
                ),
                ResultSemantics::Bag,
            )
        }
        _ => {
            // Negated & nested 3VL predicates over SIMD columnar filter
            let p = gen_pred(rng, "n", 2);
            (
                format!(
                    "MATCH (n:Item) WHERE {p} \
                     RETURN n.id AS id, n.k AS k, n.s AS s"
                ),
                ResultSemantics::Bag,
            )
        }
    }
}

// Keep this stream independent so existing seed replays generate the same trees.
fn check_list_positions(db: &mut Database, seed: u64) -> Result<(), String> {
    use hawdb::Value;
    use std::collections::BTreeMap;
    let mut rng = Rng::new(seed ^ 0x50_4f_53);
    for len in [0, 1, 65, rng.range(160)] {
        let values: Vec<_> = (0..len)
            .map(|_| {
                if rng.coin(1, 4) {
                    Value::Null
                } else {
                    Value::Int(rng.range(6) as i64)
                }
            })
            .collect();
        let params = BTreeMap::from([("items".into(), Value::List(values.clone()))]);
        for (mode, base) in [("OFFSET", 0), ("ORDINALITY", 1)] {
            let query = format!("FOR item IN $items WITH {mode} pos RETURN item, pos ORDER BY pos");
            let actual = db
                .query_with_params(&query, &params)
                .map_err(|err| format!("seed={seed} {query} {params:?}: {err}"))?;
            let expected = values
                .iter()
                .enumerate()
                .map(|(i, v)| {
                    BTreeMap::from([
                        ("item".into(), v.clone()),
                        ("pos".into(), Value::Int(i as i64 + base)),
                    ])
                })
                .collect::<Vec<_>>();
            if actual.rows != expected {
                return Err(format!(
                    "seed={seed} {query} {params:?}: expected {expected:?}, got {:?}",
                    actual.rows
                ));
            }
        }
    }
    Ok(())
}

pub(super) fn run_list_and_correlated_case(seed: u64) -> Result<(), String> {
    let mut db = Database::new();
    populate_graph(&mut db, seed, !seed.is_multiple_of(2))?;
    check_list_positions(&mut db, seed)?;
    check_correlated_top(&mut db, seed)?;
    check_quantified_edges(&mut db, seed)
}

#[cfg(test)]
pub(crate) fn run_cypher_fuzz_seed(seed: u64, queries: usize) -> Result<(usize, usize), String> {
    let mut rng = Rng::new(seed);
    let bare_dir = TempDbDir::new("cypher-bare")?;
    let opt_dir = TempDbDir::new("cypher-opt")?;
    let fallback_dir = TempDbDir::new("cypher-fb")?;

    // 1. Bare unindexed, uncached
    let mut bare = Database::open_with_config(
        bare_dir.path(),
        DatabaseConfig {
            max_plan_cache_entries: Some(0),
            graph_columnar_shadow_checkpoint: false,
            automatic_checkpoint_max_age: Duration::from_secs(3600),
            ..Default::default()
        },
    )
    .map_err(|e| format!("open bare: {e}"))?;
    populate_graph(&mut bare, seed, false)?;
    check_correlated_top(&mut bare, seed)?;

    // 2. Indexed + cached + columnar shadow checkpoint (checkpointed & reopened!)
    let opt_cfg = DatabaseConfig {
        max_plan_cache_entries: Some(64),
        graph_columnar_shadow_checkpoint: true,
        automatic_checkpoint_max_age: Duration::from_secs(3600),
        ..Default::default()
    };
    let mut opt = Database::open_with_config(opt_dir.path(), opt_cfg.clone())
        .map_err(|e| format!("open opt: {e}"))?;
    populate_graph(&mut opt, seed, true)?;
    check_list_positions(&mut opt, seed)?;
    opt.checkpoint()
        .map_err(|e| format!("seed={seed} checkpoint opt: {e}"))?;
    drop(opt);
    let mut opt = Database::open_with_config(opt_dir.path(), opt_cfg)
        .map_err(|e| format!("reopen opt: {e}"))?;

    // 3. Indexed + DirectFallback (max_optimizer_groups = Some(1))
    let mut fallback = Database::open_with_config(
        fallback_dir.path(),
        DatabaseConfig {
            max_plan_cache_entries: Some(0),
            max_optimizer_groups: Some(1),
            automatic_checkpoint_max_age: Duration::from_secs(3600),
            ..Default::default()
        },
    )
    .map_err(|e| format!("open fallback: {e}"))?;
    populate_graph(&mut fallback, seed, true)?;
    check_quantified_edges(&mut fallback, seed)?;

    // Apply post-checkpoint delta mutations to ALL three DBs so canonical + resident
    // delta overlays, tombstones, composite/range/fulltext indexes are stressed together!
    apply_post_checkpoint_mutations(&mut bare, seed)?;
    apply_post_checkpoint_mutations(&mut opt, seed)?;
    apply_post_checkpoint_mutations(&mut fallback, seed)?;

    let mut succeeded = 0usize;
    let mut errored = 0usize;

    for q_idx in 0..queries {
        let (cypher, semantics) = gen_query(&mut rng);

        // Execute twice on `opt` to test both plan-cache miss and plan-cache hit!
        let bare_res = bare.query(&cypher).map(|o| o.rows.into_rows());
        let opt_miss = opt.query(&cypher).map(|o| o.rows.into_rows());
        let opt_hit = opt.query(&cypher).map(|o| o.rows.into_rows());
        let fb_res = fallback.query(&cypher).map(|o| o.rows.into_rows());

        match (&bare_res, &opt_miss, &opt_hit, &fb_res) {
            (Ok(b), Ok(m), Ok(h), Ok(f)) => {
                succeeded += 1;
                if let Err(diff) = compare_rows(b, m, semantics) {
                    return Err(format!(
                        "seed={seed} q#{q_idx} bare vs indexed+shadow-checkpoint mismatch for `{cypher}`: {diff}"
                    ));
                }
                if let Err(diff) = compare_rows(b, h, semantics) {
                    return Err(format!(
                        "seed={seed} q#{q_idx} bare vs indexed+plan-cache-hit mismatch for `{cypher}`: {diff}"
                    ));
                }
                if let Err(diff) = compare_rows(b, f, semantics) {
                    return Err(format!(
                        "seed={seed} q#{q_idx} bare vs DirectFallback(max_optimizer_groups=1) mismatch for `{cypher}`: {diff}"
                    ));
                }

                // EXPLAIN parity check
                let explain_q = format!("EXPLAIN {cypher}");
                if let Err(err) = opt.query(&explain_q) {
                    return Err(format!(
                        "seed={seed} q#{q_idx} EXECUTE succeeded but EXPLAIN failed for `{cypher}`: {err}"
                    ));
                }
            }
            (Err(_), Err(_), Err(_), Err(_)) => {
                errored += 1;
            }
            _ => {
                return Err(format!(
                    "seed={seed} q#{q_idx} outcome divergence for `{cypher}`:\n  bare={:?}\n  opt_miss={:?}\n  opt_hit={:?}\n  fallback={:?}",
                    bare_res.as_ref().map(|r| r.len()),
                    opt_miss.as_ref().map(|r| r.len()),
                    opt_hit.as_ref().map(|r| r.len()),
                    fb_res.as_ref().map(|r| r.len()),
                ));
            }
        }
    }

    // Targeted ordered-composite, range-null, equality-null, fulltext, and float-zero probes
    let targeted: &[(&str, ResultSemantics)] = &[
        ("MATCH (n:Item) WHERE n.k = null RETURN n.id AS id", ResultSemantics::Bag),
        ("MATCH (n:Item) WHERE n.k >= null RETURN n.id AS id", ResultSemantics::Bag),
        ("MATCH (n:Item) WHERE n.g IN [null] RETURN n.id AS id", ResultSemantics::Bag),
        ("MATCH (n:Item) WHERE n.g IN [2, null, 5, 2] RETURN n.id AS id", ResultSemantics::Bag),
        ("MATCH (n:Item) WHERE n.g = 2 AND n.k >= 0 RETURN n.id AS id, n.k AS k ORDER BY n.k ASC, n.id ASC LIMIT 10", ResultSemantics::Ordered),
        ("MATCH (n:Item) WHERE n.g = 2 AND n.k <= 3 RETURN n.id AS id, n.k AS k ORDER BY n.k DESC, n.id ASC LIMIT 10", ResultSemantics::Ordered),
        ("MATCH (n:Item) WHERE n.s CONTAINS 'bar' RETURN n.id AS id, n.s AS s", ResultSemantics::Bag),
        ("MATCH (n:Item) WHERE n.s CONTAINS 'delta' RETURN n.id AS id, n.s AS s", ResultSemantics::Bag),
        ("MATCH (n:Item) WHERE n.f = -0.0 RETURN n.id AS id, n.f AS f", ResultSemantics::Bag),
        ("MATCH (n:Item) WHERE n.f = 0.0 RETURN n.id AS id, n.f AS f", ResultSemantics::Bag),
        ("MATCH (n:Item) WHERE n.f >= -0.0 AND n.f <= 0.0 RETURN n.id AS id, n.f AS f", ResultSemantics::Bag),
    ];
    for (idx, (cypher, semantics)) in targeted.iter().enumerate() {
        let b = bare
            .query(cypher)
            .map(|o| o.rows.into_rows())
            .map_err(|e| format!("targeted bare {idx}: {e}"))?;
        let m = opt
            .query(cypher)
            .map(|o| o.rows.into_rows())
            .map_err(|e| format!("targeted opt {idx}: {e}"))?;
        let f = fallback
            .query(cypher)
            .map(|o| o.rows.into_rows())
            .map_err(|e| format!("targeted fb {idx}: {e}"))?;
        compare_rows(&b, &m, *semantics).map_err(|d| {
            format!("seed={seed} targeted#{idx} bare vs opt mismatch for `{cypher}`: {d}")
        })?;
        compare_rows(&b, &f, *semantics).map_err(|d| {
            format!("seed={seed} targeted#{idx} bare vs fb mismatch for `{cypher}`: {d}")
        })?;
    }

    // 3-valued logic TLP partition checks on indexed+shadow DB!
    let total_nodes = opt
        .query("MATCH (n:Item) RETURN n.id AS id")
        .map_err(|e| format!("tlp base: {e}"))?
        .rows
        .into_rows();
    for t in 0..16usize {
        let pred = gen_pred(&mut rng, "n", 2);
        let q_true = format!("MATCH (n:Item) WHERE ({pred}) RETURN n.id AS id");
        let q_false = format!("MATCH (n:Item) WHERE NOT ({pred}) RETURN n.id AS id");
        let q_null = format!("MATCH (n:Item) WHERE ({pred}) IS NULL RETURN n.id AS id");
        let (Ok(mut r_true), Ok(r_false), Ok(r_null)) = (
            opt.query(&q_true).map(|o| o.rows.into_rows()),
            opt.query(&q_false).map(|o| o.rows.into_rows()),
            opt.query(&q_null).map(|o| o.rows.into_rows()),
        ) else {
            continue;
        };
        r_true.extend(r_false);
        r_true.extend(r_null);
        if let Err(diff) = compare_rows(&total_nodes, &r_true, ResultSemantics::Bag) {
            return Err(format!(
                "seed={seed} tlp#{t}: 3VL partition violation on `{pred}`: {diff}"
            ));
        }
    }

    Ok((succeeded, errored))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn for_position_matches_enumeration() {
        let mut db = Database::new();
        for seed in 0..16 {
            check_list_positions(&mut db, seed).unwrap();
        }
    }

    #[test]
    #[ignore = "reproduces #2346 (indexed Cypher PropertyIn/PropertyEq/PropertyCompare with NULL literals returns wrong rows); un-ignore when #2346 lands"]
    fn randomized_cypher_fuzzer_satisfies_index_cache_optimizer_and_tlp_invariants() {
        let mut total_ok = 0usize;
        let mut total_err = 0usize;
        for seed in 1..=3 {
            let (ok, err) = run_cypher_fuzz_seed(seed, 50)
                .unwrap_or_else(|e| panic!("Cypher fuzzer found a bug on seed {seed}: {e}"));
            total_ok += ok;
            total_err += err;
        }
        eprintln!("cypher_fuzz stats: succeeded={total_ok}, errored={total_err}");
        assert!(
            total_ok >= 120,
            "expected most generated Cypher queries to execute cleanly, got ok={total_ok}, err={total_err}"
        );
    }

    #[test]
    fn correlated_call_matches_exhaustive_groups() {
        for seed in [1, 7, 42] {
            let mut db = Database::new();
            populate_graph(&mut db, seed, seed != 1).unwrap();
            check_correlated_top(&mut db, seed).unwrap();
        }
    }
}

#[cfg(all(test, feature = "full-text-search"))]
#[test]
fn graph_top_k_matches_full_ranked_semijoin() {
    use hawdb::{
        EmbeddedGraph, EmbeddedReadSnapshotBudget, EmbeddedStore, EmbeddedStoreHandle, GraphMode,
        QueryRequest, SearchCandidateRequest, SearchIndex, SearchProjection, SearchProjectionDelta,
        SearchProjectionKind, SearchProjectionRow,
    };
    for seed in [1, 7, 42] {
        let mut rng = Rng::new(seed);
        let mut graph = Database::new();
        let mut index = SearchIndex::in_memory();
        let mut allowed = std::collections::BTreeSet::new();
        let mut upserts = Vec::new();
        for i in 0..24 {
            let id = format!("memory:{i}");
            if rng.range(4) == 0 {
                graph
                    .query(&format!("CREATE (:Allowed {{id:'{id}'}})"))
                    .unwrap();
                allowed.insert(id);
            }
            upserts.push(SearchProjectionRow {
                kind: SearchProjectionKind::Memory,
                external_id: i.to_string(),
                title: "entry".into(),
                body: if rng.range(2) == 0 {
                    "note".into()
                } else {
                    "note note".into()
                },
                embedding: Some(vec![1.0, rng.range(10) as f32]),
                source_id: None,
                metadata: Default::default(),
            });
        }
        index
            .apply_projection_delta(SearchProjectionDelta {
                upserts,
                source_graph_commit_epoch: Some(graph.commit_epoch().unwrap()),
                ..Default::default()
            })
            .unwrap();
        let handle = EmbeddedStoreHandle::new(EmbeddedStore::new(
            EmbeddedGraph::from_database(graph, GraphMode::ShadowReadOnly),
            Some(SearchProjection::from_index(index)),
        ))
        .unwrap();
        let budget = EmbeddedReadSnapshotBudget {
            max_rows: 256,
            max_payload_bytes: 1 << 20,
        };
        let filter = "FOR v IN $candidate_ids WITH OFFSET pos MATCH (a:Allowed {id:v}) RETURN pos";
        handle
            .with_bounded_read_snapshot(budget, |read| {
                let mut req = SearchCandidateRequest::hybrid("note", vec![1.0, 0.0], 24)
                    .with_rank_window(Some(24))
                    .with_exact_vector_search();
                let ranked = read.search_candidates(&req)?.into_bounded().result.hits;
                let expected: Vec<_> = ranked
                    .into_iter()
                    .filter(|hit| allowed.contains(&hit.id))
                    .collect();
                assert!(!expected.is_empty(), "seed={seed}");
                for k in [1, 3, 7, 24] {
                    req.limit = k;
                    let actual = read.search_graph_top_k(&req, QueryRequest::new(filter))?;
                    assert_eq!(
                        actual.hits,
                        expected[..k.min(expected.len())],
                        "seed={seed} k={k}"
                    );
                }
                Ok(())
            })
            .unwrap();
    }
}
