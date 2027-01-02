// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

//! Independent Rust graph reference models for Cypher variable-length paths
//! (`*0..k`, `*1..k`, undirected/reverse, cycles, self-loops, parallel edges)
//! and `OPTIONAL MATCH` (inline WHERE, chained OPTIONAL MATCH, NULL-preserving
//! aggregations).

use super::*;
use std::collections::BTreeSet;

#[derive(Clone, Debug)]
struct GraphNode {
    id: i64,
    weight: Option<i64>,
    group: i64,
}

#[derive(Clone, Debug)]
struct GraphEdge {
    eid: usize,
    src: usize,
    dst: usize,
    cost: Option<i64>,
}

struct ModelGraph {
    nodes: Vec<GraphNode>,
    edges: Vec<GraphEdge>,
}

impl ModelGraph {
    fn generate(seed: u64) -> Self {
        let mut state = seed.wrapping_mul(0x9e37_79b9_7f4a_7c15) ^ 0xa076_1d64_78bd_642f;
        let mut next = || {
            state = state.wrapping_add(0x9e37_79b9_7f4a_7c15);
            let mut z = state;
            z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
            z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
            z ^ (z >> 31)
        };
        let node_count = 6 + (next() % 4) as usize; // 6..=9 nodes (includes isolated nodes)
        let mut nodes = Vec::with_capacity(node_count);
        for i in 0..node_count {
            let weight = if i % 4 == 0 {
                None
            } else {
                Some((next() % 9) as i64 - 2)
            };
            nodes.push(GraphNode {
                id: i as i64,
                weight,
                group: (i % 3) as i64,
            });
        }
        let edge_count = 8 + (next() % 6) as usize;
        let mut edges = Vec::with_capacity(edge_count + 2);
        // Guarantee at least one self-loop and one parallel edge pair to stress uniqueness.
        let active_nodes = node_count - 1; // keep last node potentially isolated or low-degree
        edges.push(GraphEdge {
            eid: 0,
            src: 0,
            dst: 0,
            cost: Some(1),
        });
        edges.push(GraphEdge {
            eid: 1,
            src: 0,
            dst: 1,
            cost: Some(2),
        });
        edges.push(GraphEdge {
            eid: 2,
            src: 0,
            dst: 1,
            cost: None,
        });
        for eid in 3..edge_count + 3 {
            let src = (next() as usize) % active_nodes;
            let dst = (next() as usize) % active_nodes;
            let cost = if eid % 4 == 0 {
                None
            } else {
                Some((next() % 7) as i64)
            };
            edges.push(GraphEdge {
                eid,
                src,
                dst,
                cost,
            });
        }
        Self { nodes, edges }
    }

    /// Enumerates all (start_id, end_id) pairs reachable by edge-simple walks
    /// with length in `min_hops..=max_hops` (Cypher relationship-uniqueness semantics).
    fn varlen_pairs(&self, min_hops: usize, max_hops: usize, direction: i8) -> Vec<(i64, i64)> {
        let mut out = Vec::new();
        for start in 0..self.nodes.len() {
            if min_hops == 0 {
                out.push((self.nodes[start].id, self.nodes[start].id));
            }
            let mut used = vec![false; self.edges.len()];
            self.dfs(
                start, start, 0, min_hops, max_hops, direction, &mut used, &mut out,
            );
        }
        out
    }

    #[allow(clippy::too_many_arguments)]
    fn dfs(
        &self,
        origin: usize,
        current: usize,
        depth: usize,
        min_hops: usize,
        max_hops: usize,
        direction: i8,
        used: &mut [bool],
        out: &mut Vec<(i64, i64)>,
    ) {
        if depth == max_hops {
            return;
        }
        for edge in &self.edges {
            if used[edge.eid] {
                continue;
            }
            let next_node = match direction {
                1 if edge.src == current => Some(edge.dst),
                -1 if edge.dst == current => Some(edge.src),
                0 => {
                    if edge.src == current && edge.dst == current {
                        // Self-loop traversed once in undirected mode.
                        Some(current)
                    } else if edge.src == current {
                        Some(edge.dst)
                    } else if edge.dst == current {
                        Some(edge.src)
                    } else {
                        None
                    }
                }
                _ => None,
            };
            let Some(next_node) = next_node else {
                continue;
            };
            let next_depth = depth + 1;
            if next_depth >= min_hops {
                out.push((self.nodes[origin].id, self.nodes[next_node].id));
            }
            used[edge.eid] = true;
            self.dfs(
                origin, next_node, next_depth, min_hops, max_hops, direction, used, out,
            );
            used[edge.eid] = false;
        }
    }
}

fn check_rows(
    phase: &str,
    db: &mut Database,
    query: &str,
    params: &BTreeMap<String, Value>,
    expected: &[Row],
    ordered: bool,
) -> std::result::Result<(), String> {
    let actual = db
        .query_with_params(query, params)
        .map_err(|e| format!("{phase}: query `{query}` failed: {e}"))?
        .rows
        .into_rows();
    compare_rows(
        &actual,
        expected,
        if ordered {
            ResultSemantics::Ordered
        } else {
            ResultSemantics::Bag
        },
    )
    .map_err(|detail| {
        format!(
            "{phase}: mismatch for `{query}`: {detail} (actual={} expected={})",
            actual.len(),
            expected.len()
        )
    })
}

pub(crate) fn run_cypher_paths_and_optional_case(seed: u64) -> std::result::Result<(), String> {
    let graph = ModelGraph::generate(seed);
    let mut db = Database::new();

    for node in &graph.nodes {
        let mut params = BTreeMap::new();
        params.insert("id".to_string(), Value::Int(node.id));
        params.insert("g".to_string(), Value::Int(node.group));
        if let Some(w) = node.weight {
            params.insert("w".to_string(), Value::Int(w));
            db.query_with_params("CREATE (:V {id: $id, weight: $w, grp: $g})", &params)
                .map_err(|e| format!("create node: {e}"))?;
        } else {
            db.query_with_params("CREATE (:V {id: $id, weight: null, grp: $g})", &params)
                .map_err(|e| format!("create null node: {e}"))?;
        }
    }
    for edge in &graph.edges {
        let params = BTreeMap::from([
            ("s".to_string(), Value::Int(graph.nodes[edge.src].id)),
            ("d".to_string(), Value::Int(graph.nodes[edge.dst].id)),
            ("eid".to_string(), Value::Int(edge.eid as i64)),
            (
                "cost".to_string(),
                edge.cost.map_or(Value::Null, Value::Int),
            ),
        ]);
        db.query_with_params(
            "MATCH (a:V {id: $s}), (b:V {id: $d}) CREATE (a)-[:LINK {eid: $eid, cost: $cost}]->(b)",
            &params,
        )
        .map_err(|e| format!("create edge: {e}"))?;
    }

    let empty = BTreeMap::new();

    // 1. Directed variable-length paths: *1..2, *1..3, *2..3, *0..2 (with cycles, self-loops, parallel edges).
    for (label, min_h, max_h, pattern, dir) in [
        ("dir_1_2", 1, 2, "-[:LINK*1..2]->", 1),
        ("dir_1_3", 1, 3, "-[:LINK*1..3]->", 1),
        ("dir_2_3", 2, 3, "-[:LINK*2..3]->", 1),
        ("dir_0_2", 0, 2, "-[:LINK*0..2]->", 1),
        ("rev_1_2", 1, 2, "<-[:LINK*1..2]-", -1),
        ("undir_1_2", 1, 2, "-[:LINK*1..2]-", 0),
    ] {
        let pairs = graph.varlen_pairs(min_h, max_h, dir);
        let expected: Vec<Row> = pairs
            .iter()
            .map(|&(a, b)| row(&[("a", Value::Int(a)), ("b", Value::Int(b))]))
            .collect();
        let query = format!("MATCH (a:V){pattern}(b:V) RETURN a.id AS a, b.id AS b");
        check_rows(label, &mut db, &query, &empty, &expected, false)?;

        // Also check DISTINCT pairs against deduplicated model.
        let distinct_pairs: BTreeSet<(i64, i64)> = pairs.iter().copied().collect();
        let expected_distinct: Vec<Row> = distinct_pairs
            .iter()
            .map(|&(a, b)| row(&[("a", Value::Int(a)), ("b", Value::Int(b))]))
            .collect();
        let distinct_query =
            format!("MATCH (a:V){pattern}(b:V) RETURN DISTINCT a.id AS a, b.id AS b ORDER BY a, b");
        check_rows(
            &format!("{label}_distinct"),
            &mut db,
            &distinct_query,
            &empty,
            &expected_distinct,
            true,
        )?;
    }

    // 2. OPTIONAL MATCH with inline WHERE filter (must preserve unmatched left nodes with NULL right).
    let w_cut = (seed % 5) as i64 - 1;
    let mut opt_expected = Vec::new();
    for a in &graph.nodes {
        let mut matched = false;
        for e in &graph.edges {
            if graph.nodes[e.src].id == a.id {
                let b = &graph.nodes[e.dst];
                if b.weight.is_some_and(|w| w >= w_cut) {
                    opt_expected.push(row(&[("a", Value::Int(a.id)), ("b", Value::Int(b.id))]));
                    matched = true;
                }
            }
        }
        if !matched {
            opt_expected.push(row(&[("a", Value::Int(a.id)), ("b", Value::Null)]));
        }
    }
    let w_params = BTreeMap::from([("w".to_string(), Value::Int(w_cut))]);
    check_rows(
        "optional_match_inline_where",
        &mut db,
        "MATCH (a:V) OPTIONAL MATCH (a)-[:LINK]->(b:V) WHERE b.weight >= $w RETURN a.id AS a, b.id AS b",
        &w_params,
        &opt_expected,
        false,
    )?;

    // 3. Chained OPTIONAL MATCH: (a) OPTIONAL MATCH (a)->(b) OPTIONAL MATCH (b)->(c).
    let mut chained_expected = Vec::new();
    for a in &graph.nodes {
        let mut b_matches = Vec::new();
        for e1 in &graph.edges {
            if graph.nodes[e1.src].id == a.id {
                b_matches.push(e1.dst);
            }
        }
        if b_matches.is_empty() {
            chained_expected.push(row(&[
                ("a", Value::Int(a.id)),
                ("b", Value::Null),
                ("c", Value::Null),
            ]));
        } else {
            for b_idx in b_matches {
                let b_id = graph.nodes[b_idx].id;
                let mut c_matched = false;
                for e2 in &graph.edges {
                    if e2.src == b_idx {
                        chained_expected.push(row(&[
                            ("a", Value::Int(a.id)),
                            ("b", Value::Int(b_id)),
                            ("c", Value::Int(graph.nodes[e2.dst].id)),
                        ]));
                        c_matched = true;
                    }
                }
                if !c_matched {
                    chained_expected.push(row(&[
                        ("a", Value::Int(a.id)),
                        ("b", Value::Int(b_id)),
                        ("c", Value::Null),
                    ]));
                }
            }
        }
    }
    check_rows(
        "chained_optional_match",
        &mut db,
        "MATCH (a:V) OPTIONAL MATCH (a)-[:LINK]->(b:V) OPTIONAL MATCH (b)-[:LINK]->(c:V) \
         RETURN a.id AS a, b.id AS b, c.id AS c",
        &empty,
        &chained_expected,
        false,
    )?;

    // 4. OPTIONAL MATCH + WITH aggregation (count(b) vs count(*), sum(b.weight), collect(b.id)).
    let mut agg_expected = Vec::new();
    for a in &graph.nodes {
        let mut b_count = 0_i64;
        let mut weight_sum = 0_i64;
        for e in &graph.edges {
            if graph.nodes[e.src].id == a.id {
                let b = &graph.nodes[e.dst];
                if b.weight.is_some_and(|w| w >= w_cut) {
                    b_count += 1;
                    weight_sum += b.weight.unwrap();
                }
            }
        }
        let star_count = b_count.max(1);
        agg_expected.push(row(&[
            ("a", Value::Int(a.id)),
            ("deg", Value::Int(b_count)),
            ("rows", Value::Int(star_count)),
            ("total", Value::Int(weight_sum)),
        ]));
    }
    check_rows(
        "optional_match_aggregation",
        &mut db,
        "MATCH (a:V) OPTIONAL MATCH (a)-[:LINK]->(b:V) WHERE b.weight >= $w \
         WITH a, count(b) AS deg, count(*) AS rows, sum(b.weight) AS total \
         RETURN a.id AS a, deg, rows, total",
        &w_params,
        &agg_expected,
        false,
    )?;

    // 5. Cyclic variable-length path returning to the same bound node: (a)-[:LINK*1..3]->(a).
    let cyclic_expected: Vec<Row> = graph
        .varlen_pairs(1, 3, 1)
        .into_iter()
        .filter(|(a, b)| a == b)
        .map(|(a, _)| row(&[("a", Value::Int(a))]))
        .collect();
    check_rows(
        "cyclic_varlen_same_node",
        &mut db,
        "MATCH (a:V)-[:LINK*1..3]->(a) RETURN a.id AS a",
        &empty,
        &cyclic_expected,
        false,
    )?;

    // 6. OPTIONAL MATCH with variable-length path fails closed with a parse error.
    let err = db
        .query("MATCH (a:V) OPTIONAL MATCH (a)-[:LINK*1..2]->(b:V) RETURN a.id AS a, b.id AS b")
        .expect_err("OPTIONAL MATCH varlen must refuse cleanly");
    if !err
        .to_string()
        .contains("OPTIONAL MATCH supports only one-hop relationships")
    {
        return Err(format!("unexpected OPTIONAL MATCH varlen error: {err}"));
    }

    // 7. Bound-both-ends OPTIONAL MATCH: MATCH (a:V), (b:V) WHERE a.id < 3 AND b.id < 3 OPTIONAL MATCH (a)-[r:LINK]->(b).
    let mut bound_ends_expected = Vec::new();
    for a in graph.nodes.iter().filter(|n| n.id < 3) {
        for b in graph.nodes.iter().filter(|n| n.id < 3) {
            let mut matched = false;
            for e in &graph.edges {
                if graph.nodes[e.src].id == a.id && graph.nodes[e.dst].id == b.id {
                    bound_ends_expected.push(row(&[
                        ("a", Value::Int(a.id)),
                        ("b", Value::Int(b.id)),
                        ("eid", Value::Int(e.eid as i64)),
                    ]));
                    matched = true;
                }
            }
            if !matched {
                bound_ends_expected.push(row(&[
                    ("a", Value::Int(a.id)),
                    ("b", Value::Int(b.id)),
                    ("eid", Value::Null),
                ]));
            }
        }
    }
    check_rows(
        "optional_match_both_ends_bound",
        &mut db,
        "MATCH (a:V), (b:V) WHERE a.id < 3 AND b.id < 3 \
         OPTIONAL MATCH (a)-[r:LINK]->(b) \
         RETURN a.id AS a, b.id AS b, r.eid AS eid",
        &empty,
        &bound_ends_expected,
        false,
    )?;

    // 8. WITH ORDER BY + LIMIT followed by OPTIONAL MATCH.
    let mut top_nodes = graph.nodes.clone();
    top_nodes.sort_by_key(|n| n.id);
    top_nodes.truncate(3);
    let mut with_opt_expected = Vec::new();
    for a in &top_nodes {
        let mut matched = false;
        for e in &graph.edges {
            if graph.nodes[e.src].id == a.id {
                with_opt_expected.push(row(&[
                    ("a", Value::Int(a.id)),
                    ("b", Value::Int(graph.nodes[e.dst].id)),
                ]));
                matched = true;
            }
        }
        if !matched {
            with_opt_expected.push(row(&[("a", Value::Int(a.id)), ("b", Value::Null)]));
        }
    }
    check_rows(
        "with_limit_then_optional_match",
        &mut db,
        "MATCH (a:V) WITH a ORDER BY a.id ASC LIMIT 3 \
         OPTIONAL MATCH (a)-[:LINK]->(b:V) \
         RETURN a.id AS a, b.id AS b",
        &empty,
        &with_opt_expected,
        false,
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn cypher_varlen_paths_and_optional_match_match_independent_graph_model() {
        for seed in [1, 7, 42, 99, 2026] {
            run_cypher_paths_and_optional_case(seed).unwrap_or_else(|err| {
                panic!("cypher varlen/optional oracle failed for seed {seed}: {err}")
            });
        }
    }
}
