// Copyright 2026 Nowledge
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//! Single-node WHERE conjuncts of a node product filter each input before the
//! product forms pairs (#2125).

use super::*;
use hawdb_plan_cypher::PhysicalPlanKind;

/// `id`, `x = id % 5`, and `name` only on even ids.
fn memories(count: i64) -> Database {
    let mut db = Database::new();
    for id in 0..count {
        let name = if id % 2 == 0 {
            Value::String(format!("m{id}"))
        } else {
            Value::Null
        };
        db.query_with_params(
            "CREATE (:Memory {id: $id, x: $x, name: $name})",
            &BTreeMap::from([
                ("id".into(), Value::Int(id)),
                ("x".into(), Value::Int(id % 5)),
                ("name".into(), name),
            ]),
        )
        .unwrap();
    }
    db
}

fn pairs(output: &QueryOutput) -> Vec<(i64, i64)> {
    let mut pairs = output
        .rows
        .iter()
        .map(|row| match (row.get("a"), row.get("b")) {
            (Some(Value::Int(a)), Some(Value::Int(b))) => (*a, *b),
            row => panic!("unexpected row {row:?}"),
        })
        .collect::<Vec<_>>();
    pairs.sort_unstable();
    pairs
}

type PairFilter = Box<dyn Fn(i64, i64) -> bool>;

fn expected(count: i64, keep: impl Fn(i64, i64) -> bool) -> Vec<(i64, i64)> {
    (0..count)
        .flat_map(|a| (0..count).map(move |b| (a, b)))
        .filter(|(a, b)| keep(*a, *b))
        .collect()
}

#[test]
fn bounded_node_product_forms_only_matching_pairs() {
    const COUNT: i64 = 2_000;
    let mut db = memories(COUNT);
    let query =
        "MATCH (a:Memory), (b:Memory) WHERE a.id < 32 AND b.id < 32 RETURN a.id AS a, b.id AS b";
    let profile = db
        .explain_analyze_query_with_params(query, &BTreeMap::new())
        .unwrap();
    assert_eq!(
        pairs(&profile.output),
        expected(COUNT, |a, b| a < 32 && b < 32)
    );
    let rows = |kind| {
        profile
            .execution_profile
            .operator_cardinality_profiles
            .iter()
            .filter(|report| report.operator == kind)
            .map(|report| report.actual_rows.unwrap_or_default())
            .collect::<Vec<_>>()
    };
    // Each input yields its 32 matches, so the product forms 32 x 32 pairs
    // rather than 2,000 x 2,000 filtered afterwards.
    assert_eq!(
        rows(PhysicalPlanKind::NodeCartesianProductExec),
        vec![32 * 32],
        "{}",
        profile.physical_plan.explain(0)
    );
    assert_eq!(rows(PhysicalPlanKind::FilterExec), vec![32, 32]);
    let largest = profile
        .execution_profile
        .operator_cardinality_profiles
        .iter()
        .filter_map(|report| report.actual_rows)
        .max()
        .unwrap();
    assert!(largest <= COUNT as usize, "{largest}");
}

#[test]
fn node_product_predicate_placement_preserves_results() {
    const COUNT: i64 = 40;
    let mut db = memories(COUNT);
    db.query("MATCH (a:Memory), (b:Memory) WHERE a.id % 3 = 0 AND b.id = a.id + 1 CREATE (a)-[:NEXT]->(b)")
        .unwrap();
    let parameters = BTreeMap::from([
        ("low".into(), Value::Int(7)),
        ("high".into(), Value::Int(33)),
    ]);
    let name = |id: i64| id % 2 == 0;
    let cases: Vec<(&str, PairFilter)> = vec![
        ("a.id < 6 AND b.id < 4", Box::new(|a, b| a < 6 && b < 4)),
        // OR across sides stays above the product.
        ("a.id < 3 OR b.id < 2", Box::new(|a, b| a < 3 || b < 2)),
        (
            "(a.id < 3 OR a.id > 37) AND NOT b.id >= 4",
            Box::new(|a, b| !(3..=37).contains(&a) && b < 4),
        ),
        // NULL names: IS NULL keeps them; a comparison against NULL is not
        // TRUE, so a pushed conjunct drops them just as the product filter.
        (
            "a.id < 5 AND b.name IS NULL AND b.id < 9",
            Box::new(move |a, b| a < 5 && !name(b) && b < 9),
        ),
        (
            "a.name = 'm4' AND b.name <> 'm2' AND b.id < 6",
            Box::new(move |a, b| a == 4 && name(b) && b != 2 && b < 6),
        ),
        (
            "a.id < $low AND b.id >= $high",
            Box::new(|a, b| a < 7 && b >= 33),
        ),
        // Single-node relationship existence filters its own input.
        (
            "(a)-[:NEXT]->() AND a.id < 10 AND b.id < 2",
            Box::new(|a, b| a % 3 == 0 && a < 10 && b < 2),
        ),
        // A cross-side key stays above and becomes a hash join.
        (
            "a.id < 9 AND b.id < 12 AND a.x = b.x",
            Box::new(|a, b| a < 9 && b < 12 && a % 5 == b % 5),
        ),
        // A conjunct that may fail keeps the whole predicate above.
        ("a.id + 1 < 4 AND b.id < 3", Box::new(|a, b| a < 3 && b < 3)),
    ];
    for (predicate, keep) in cases {
        let query =
            format!("MATCH (a:Memory), (b:Memory) WHERE {predicate} RETURN a.id AS a, b.id AS b");
        let output = db.query_with_params(&query, &parameters).unwrap();
        assert_eq!(pairs(&output), expected(COUNT, keep), "{query}");
    }
    // Three inputs, one bound each plus a cross key between two of them.
    let output = db
        .query(
            "MATCH (a:Memory), (b:Memory), (c:Memory) WHERE a.id < 4 AND b.id < 3 AND c.id < 6 AND a.x = c.x \
             RETURN a.id AS a, b.id AS b, c.id AS c",
        )
        .unwrap();
    let mut actual = output
        .rows
        .iter()
        .map(|row| {
            ["a", "b", "c"].map(|name| match row.get(name) {
                Some(Value::Int(id)) => *id,
                value => panic!("unexpected {value:?}"),
            })
        })
        .collect::<Vec<_>>();
    actual.sort_unstable();
    let mut expected = Vec::new();
    for a in 0..4 {
        for b in 0..3 {
            for c in 0..6 {
                if a % 5 == c % 5 {
                    expected.push([a, b, c]);
                }
            }
        }
    }
    assert_eq!(actual, expected);
}
