// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

use super::*;
use crate::graph::pattern_start::tests::catalog;
use crate::{CascadesOptimizer, OptimizerTrace};
use hawdb_plan_cypher::{plan_with_params, PhysicalPlan};
use std::collections::BTreeMap;

fn logical(query: &str) -> LogicalPlan {
    let statement = hawdb_cypher::parse(query).unwrap();
    plan_with_params(&statement, &BTreeMap::new()).unwrap()
}

fn optimize(query: &str) -> (PhysicalPlan, OptimizerTrace) {
    CascadesOptimizer::default().optimize_with_catalog(&logical(query), &catalog())
}

fn rule_events(trace: &OptimizerTrace) -> Vec<String> {
    trace
        .rule_events
        .iter()
        .filter(|event| event.rule() == OptionalOptimizerRule::CostBasedPatternStart.as_str())
        .map(|event| event.clone().into_decision())
        .collect()
}

const EMPLOYEES: &str = "MATCH (f:Person)-[w:WORK_AT]->(c:Organisation)-[:IS_LOCATED_IN]->(p:Place {name: 'Country3'}) \
     RETURN f, w, c";

#[test]
fn a_chain_ending_at_a_seekable_node_starts_from_its_seek() {
    let (plan, trace) = optimize(EMPLOYEES);
    let explain = plan.explain(0);
    let lines = explain.lines().map(str::trim).collect::<Vec<_>>();
    let seek = lines
        .iter()
        .position(|line| line.starts_with("IndexNodeSeek variable=p label=Place property=name"))
        .unwrap_or_else(|| panic!("{explain}"));
    // The walk back flips each direction; the relationship variable stays.
    let located = lines
        .iter()
        .position(|line| {
            line.starts_with(
                "AdjacencyExpandExec source=p:Place rel_type=IS_LOCATED_IN direction=<-",
            ) && line.ends_with("target=c:Organisation")
        })
        .unwrap_or_else(|| panic!("{explain}"));
    let works = lines
        .iter()
        .position(|line| {
            line.starts_with("AdjacencyExpandExec source=c:Organisation rel=w:WORK_AT direction=<-")
                && line.ends_with("target=f:Person")
        })
        .unwrap_or_else(|| panic!("{explain}"));
    assert!(works < located && located < seek, "{explain}");
    let events = rule_events(&trace);
    assert!(
        events.iter().any(|event| event.starts_with(
            "apply transformation:cost_based_pattern_start: start Expand chain at p with an index seek on Place.name"
        )),
        "{events:?}"
    );
}

#[test]
fn a_disabled_rule_or_an_optimistic_catalog_keeps_the_chain() {
    let plan = logical(EMPLOYEES);
    let mut events = Vec::new();
    let disabled = OptimizerQualificationOptions::default()
        .without_rule(OptionalOptimizerRule::CostBasedPatternStart);
    assert_eq!(
        rewrite(plan.clone(), &catalog(), disabled, &mut events),
        plan
    );
    assert!(
        matches!(events.as_slice(), [event] if event.outcome() == crate::RuleOutcome::Skipped),
        "{events:?}"
    );
    events.clear();
    assert_eq!(
        rewrite(
            plan.clone(),
            &OptimizerCatalog::optimistic(),
            OptimizerQualificationOptions::default(),
            &mut events
        ),
        plan
    );
    assert!(events.is_empty(), "{events:?}");
}

#[test]
fn a_selective_text_start_splits_at_the_meeting_node() {
    // Both ends seek. Walking KNOWS*1..2 back from every employee is not
    // cheaper than the person seek, but the WORK_AT/IS_LOCATED_IN rest is
    // cheaper built once from the place and probed per friend.
    let (plan, trace) = optimize(
        "MATCH (a:Person {id: 7})-[:KNOWS*1..2]-(f:Person)-[:WORK_AT]->(c:Organisation)-[:IS_LOCATED_IN]->(:Place {name: 'Country3'}) \
         RETURN f",
    );
    let explain = plan.explain(0);
    assert!(
        explain.contains("IndexNodeSeek variable=a label=Person property=id"),
        "{explain}"
    );
    let graph_match = explain
        .lines()
        .find(|line| line.contains("GraphMatchExec"))
        .unwrap_or_else(|| panic!("{explain}"));
    assert!(
        graph_match
            .contains("steps=[Node(GraphMatchNode { variable: \"__anon0\", label: \"Place\"")
            && graph_match.contains("hash_join=key:f build_conjuncts=[]"),
        "{graph_match}\n{:#?}",
        trace.decisions
    );
    for expected in [
        "apply transformation:graph_match_hash_join: split Expand chain at f: expand a to it, then join a GraphMatchExec built once from __anon0",
        "GraphMatchExec runs as the hash join chosen when its Expand chain was split at f",
    ] {
        assert!(
            trace
                .decisions
                .iter()
                .any(|decision| decision.starts_with(expected)),
            "{expected}\n{:#?}",
            trace.decisions
        );
    }
}

#[test]
fn union_all_reorders_both_chains() {
    let (plan, _) = optimize(&format!("{EMPLOYEES} UNION ALL {EMPLOYEES}"));
    let explain = plan.explain(0);
    assert_eq!(
        explain
            .matches("IndexNodeSeek variable=p label=Place property=name")
            .count(),
        2,
        "{explain}"
    );
}

#[test]
fn reverse_only_selective_hub_pages() {
    use crate::graph::{OptimizerCatalogIndexes, OptimizerCatalogStatistics};
    let key = ("Person".to_string(), "id".to_string());
    let path = (
        "Person".to_string(),
        "KNOWS".to_string(),
        "Person".to_string(),
    );
    let catalog = OptimizerCatalog::new(
        OptimizerCatalogIndexes::new([key.clone()], [], [key.clone()], []),
        OptimizerCatalogStatistics::new(
            [("Person".into(), 1000)],
            [("KNOWS".into(), 999)],
            [],
            [(path.clone(), 999)],
            [],
            [(key.clone(), 1000)],
            [(key, (0..1000).map(hawdb_core::Value::Int).collect())],
        )
        .with_path_source_distinct_counts([(path.clone(), 1)])
        .with_path_target_distinct_counts([(path, 999)]),
    );
    for (cursor, reverse) in [(1, false), (990, true), (1000, true)] {
        let plan=logical(&format!("MATCH (a:Person {{id:0}})-[:KNOWS]-(b:Person) WHERE b.id > {cursor} RETURN b.id AS x ORDER BY x LIMIT 10"));
        let (physical, trace) = CascadesOptimizer::default().optimize_with_catalog(&plan, &catalog);
        let explain = physical.explain(0);
        assert_eq!(
            explain.contains("AdjacencyExpandExec source=b:Person"),
            reverse,
            "{explain} {trace:?}"
        );
        if reverse {
            assert!(explain.contains("Range"), "{explain}");
        }
    }
}
