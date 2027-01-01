// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

use super::*;
use std::collections::BTreeMap;

#[test]
fn sql_template_cache_obeys_startup_capacity_and_admits_new_queries() {
    use crate::{Database, DatabaseConfig};
    assert_eq!(DatabaseConfig::default().max_plan_cache_entries, Some(1024));
    for capacity in [0, 2, 128] {
        let mut db = Database::new_with_config(
            DatabaseConfig::default().with_max_plan_cache_entries(capacity),
        );
        db.query_sql("CREATE TABLE probe (id BIGINT PRIMARY KEY)")
            .unwrap();
        for i in 0..capacity {
            let query = format!("SELECT id AS col{i} FROM probe");
            db.query_sql(&query).unwrap();
            db.query_sql(&query).unwrap();
        }
        let query = "SELECT id AS newcomer FROM probe";
        db.query_sql(query).unwrap();
        let before = db.relational_plan_template_cache_stats().unwrap();
        db.query_sql(query).unwrap();
        let after = db.relational_plan_template_cache_stats().unwrap();
        assert_eq!(after.max_entries, Some(capacity));
        assert_eq!(after.entries, capacity);
        assert_eq!(after.hits - before.hits, u64::from(capacity != 0));
    }
}

#[test]
fn mcv_cache_classes_share_equal_frequency_points_and_preserve_generic_shapes() {
    let mut catalog = Catalog::default();
    let label = catalog.get_or_create_label("Memory");
    catalog.get_or_create_property_index(label, "space_id");
    let histogram = hawdb_core::CompressedHistogram::from_sample(
        201,
        201,
        0,
        0,
        std::iter::repeat_n(Value::String("hot".into()), 190)
            .chain(std::iter::repeat_n(Value::String("cold".into()), 5))
            .chain(std::iter::repeat_n(Value::String("other".into()), 5))
            .chain(std::iter::once(Value::String("tiny".into())))
            .collect(),
    )
    .unwrap();
    let statistics = hawdb_core::GraphStatistics {
        property_distributions: BTreeMap::from([((label, "space_id".into()), histogram)]),
        ..Default::default()
    };
    let classes = |query: &str, value: &str| {
        let statement = cypher::parse(query).unwrap();
        let parameters = BTreeMap::from([("space".into(), Value::String(value.into()))]);
        let plan = parameterize_logical_plan(&statement, &parameters).unwrap();
        let values = parameter_statistics_values(&plan, &parameters).unwrap();
        indexed_equality_statistics_parameters(plan.logical(), &catalog, &statistics, &values)
            .classes
    };
    let equality = "MATCH (m:Memory) WHERE m.space_id = $space RETURN m.id AS id";
    assert_eq!(classes(equality, "cold"), classes(equality, "other"));
    assert!(matches!(
        classes(equality, "cold").values().next(),
        Some(StatisticsParameterValue::McvFrequency(5))
    ));
    assert_ne!(classes(equality, "hot"), classes(equality, "cold"));
    assert_ne!(classes(equality, "absent"), classes(equality, "cold"));
    assert_eq!(classes(equality, "tiny"), classes(equality, "absent"));
    let range = "MATCH (m:Memory) WHERE m.space_id >= $space RETURN m.id AS id";
    assert!(classes(range, "cold").is_empty());
    assert!(classes(range, "other").is_empty());
}

fn binding_parameters(length: usize, nullable: bool) -> BTreeMap<String, Value> {
    BTreeMap::from([(
        "ids".into(),
        Value::List(
            (0..length)
                .map(|index| {
                    if nullable && index == 0 {
                        Value::Null
                    } else {
                        Value::String(index.to_string())
                    }
                })
                .collect(),
        ),
    )])
}

#[test]
fn default_binding_byte_cap_bounds_five_case_mem_templates() {
    let budget = DatabaseConfig::default().max_parameter_binding_cache_bytes;
    assert_eq!(budget, 16 * 1024 * 1024);
    let mut query = "MATCH (n:Item) WHERE n.id IN $ids RETURN n.id AS id".to_owned();
    let mut parameters = binding_parameters(512, false);
    for field in 0..5 {
        query.push_str(", CASE n.id");
        for index in 0..512 {
            query.push_str(&format!(" WHEN $id_{index} THEN $score_{field}_{index}"));
            parameters.insert(format!("id_{index}"), Value::String(index.to_string()));
            parameters.insert(format!("score_{field}_{index}"), Value::Float(0.5));
        }
        query.push_str(&format!(" ELSE null END AS score_{field}"));
    }
    query.push_str(" ORDER BY score_0");
    let statement = cypher::parse(&query).unwrap();
    let shared = SharedState::new(OptimizerPlanningCache::default());
    for length in 512..520 {
        parameters.insert(
            "ids".into(),
            binding_parameters(length, false).remove("ids").unwrap(),
        );
        let (plan, hit) = OptimizerPlanningCache::parameterized(
            &shared,
            &query,
            &statement,
            &parameters,
            Some(128),
            budget,
        )
        .unwrap();
        assert!(!hit);
        assert_eq!(
            plan,
            parameterize_logical_plan(&statement, &parameters).unwrap()
        );
        let (reused, hit) = OptimizerPlanningCache::parameterized(
            &shared,
            &query,
            &statement,
            &parameters,
            Some(128),
            budget,
        )
        .unwrap();
        assert!(
            length != 512 || hit,
            "the default must admit a representative 512-candidate template: length={length}, charge={:?}",
            ParameterBindingTemplate::new(&plan, &parameters).and_then(|template| template.retained_heap_bytes())
        );
        assert_eq!(plan, reused);
        let state = shared.borrow();
        let cache = state.parameter_bindings.as_ref().unwrap();
        assert!(cache.charged_bytes().unwrap() <= budget);
    }
    let state = shared.borrow();
    let cache = state.parameter_bindings.as_ref().unwrap();
    assert!(cache.stats().entries < 8);
    assert!(cache.stats().evictions > 0);
}

#[test]
fn parameter_binding_cache_bounds_large_shape_bursts_by_bytes() {
    let shared = SharedState::new(OptimizerPlanningCache::default());
    let budget = 1024 * 1024;
    std::thread::scope(|scope| {
        for worker in 0..4 {
            let shared = &shared;
            scope.spawn(move || {
                let query = "MATCH (n:Item) WHERE n.id IN $ids RETURN n.id";
                let statement = cypher::parse(query).unwrap();
                for iteration in 0..12 {
                    let parameters = binding_parameters(512 + worker * 12 + iteration, false);
                    let (plan, _) = OptimizerPlanningCache::parameterized(
                        shared,
                        query,
                        &statement,
                        &parameters,
                        Some(128),
                        budget,
                    )
                    .unwrap();
                    assert_eq!(
                        plan,
                        parameterize_logical_plan(&statement, &parameters).unwrap()
                    );
                    let state = shared.borrow();
                    let cache = state.parameter_bindings.as_ref().unwrap();
                    assert!(cache.charged_bytes().unwrap() <= budget);
                }
            });
        }
    });
    let state = shared.borrow();
    let cache = state.parameter_bindings.as_ref().unwrap();
    assert!(cache.stats().admissions >= 48);
    assert!(cache.stats().evictions > 0);
    assert!(cache.stats().entries < 48);
    assert!(cache.charged_bytes().unwrap() <= budget);
}

#[test]
fn parameter_binding_cache_zero_and_tiny_byte_caps_decline_admission() {
    let query = "MATCH (n:Item) WHERE n.id IN $ids RETURN n.id";
    let statement = cypher::parse(query).unwrap();
    let parameters = binding_parameters(512, false);
    let shared = SharedState::new(OptimizerPlanningCache::default());
    for budget in [0, 1, 1024] {
        for _ in 0..2 {
            let (plan, hit) = OptimizerPlanningCache::parameterized(
                &shared,
                query,
                &statement,
                &parameters,
                Some(128),
                budget,
            )
            .unwrap();
            assert!(!hit);
            assert_eq!(
                plan,
                parameterize_logical_plan(&statement, &parameters).unwrap()
            );
            let state = shared.borrow();
            let cache = state.parameter_bindings.as_ref().unwrap();
            assert_eq!(cache.stats().entries, 0);
            assert_eq!(cache.charged_bytes(), Some(0));
        }
    }
}

#[test]
fn parameter_binding_cache_retains_alternating_lengths_and_null_masks() {
    let query = "MATCH (n:Item) WHERE n.id IN $ids RETURN n.id";
    let statement = cypher::parse(query).unwrap();
    let shared = SharedState::new(OptimizerPlanningCache::default());
    for iteration in 0..24 {
        for (length, nullable) in [(20, false), (17, false), (20, true)] {
            let parameters = binding_parameters(length, nullable);
            let (plan, hit) = OptimizerPlanningCache::parameterized(
                &shared,
                query,
                &statement,
                &parameters,
                Some(3),
                DatabaseConfig::default().max_parameter_binding_cache_bytes,
            )
            .unwrap();
            assert_eq!(hit, iteration != 0);
            assert_eq!(
                plan,
                parameterize_logical_plan(&statement, &parameters).unwrap()
            );
        }
    }
    let stats = shared.borrow().parameter_bindings.as_ref().unwrap().stats();
    assert_eq!(stats.entries, 3);
    assert_eq!(stats.hits, 69);
    assert_eq!(stats.misses, 3);
    assert_eq!(stats.evictions, 0);
}

#[test]
fn parameter_binding_cache_evicts_shapes_under_concurrent_churn() {
    let shared = SharedState::new(OptimizerPlanningCache::default());
    std::thread::scope(|scope| {
        for worker in 0..4 {
            let shared = &shared;
            scope.spawn(move || {
                let query = "MATCH (n:Item) WHERE n.id IN $ids RETURN n.id";
                let statement = cypher::parse(query).unwrap();
                for iteration in 0..48 {
                    let parameters =
                        binding_parameters(1 + (iteration + worker * 7) % 24, iteration % 2 == 0);
                    let (plan, _) = OptimizerPlanningCache::parameterized(
                        shared,
                        query,
                        &statement,
                        &parameters,
                        Some(8),
                        DatabaseConfig::default().max_parameter_binding_cache_bytes,
                    )
                    .unwrap();
                    assert_eq!(
                        plan,
                        parameterize_logical_plan(&statement, &parameters).unwrap()
                    );
                    assert!(
                        shared
                            .borrow()
                            .parameter_bindings
                            .as_ref()
                            .unwrap()
                            .stats()
                            .entries
                            <= 8
                    );
                }
            });
        }
    });
    let stats = shared.borrow().parameter_bindings.as_ref().unwrap().stats();
    assert_eq!(stats.entries, 8);
    assert!(stats.evictions > 0);
    // An evicted shape must be rebuilt correctly, even if LFU declines
    // to retain a new cold shape among frequently used incumbents.
    let query = "MATCH (n:Item) WHERE n.id IN $ids RETURN n.id";
    let statement = cypher::parse(query).unwrap();
    let parameters = binding_parameters(512, false);
    let (plan, hit) = OptimizerPlanningCache::parameterized(
        &shared,
        query,
        &statement,
        &parameters,
        Some(8),
        DatabaseConfig::default().max_parameter_binding_cache_bytes,
    )
    .unwrap();
    assert!(!hit);
    assert_eq!(
        plan,
        parameterize_logical_plan(&statement, &parameters).unwrap()
    );
    let (repeated, _) = OptimizerPlanningCache::parameterized(
        &shared,
        query,
        &statement,
        &parameters,
        Some(8),
        DatabaseConfig::default().max_parameter_binding_cache_bytes,
    )
    .unwrap();
    assert_eq!(plan, repeated);
    assert_eq!(
        shared
            .borrow()
            .parameter_bindings
            .as_ref()
            .unwrap()
            .stats()
            .entries,
        8
    );
}

#[test]
fn plan_cache_rejects_volatile_values_in_read_expressions() {
    for query in [
        "MATCH (n:Item) RETURN [CURRENT_TIMESTAMP()] AS values",
        "MATCH (n:Item) RETURN CASE WHEN true THEN timestamp(CURRENT_TIMESTAMP()) ELSE 0 END AS now",
        "MATCH (n:Item) RETURN coalesce(NULL, CASE WHEN true THEN CURRENT_TIMESTAMP() ELSE 0 END) AS now",
        "MATCH (n:Item {id: CURRENT_TIMESTAMP()}) RETURN n.id",
        "MATCH (n:Item) WHERE n.id = CURRENT_TIMESTAMP() RETURN n.id",
        "MATCH (n:Item) WHERE n.id IN [CURRENT_TIMESTAMP()] RETURN n.id",
        "MATCH (n:Item)-[:LINK {at: CURRENT_TIMESTAMP()}]->(m:Item) RETURN n.id",
        "MATCH (n:Item) RETURN n.id AS id ORDER BY CASE WHEN true THEN CURRENT_TIMESTAMP() ELSE 0 END",
        "MATCH (n:Item) WITH CASE WHEN true THEN CURRENT_TIMESTAMP() ELSE 0 END AS now RETURN now",
        "MATCH (n:Item) RETURN n.id LIMIT CURRENT_TIMESTAMP()",
        "CALL page_rank('g', maxIterations := CURRENT_TIMESTAMP()) RETURN node, rank",
    ] {
        let statement = cypher::parse(query).unwrap_or_else(|error| panic!("{query}: {error}"));
        assert!(!statement_uses_plan_cache(&statement), "{query}");
    }
    for query in [
        "MATCH (n:Item) RETURN CASE WHEN true THEN timestamp($now) ELSE 0 END AS now",
        "MATCH (n:Item) RETURN 'CURRENT_TIMESTAMP()' AS value",
        "MATCH (n:Item) WHERE n.id = timestamp($now) RETURN n.id",
    ] {
        let statement = cypher::parse(query).unwrap_or_else(|error| panic!("{query}: {error}"));
        assert!(statement_uses_plan_cache(&statement), "{query}");
    }
}

#[test]
fn point_statistics_borrow_plan_names_and_keep_owned_cache_identity() {
    let mut db = crate::Database::new();
    for statement in [
        "CREATE INDEX ON :Item(id)",
        "CREATE INDEX ON :Item(other_id)",
        "CREATE INDEX ON :Other(id)",
        "CREATE (:Item {id: 1, other_id: 1})",
        "CREATE (:Other {id: 1})",
    ] {
        db.query(statement).unwrap();
    }
    let runtime = db.runtime.get().unwrap();
    let context = PlanCacheContext {
        catalog: &runtime.catalog,
        store: &runtime.store,
        optimizer: &runtime.optimizer,
        config: &db.config,
        cache: &runtime.plan_cache,
        planning_cache: &runtime.optimizer_planning_cache,
        access_control: None,
        optimizer_search: OptimizerSearchDirective::Auto,
        scoring: None,
    };
    let parameters = BTreeMap::from([("id".into(), Value::Int(1))]);
    let keys = [
        "MATCH (n:Item) WHERE n.id = $id RETURN n.id",
        "MATCH (n:Item) WHERE n.other_id = $id RETURN n.id",
        "MATCH (n:Other) WHERE n.id = $id RETURN n.id",
    ]
    .map(|query| {
        let statement = cypher::parse(query).unwrap();
        let plan = parameterize_logical_plan(statement_body(&statement), &parameters).unwrap();
        let point = point_statistics(&context, plan.logical(), &parameters, plan.slot_count() > 0)
            .unwrap()
            .unwrap();
        let LogicalPlan::Project { input, .. } = plan.logical() else {
            panic!("expected projection");
        };
        let LogicalPlan::Filter {
            predicate: Predicate::PropertyEq { property, .. },
            input,
        } = input.as_ref()
        else {
            panic!("expected property equality");
        };
        let LogicalPlan::NodeScan { label, .. } = input.as_ref() else {
            panic!("expected node scan");
        };
        assert_eq!(point.label.as_ptr(), label.as_ptr());
        assert_eq!(point.property.as_ptr(), property.as_ptr());
        PointStatisticsKey::from(&point)
    });
    // Each plan has been dropped, while its independently owned identity
    // still distinguishes names with identical cardinality and cost class.
    assert_eq!(keys[0].label, "Item");
    assert_eq!(keys[0].property, "id");
    assert_eq!(keys[1].property, "other_id");
    assert_eq!(keys[2].label, "Other");
    for key in &keys {
        assert_eq!(key.matched_rows, 1);
        assert_eq!(key.index_seek_is_cheaper, keys[0].index_seek_is_cheaper);
    }
    assert_ne!(keys[0], keys[1]);
    assert_ne!(keys[0], keys[2]);
}

#[test]
fn point_statistics_avoid_full_publication_for_a_cold_indexed_read() {
    let mut db = crate::Database::new();
    for statement in [
        "CREATE NODE TABLE Item",
        "CREATE PROPERTY ON NODE TABLE Item(id) TYPE INT",
        "CREATE PROPERTY ON NODE TABLE Item(score) TYPE INT",
        "CREATE INDEX ON :Item(id)",
    ] {
        db.query(statement).unwrap();
    }
    for id in 0..32 {
        db.query_with_params(
            "CREATE (:Item {id: $id, score: $score})",
            &BTreeMap::from([
                ("id".into(), Value::Int(id)),
                ("score".into(), Value::Int(id * 3)),
            ]),
        )
        .unwrap();
    }
    // DDL may have left an earlier statistics publication. Model a cold
    // planning cache independently of those schema statements.
    db.runtime
        .get()
        .unwrap()
        .optimizer_planning_cache
        .borrow_mut()
        .invalidate();
    let generation = db
        .runtime
        .get()
        .unwrap()
        .optimizer_planning_cache
        .borrow()
        .statistics_generation;
    let query = "MATCH (n:Item) WHERE n.id = $id RETURN n.id AS id, n.score AS score";
    let statement = cypher::parse(query).unwrap();
    let mut planned = db
        .optimized_query_plan_with_access_control_and_trace_mode(
            query,
            &statement,
            &BTreeMap::from([("id".into(), Value::Int(5))]),
            None,
            PlanTraceMode::Template,
        )
        .unwrap();
    let planned_trace = planned.materialize_trace();
    assert!(
        planned_trace
            .decisions
            .iter()
            .any(|decision| decision.contains("bounded indexed equality")),
        "{:?}",
        planned_trace.decisions
    );
    let output = db
        .query_with_params(query, &BTreeMap::from([("id".into(), Value::Int(5))]))
        .unwrap();
    assert_eq!(output.rows.len(), 1);
    assert_eq!(output.rows[0].get("id"), Some(&Value::Int(5)));
    assert_eq!(output.rows[0].get("score"), Some(&Value::Int(15)));
    let runtime = db.runtime.get().unwrap();
    let planning = runtime.optimizer_planning_cache.borrow();
    assert!(planning.statistics.is_none());
    assert_eq!(planning.statistics_generation, generation);
}

#[test]
fn point_statistics_rebind_cardinality_without_publishing_and_preserve_snapshots() {
    let mut db = crate::Database::new();
    db.query("CREATE (:Item {id: 0, score: 0})").unwrap();
    db.query("CREATE INDEX ON :Item(id)").unwrap();
    for id in 1..32 {
        db.query(&format!("CREATE (:Item {{id: {id}, score: {id}}})"))
            .unwrap();
    }
    let before = db
        .runtime
        .get()
        .unwrap()
        .optimizer_planning_cache
        .borrow()
        .statistics
        .clone();
    let generation = db
        .runtime
        .get()
        .unwrap()
        .optimizer_planning_cache
        .borrow()
        .statistics_generation;
    let query = "MATCH (n:Item) WHERE n.id = $id RETURN n.score AS score";
    let parameters = |id| BTreeMap::from([("id".into(), Value::Int(id))]);
    assert_eq!(
        db.query_with_params(query, &parameters(0)).unwrap().rows[0]["score"],
        Value::Int(0)
    );
    let cache = db.plan_cache_stats().unwrap();
    assert_eq!(
        db.query_with_params(query, &parameters(1)).unwrap().rows[0]["score"],
        Value::Int(1)
    );
    assert_eq!(db.plan_cache_stats().unwrap().hits, cache.hits + 1);
    assert!(db
        .query_with_params(query, &parameters(99))
        .unwrap()
        .rows
        .is_empty());
    let mut snapshot = db.begin_read_transaction().unwrap();
    db.query("CREATE (:Item {id: 0, score: 100})").unwrap();
    let cache = db.plan_cache_stats().unwrap();
    assert_eq!(
        db.query_with_params(query, &parameters(0))
            .unwrap()
            .rows
            .len(),
        2
    );
    assert_eq!(db.plan_cache_stats().unwrap().misses, cache.misses + 1);
    assert_eq!(
        snapshot
            .query_with_params(query, &parameters(0))
            .unwrap()
            .rows
            .len(),
        1
    );
    db.query("CREATE (:Item {id: 99, score: 99})").unwrap();
    let cache = db.plan_cache_stats().unwrap();
    assert_eq!(
        db.query_with_params(query, &parameters(99))
            .unwrap()
            .rows
            .len(),
        1
    );
    assert_eq!(db.plan_cache_stats().unwrap().hits, cache.hits + 1);
    let runtime = db.runtime.get().unwrap();
    let planning = runtime.optimizer_planning_cache.borrow();
    match (&before, &planning.statistics) {
        (Some(before), Some(after)) => assert!(Arc::ptr_eq(before, after)),
        (None, None) => {}
        _ => panic!("point reads changed the full statistics publication"),
    }
    assert_eq!(planning.statistics_generation, generation);
}

#[test]
fn point_statistics_replan_at_the_duplicate_equality_cost_boundary() {
    let mut db = crate::Database::new();
    db.query("CREATE (:Item {id: 1})").unwrap();
    db.query("CREATE INDEX ON :Item(id)").unwrap();
    for _ in 0..8 {
        db.query("CREATE (:Item {id: 0})").unwrap();
    }
    let query = "MATCH (n:Item) WHERE n.id = $id RETURN n.id AS id";
    let statement = cypher::parse(query).unwrap();
    let parameters = BTreeMap::from([("id".into(), Value::Int(0))]);
    let plan = |db: &crate::Database| {
        db.optimized_query_plan_with_access_control_and_trace_mode(
            query,
            &statement,
            &parameters,
            None,
            PlanTraceMode::Template,
        )
        .unwrap()
    };
    let initial = plan(&db);
    assert!(initial
        .physical_plan
        .explain(0)
        .contains("access=SeqNodeScan"));
    for id in 2..32 {
        db.query(&format!("CREATE (:Item {{id: {id}}})")).unwrap();
    }
    let grown = plan(&db);
    assert_eq!(grown.plan_cache_lookup, PlanCacheLookup::Miss);
    assert!(grown
        .physical_plan
        .explain(0)
        .contains("access=IndexNodeSeek"));
    assert_eq!(
        db.query_with_params(query, &parameters).unwrap().rows.len(),
        8
    );
}

#[test]
fn point_statistics_dense_complex_and_bound_reads_keep_full_statistics() {
    for (query, parameters) in [
        (
            "MATCH (n:Item) WHERE n.id = $id RETURN n.id AS id",
            BTreeMap::from([("id".into(), Value::Int(0))]),
        ),
        (
            "MATCH (n:Item) WHERE n.id = $id RETURN count(n) AS count",
            BTreeMap::from([("id".into(), Value::Int(1))]),
        ),
        (
            "MATCH (n:Item) WHERE n.id = $id RETURN n.id AS id",
            BTreeMap::from([("id".into(), Value::Null)]),
        ),
    ] {
        let mut db = crate::Database::new();
        db.query("CREATE (:Item {id: 1})").unwrap();
        db.query("CREATE INDEX ON :Item(id)").unwrap();
        for _ in 0..9 {
            db.query("CREATE (:Item {id: 0})").unwrap();
        }
        db.runtime
            .get()
            .unwrap()
            .optimizer_planning_cache
            .borrow_mut()
            .invalidate();
        let output = db.query_with_params(query, &parameters).unwrap();
        if parameters.get("id") == Some(&Value::Int(0)) {
            assert_eq!(output.rows.len(), 9);
        }
        assert!(db
            .runtime
            .get()
            .unwrap()
            .optimizer_planning_cache
            .borrow()
            .statistics
            .is_some());
    }
    let mut db = crate::Database::new();
    db.query("CREATE (:Item {id: 1})").unwrap();
    db.query("CREATE INDEX ON :Item(id)").unwrap();
    db.runtime
        .get()
        .unwrap()
        .optimizer_planning_cache
        .borrow_mut()
        .invalidate();
    let query = "MATCH (n:Item) WHERE n.id = $id RETURN n AS node";
    assert!(db.query_with_params(query, &BTreeMap::new()).is_err());
    assert!(db
        .runtime
        .get()
        .unwrap()
        .optimizer_planning_cache
        .borrow()
        .statistics
        .is_none());
    let parameters = BTreeMap::from([("id".into(), Value::Int(1))]);
    assert_eq!(
        db.query_with_params(query, &parameters).unwrap().rows.len(),
        1
    );
    assert!(db
        .runtime
        .get()
        .unwrap()
        .optimizer_planning_cache
        .borrow()
        .statistics
        .is_none());
    db.explain_query_with_params(query, &parameters).unwrap();
    assert!(db
        .runtime
        .get()
        .unwrap()
        .optimizer_planning_cache
        .borrow()
        .statistics
        .is_some());
}

#[test]
fn diagnostic_statistics_preserve_query_local_point_cache() {
    for analyze in [false, true] {
        let mut db = crate::Database::new();
        db.query("CREATE INDEX ON :Item(id)").unwrap();
        let parameters = |id| {
            BTreeMap::from([
                ("id".into(), Value::Int(id)),
                ("score".into(), Value::Int(id * 3)),
            ])
        };
        for id in 0..100 {
            db.query_with_params("CREATE (:Item {id: $id, score: $score})", &parameters(id))
                .unwrap();
        }
        db.runtime
            .get()
            .unwrap()
            .optimizer_planning_cache
            .borrow_mut()
            .invalidate();
        let query = "MATCH (n:Item) WHERE n.id = $id RETURN n.id AS id, n.score AS score";
        let reads = |db: &mut crate::Database, unused_score_bias: i64| {
            let before = db.plan_cache_stats().unwrap();
            for id in 0..100 {
                // Vary the unused binding independently of canonical row values.
                let mut bindings = parameters(id);
                bindings.insert("score".into(), Value::Int(id * 3 + unused_score_bias));
                let output = db.query_with_params(query, &bindings).unwrap();
                assert_eq!(output.rows.len(), 1);
                assert_eq!(output.rows[0].get("id"), Some(&Value::Int(id)));
                assert_eq!(output.rows[0].get("score"), Some(&Value::Int(id * 3)));
            }
            let after = db.plan_cache_stats().unwrap();
            (after.hits - before.hits, after.misses - before.misses)
        };
        assert_eq!(reads(&mut db, 0), (99, 1));
        assert_eq!(reads(&mut db, 0), (100, 0));
        let generation = db
            .runtime
            .get()
            .unwrap()
            .optimizer_planning_cache
            .borrow()
            .statistics_generation;
        if analyze {
            let output = db
                .explain_analyze_query_with_params(query, &parameters(0))
                .unwrap();
            assert_eq!(output.output.rows.len(), 1);
        } else {
            db.explain_query_with_params(query, &parameters(0)).unwrap();
        }
        assert!(
            db.runtime
                .get()
                .unwrap()
                .optimizer_planning_cache
                .borrow()
                .statistics_generation
                > generation,
            "the diagnostic must publish a new advanced-statistics snapshot"
        );
        assert_eq!(reads(&mut db, 1_000), (100, 0));
        assert_eq!(reads(&mut db, 2_000), (100, 0));
    }
}

#[test]
fn graph_dependent_cache_still_tracks_statistics_publication() {
    let mut db = crate::Database::new();
    for id in 0..10 {
        db.query(&format!("CREATE (:Item {{id: {id}, score: {id}}})"))
            .unwrap();
    }
    let query = "MATCH (n:Item) WHERE n.score > $minimum RETURN n.id AS id";
    let parameters = BTreeMap::from([("minimum".into(), Value::Int(0))]);
    assert_eq!(
        db.query_with_params(query, &parameters).unwrap().rows.len(),
        9
    );
    let warm = db.plan_cache_stats().unwrap();
    db.query("CREATE (:Item {id: 10, score: 10})").unwrap();
    assert_eq!(
        db.query_with_params(query, &parameters).unwrap().rows.len(),
        10
    );
    assert_eq!(db.plan_cache_stats().unwrap().hits, warm.hits + 1);
    let generation = db
        .runtime
        .get()
        .unwrap()
        .optimizer_planning_cache
        .borrow()
        .statistics_generation;
    db.explain_query_with_params(query, &parameters).unwrap();
    assert!(
        db.runtime
            .get()
            .unwrap()
            .optimizer_planning_cache
            .borrow()
            .statistics_generation
            > generation
    );
    let before = db.plan_cache_stats().unwrap();
    assert_eq!(
        db.query_with_params(query, &parameters).unwrap().rows.len(),
        10
    );
    let replanned = db.plan_cache_stats().unwrap();
    assert_eq!(replanned.misses, before.misses + 1);
    db.query_with_params(query, &parameters).unwrap();
    assert_eq!(db.plan_cache_stats().unwrap().hits, replanned.hits + 1);
}

#[test]
fn point_plan_cache_tracks_the_small_label_index_boundary() {
    let mut db = crate::Database::new();
    for statement in [
        "CREATE NODE TABLE Item",
        "CREATE PROPERTY ON NODE TABLE Item(id) TYPE INT",
        "CREATE PROPERTY ON NODE TABLE Item(score) TYPE INT",
        "CREATE INDEX ON :Item(id)",
    ] {
        db.query(statement).unwrap();
    }
    let insert = |db: &mut crate::Database, id: i64| {
        db.query_with_params(
            "CREATE (:Item {id: $id, score: $score})",
            &BTreeMap::from([
                ("id".into(), Value::Int(id)),
                ("score".into(), Value::Int(id * 3)),
            ]),
        )
        .unwrap();
    };
    for id in 0..4 {
        insert(&mut db, id);
    }
    let query = "MATCH (n:Item) WHERE n.id = $id RETURN n.id AS id, n.score AS score";
    let statement = cypher::parse(query).unwrap();
    let parameters = BTreeMap::from([("id".into(), Value::Int(0))]);
    let plan = |db: &crate::Database| {
        db.optimized_query_plan_with_access_control_and_trace_mode(
            query,
            &statement,
            &parameters,
            None,
            PlanTraceMode::Template,
        )
        .unwrap()
    };
    let initial = plan(&db);
    assert_eq!(initial.plan_cache_lookup, PlanCacheLookup::Miss);
    assert!(initial
        .physical_plan
        .explain(0)
        .contains("access=SeqNodeScan"));
    let generation = db
        .runtime
        .get()
        .unwrap()
        .optimizer_planning_cache
        .borrow()
        .statistics_generation;
    let (snapshot_catalog, snapshot_store) = {
        let runtime = db.runtime.get().unwrap();
        (runtime.catalog.clone(), runtime.store.snapshot())
    };
    for id in 4..8 {
        insert(&mut db, id);
    }
    assert_eq!(plan(&db).plan_cache_lookup, PlanCacheLookup::Hit);
    insert(&mut db, 8);
    assert_eq!(
        db.runtime
            .get()
            .unwrap()
            .optimizer_planning_cache
            .borrow()
            .statistics_generation,
        generation,
        "CREATE must not publish statistics even at the access-cost boundary"
    );
    let grown = plan(&db);
    assert_eq!(grown.plan_cache_lookup, PlanCacheLookup::Miss);
    assert!(grown
        .physical_plan
        .explain(0)
        .contains("access=IndexNodeSeek"));
    assert_eq!(
        node_index_size_classes(&snapshot_catalog, &snapshot_store),
        vec![(snapshot_catalog.label_id("Item").unwrap(), false)],
        "the old read view must not use live-head counts"
    );
    let grown_generation = db
        .runtime
        .get()
        .unwrap()
        .optimizer_planning_cache
        .borrow()
        .statistics_generation;
    insert(&mut db, 9);
    assert_eq!(plan(&db).plan_cache_lookup, PlanCacheLookup::Hit);
    assert_eq!(
        db.runtime
            .get()
            .unwrap()
            .optimizer_planning_cache
            .borrow()
            .statistics_generation,
        grown_generation
    );
    let output = db.query_with_params(query, &parameters).unwrap();
    assert_eq!(output.rows.len(), 1);
    assert_eq!(output.rows[0].get("id"), Some(&Value::Int(0)));
    assert_eq!(output.rows[0].get("score"), Some(&Value::Int(0)));
    db.query("MATCH (n:Item) WHERE n.id >= 8 DELETE n").unwrap();
    let shrunk = plan(&db);
    // Returning to the small-label class reuses its original scan plan.
    assert_eq!(shrunk.plan_cache_lookup, PlanCacheLookup::Hit);
    assert_eq!(shrunk.optimizer_environment, initial.optimizer_environment);
    assert_eq!(
        shrunk.physical_plan.fingerprint(),
        initial.physical_plan.fingerprint()
    );
    assert!(shrunk
        .physical_plan
        .explain(0)
        .contains("access=SeqNodeScan"));
    let shrunk_output = db.query_with_params(query, &parameters).unwrap();
    assert_eq!(shrunk_output.rows, output.rows);
}

#[test]
fn point_plan_cache_keeps_unindexed_label_growth_reusable() {
    let mut db = crate::Database::new();
    db.query("CREATE NODE TABLE Item").unwrap();
    db.query("CREATE PROPERTY ON NODE TABLE Item(id) TYPE INT")
        .unwrap();
    for id in 0..4 {
        db.query(&format!("CREATE (:Item {{id: {id}}})")).unwrap();
    }
    let query = "MATCH (n:Item) WHERE n.id = $id RETURN n.id AS id";
    let parameters = BTreeMap::from([("id".into(), Value::Int(0))]);
    db.query_with_params(query, &parameters).unwrap();
    for id in 4..10 {
        db.query(&format!("CREATE (:Item {{id: {id}}})")).unwrap();
    }
    let before = db.plan_cache_stats().unwrap();
    let output = db.query_with_params(query, &parameters).unwrap();
    let after = db.plan_cache_stats().unwrap();
    assert_eq!(after.hits - before.hits, 1);
    assert_eq!(after.misses, before.misses);
    assert_eq!(output.rows.len(), 1);
    assert_eq!(output.rows[0].get("id"), Some(&Value::Int(0)));
}

#[cfg(feature = "graph-analytics")]
#[test]
fn graph_algorithm_leaf_does_not_publish_unrelated_statistics() {
    let path = unique_test_dir("algorithm_leaf_statistics");
    {
        let mut db = crate::Database::open(&path).unwrap();
        db.query("CREATE (:Memory {id: 1})-[:LINK]->(:Memory {id: 2})")
            .unwrap();
        db.query("CALL project_graph('graph', ['Memory'], ['LINK'])")
            .unwrap();
        db.checkpoint().unwrap();
    }
    let db = crate::Database::open(&path).unwrap();
    let mut reader = db.begin_read_transaction().unwrap();
    let epoch = reader.commit_epoch();
    let query = "CALL page_rank('graph', maxIterations := 3) RETURN node, pagerank_score";
    let expected = reader.query(query).unwrap().rows.into_rows();
    assert_eq!(expected.len(), 2);
    let before = reader.plan_cache_stats();
    let mut rows = Vec::new();
    let report = reader
        .query_streaming(
            query,
            crate::QueryStreamOptions {
                max_rows: Some(4),
                max_payload_bytes: Some(4096),
            },
            |row| {
                rows.push(row);
                Ok(())
            },
        )
        .unwrap();
    assert_eq!(rows, expected);
    assert_eq!(report.output_rows, 2);
    let after = reader.plan_cache_stats();
    assert_eq!(after.hits, before.hits + 1);
    assert_eq!(after.misses, before.misses);
    let explained = reader.explain_query(query).unwrap();
    assert_eq!(reader.plan_cache_stats().hits, after.hits + 1);
    assert!(matches!(
        explained.physical_plan,
        PhysicalPlan::GraphAlgorithm { .. }
    ));
    assert!(explained
        .trace
        .decisions
        .iter()
        .any(|decision| decision.contains("leaf GraphAlgorithm")
            && decision.contains("advanced statistics not requested")));
    {
        let runtime = db.runtime.get().unwrap();
        let cache = runtime.optimizer_planning_cache.borrow();
        assert!(cache.statistics.is_none());
        assert!(cache.statistics_source_graph_commit_epoch.is_none());
        assert_eq!(cache.statistics_generation, 0);
    }
    let ordinary = reader
        .query("MATCH (n:Memory) RETURN n.id AS id ORDER BY id")
        .unwrap();
    assert_eq!(ordinary.rows.len(), 2);
    {
        let runtime = db.runtime.get().unwrap();
        let cache = runtime.optimizer_planning_cache.borrow();
        assert!(cache.statistics.is_some());
        assert_eq!(cache.statistics_source_graph_commit_epoch, Some(epoch));
    }
    assert_eq!(reader.commit_epoch(), epoch);
    drop(reader);
    drop(db);
    std::fs::remove_dir_all(path).unwrap();
}

#[test]
fn creation_planning_does_not_publish_advanced_statistics() {
    let mut db = crate::Database::new();
    db.query_with_params(
        "CREATE (:Item {score: $score})",
        &BTreeMap::from([("score".into(), Value::Int(1))]),
    )
    .unwrap();
    db.query_with_params(
        "UNWIND $rows AS row CREATE (:Item {score: row.score})",
        &BTreeMap::from([(
            "rows".into(),
            Value::List(vec![
                Value::Map(BTreeMap::from([("score".into(), Value::Int(2))])),
                Value::Map(BTreeMap::from([("score".into(), Value::Int(3))])),
            ]),
        )]),
    )
    .unwrap();
    db.query_with_params(
        "UNWIND $rows AS row CREATE (:Item {score: row.score})",
        &BTreeMap::from([("rows".into(), Value::List(Vec::new()))]),
    )
    .unwrap();
    {
        let runtime = db.runtime.get().unwrap();
        let cache = runtime.optimizer_planning_cache.borrow();
        assert!(cache.statistics.is_none());
        assert!(cache.statistics_source_graph_commit_epoch.is_none());
        assert_eq!(cache.statistics_generation, 0);
    }
    let output = db.query("MATCH (n:Item) RETURN n.score AS score").unwrap();
    assert_eq!(output.rows.len(), 3);
    let (published_epoch, generation) = {
        let runtime = db.runtime.get().unwrap();
        let cache = runtime.optimizer_planning_cache.borrow();
        assert!(cache.statistics.is_some());
        assert_eq!(
            cache.statistics_source_graph_commit_epoch,
            Some(runtime.store.commit_epoch())
        );
        (
            cache.statistics_source_graph_commit_epoch,
            cache.statistics_generation,
        )
    };
    db.query("CREATE (:Item {score: 4})").unwrap();
    {
        let runtime = db.runtime.get().unwrap();
        let cache = runtime.optimizer_planning_cache.borrow();
        assert_eq!(cache.statistics_source_graph_commit_epoch, published_epoch);
        assert_eq!(cache.statistics_generation, generation);
    }
    let before_merge = db.commit_epoch().unwrap();
    db.query("MERGE (:Item {score: 4})").unwrap();
    assert_eq!(
        db.runtime
            .get()
            .unwrap()
            .optimizer_planning_cache
            .borrow()
            .statistics_source_graph_commit_epoch,
        Some(before_merge)
    );
}

#[test]
fn creation_planning_preserves_live_schema_and_failed_write_atomicity() {
    let mut db = crate::Database::new();
    db.query("CREATE NODE TABLE Item").unwrap();
    db.query("CREATE PROPERTY ON NODE TABLE Item(score) TYPE INT")
        .unwrap();
    let mut old = db.begin_read_transaction().unwrap();
    let before = db.commit_epoch().unwrap();
    assert!(db
        .query_with_params("CREATE (:Item {score: $score})", &BTreeMap::new())
        .is_err());
    assert!(db
        .query_with_params(
            "CREATE (:Item {score: $score})",
            &BTreeMap::from([("score".into(), Value::String("invalid".into()))]),
        )
        .is_err());
    assert_eq!(db.commit_epoch().unwrap(), before);
    db.query_with_params(
        "CREATE (:Item {score: $score})",
        &BTreeMap::from([("score".into(), Value::Int(9))]),
    )
    .unwrap();
    assert_eq!(
        old.query("MATCH (n:Item) RETURN n.score AS score")
            .unwrap()
            .rows
            .len(),
        0
    );
    assert_eq!(
        db.query("MATCH (n:Item) RETURN n.score AS score")
            .unwrap()
            .rows
            .len(),
        1
    );
}

#[test]
fn creation_planning_preserves_constraints_cancellation_and_wal_replay() {
    let path = unique_test_dir("creation_planning_wal");
    let parameters = |scores: &[i64]| {
        BTreeMap::from([(
            "rows".into(),
            Value::List(
                scores
                    .iter()
                    .map(|score| Value::Map(BTreeMap::from([("score".into(), Value::Int(*score))])))
                    .collect(),
            ),
        )])
    };
    let bulk = "UNWIND $rows AS row CREATE (:Item {score: row.score})";
    {
        let mut db = crate::Database::open(&path).unwrap();
        db.query("CREATE (:Item {score: 1})").unwrap();
        db.query("CREATE CONSTRAINT ON :Item(score) ASSERT UNIQUE")
            .unwrap();
        let before = db.commit_epoch().unwrap();
        let error = db
            .query_with_params(bulk, &parameters(&[2, 1]))
            .unwrap_err();
        assert!(
            error.to_string().contains("unique constraint violation"),
            "{error}"
        );
        assert_eq!(db.commit_epoch().unwrap(), before);
        let context = hawdb_core::RuntimeTaskContext::default();
        context.cancellation().cancel();
        let error = db
            .query_with_params_context(bulk, &parameters(&[4]), &context)
            .unwrap_err();
        assert!(error.to_string().contains("cancelled"), "{error}");
        assert_eq!(db.commit_epoch().unwrap(), before);
        db.query_with_params(bulk, &parameters(&[2, 3])).unwrap();
    }
    {
        let mut db = crate::Database::open(&path).unwrap();
        let output = db
            .query("MATCH (n:Item) RETURN n.score AS score ORDER BY score")
            .unwrap();
        assert_eq!(
            output.rows,
            vec![
                BTreeMap::from([("score".into(), Value::Int(1))]),
                BTreeMap::from([("score".into(), Value::Int(2))]),
                BTreeMap::from([("score".into(), Value::Int(3))]),
            ]
        );
    }
    std::fs::remove_dir_all(path).unwrap();
}

#[test]
fn creation_planning_reports_shape_and_preserves_optimizer_directives() {
    let db = crate::Database::new();
    let query = "CREATE (:Item {score: $score})";
    let parameters = BTreeMap::from([("score".into(), Value::Int(7))]);
    let automatic = db.explain_query_with_params(query, &parameters).unwrap();
    assert!(automatic
        .trace
        .decisions
        .iter()
        .any(|decision| decision.contains("graph-independent CreateNode")));
    for mode in ["memo", "direct_fallback"] {
        let hinted = format!("CYPHER system.optimizer_search = '{mode}' {query}");
        let explained = db.explain_query_with_params(&hinted, &parameters).unwrap();
        assert_eq!(explained.trace.search_mode.as_str(), mode);
        assert_eq!(
            explained.physical_plan.fingerprint(),
            automatic.physical_plan.fingerprint()
        );
        assert_eq!(
            explained.plan_cache_lookup,
            PlanCacheLookup::Bypass(PlanCacheBypassReason::OptimizerDirective)
        );
    }
    let constrained = crate::Database::new_with_config(crate::DatabaseConfig {
        max_optimizer_groups: Some(0),
        ..crate::DatabaseConfig::default()
    });
    let error = constrained
        .explain_query_with_params(
            "CYPHER system.optimizer_search = 'memo' CREATE (:Item {score: $score})",
            &parameters,
        )
        .unwrap_err();
    assert!(error.to_string().contains("max_groups is 0"), "{error}");
}

#[test]
fn pipeline_plan_cache_preserves_legacy_eligibility() {
    for (query, expected) in [
        ("MATCH (n:Item) RETURN n.id", true),
        ("CALL page_rank('g') RETURN node, rank", true),
        ("CALL louvain('g') RETURN node, level, louvain_id", true),
        ("CREATE (:Item {id: 1})", false),
        ("MERGE (:Item {id: 1})", false),
        ("MATCH (n:Item) SET n.id = 2", false),
        ("MATCH (n:Item) DELETE n", false),
        ("MATCH (n:Item) DETACH DELETE n", false),
        ("UNWIND $rows AS row CREATE (:Item {id: row.id})", false),
        (
            "CALL vector_search($embedding, topK := 4) RETURN id, score",
            false,
        ),
        ("CALL project_graph('g', ['Item'], ['LINK'])", false),
    ] {
        let legacy = cypher::parse(query).unwrap();
        let pipeline =
            cypher::Statement::Pipeline(Box::new(cypher::parse_pipeline(query).unwrap()));
        assert_eq!(
            statement_uses_plan_cache(&legacy),
            expected,
            "legacy: {query}"
        );
        assert_eq!(
            statement_uses_plan_cache(&pipeline),
            expected,
            "pipeline: {query}"
        );
        let wrapped = cypher::Statement::CypherQuery(Box::new(cypher::CypherQuery {
            system_variables: Vec::new(),
            statement: pipeline,
        }));
        assert_eq!(
            statement_uses_plan_cache(&wrapped),
            expected,
            "wrapped: {query}"
        );
    }
}

#[test]
fn pipeline_plan_cache_checks_every_clause() {
    let read = cypher::parse_pipeline(
        "MATCH (n:Item) OPTIONAL MATCH (n)-[:LINK]->(m:Item) WITH n WITH n RETURN n.id",
    )
    .unwrap();
    assert!(statement_uses_plan_cache(&cypher::Statement::Pipeline(
        Box::new(read.clone())
    )));
    for query in [
        "UNWIND [1] AS id RETURN id",
        "CREATE (:Item)",
        "MERGE (:Item {id: 1})",
        "SET n.id = 2",
        "DELETE n",
        "DETACH DELETE n",
        "CALL vector_search($embedding, topK := 4) RETURN id, score",
        "CALL project_graph('g', ['Item'], ['LINK'])",
    ] {
        let clause = cypher::parse_pipeline(query).unwrap().clauses[0].clone();
        // Cache eligibility is independent of binding validity and clause position.
        for position in 0..=read.clauses.len() {
            let mut pipeline = read.clone();
            pipeline.clauses.insert(position, clause.clone());
            assert!(
                !statement_uses_plan_cache(&cypher::Statement::Pipeline(Box::new(pipeline))),
                "{query} at {position}"
            );
        }
    }
    let mut empty = read;
    empty.clauses.clear();
    assert!(!statement_uses_plan_cache(&cypher::Statement::Pipeline(
        Box::new(empty)
    )));
}

fn unique_test_dir(name: &str) -> std::path::PathBuf {
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    std::env::temp_dir().join(format!("hawdb_{name}_{nanos}"))
}

fn node_props(i: i64) -> BTreeMap<String, Value> {
    BTreeMap::from([("k".to_string(), Value::Int(i))])
}

#[test]
fn statistics_commit_lag_defers_refresh_until_threshold() {
    let path = unique_test_dir("stats_commit_lag");
    let mut catalog = Catalog::default();
    let mut store = GraphStore::open(&path, &mut catalog).unwrap();
    let mut cache = OptimizerPlanningCache::default();

    // Seed the label first: a new label mutates the schema, and schema
    // changes legitimately force a refresh regardless of the lag window.
    store.create_node(&mut catalog, "T", node_props(0)).unwrap();

    // First call always computes: there is no snapshot yet.
    let refresh = cache.ensure_statistics(&catalog, &store, true, Some(8));
    assert!(refresh.snapshot_refreshed);
    let stats_epoch = cache.statistics_source_graph_commit_epoch.unwrap();

    // Commits within the lag window must not recompute: Some(8)
    // tolerates up to eight commits of staleness.
    for i in 1..5 {
        store.create_node(&mut catalog, "T", node_props(i)).unwrap();
    }
    assert!(store.commit_epoch() - stats_epoch <= 8);
    let refresh = cache.ensure_statistics(&catalog, &store, true, Some(8));
    assert!(!refresh.snapshot_refreshed);
    assert_eq!(
        cache.statistics_source_graph_commit_epoch.unwrap(),
        stats_epoch
    );

    // The boundary itself is still tolerated: lag == 8 stays inside.
    for i in 5..9 {
        store.create_node(&mut catalog, "T", node_props(i)).unwrap();
    }
    assert_eq!(store.commit_epoch() - stats_epoch, 8);
    let refresh = cache.ensure_statistics(&catalog, &store, true, Some(8));
    assert!(!refresh.snapshot_refreshed);

    // Exceeding the window recomputes: lag == 9.
    store.create_node(&mut catalog, "T", node_props(9)).unwrap();
    let refresh = cache.ensure_statistics(&catalog, &store, true, Some(8));
    assert!(refresh.snapshot_refreshed);

    // None preserves the legacy refresh-on-every-commit behavior.
    store
        .create_node(&mut catalog, "T", node_props(10))
        .unwrap();
    let refresh = cache.ensure_statistics(&catalog, &store, true, None);
    assert!(refresh.snapshot_refreshed);

    // Some(0) is identical to None.
    store
        .create_node(&mut catalog, "T", node_props(11))
        .unwrap();
    let refresh = cache.ensure_statistics(&catalog, &store, true, Some(0));
    assert!(refresh.snapshot_refreshed);

    // Some(1) tolerates exactly one commit: the first commit does not
    // refresh, the second does — distinguishable from None/Some(0).
    store
        .create_node(&mut catalog, "T", node_props(12))
        .unwrap();
    let refresh = cache.ensure_statistics(&catalog, &store, true, Some(1));
    assert!(!refresh.snapshot_refreshed);
    store
        .create_node(&mut catalog, "T", node_props(13))
        .unwrap();
    let refresh = cache.ensure_statistics(&catalog, &store, true, Some(1));
    assert!(refresh.snapshot_refreshed);

    // An unchanged epoch never refreshes, whatever the lag.
    let refresh = cache.ensure_statistics(&catalog, &store, true, Some(1));
    assert!(!refresh.snapshot_refreshed);

    // A second lag window applies after a refresh: commits below the
    // threshold since the last refresh do not recompute.
    let stats_epoch = cache.statistics_source_graph_commit_epoch.unwrap();
    for i in 14..18 {
        store.create_node(&mut catalog, "T", node_props(i)).unwrap();
    }
    assert!(store.commit_epoch() - stats_epoch <= 8);
    let refresh = cache.ensure_statistics(&catalog, &store, true, Some(8));
    assert!(!refresh.snapshot_refreshed);

    let _ = std::fs::remove_dir_all(&path);
}

/// While the lag window keeps the statistics snapshot unchanged, the
/// derived optimizer catalog must be reused too — keying it on the live
/// commit epoch would force a rebuild from identical inputs on every
/// unrelated commit.
#[test]
fn statistics_commit_lag_reuses_catalog_across_live_epoch_drift() {
    let path = unique_test_dir("stats_commit_lag_catalog");
    let mut catalog = Catalog::default();
    let mut store = GraphStore::open(&path, &mut catalog).unwrap();
    let mut cache = OptimizerPlanningCache::default();
    store.create_node(&mut catalog, "T", node_props(0)).unwrap();

    let access = cache.optimizer_catalog(&catalog, &store, Some(8), false);
    assert!(
        access
            .decisions
            .iter()
            .any(|decision| decision.contains("optimizer catalog cache refresh")),
        "{:?}",
        access.decisions
    );

    store.create_node(&mut catalog, "T", node_props(1)).unwrap();
    let access = cache.optimizer_catalog(&catalog, &store, Some(8), false);
    assert!(
        access
            .decisions
            .iter()
            .any(|decision| decision.contains("optimizer statistics cache hit")),
        "{:?}",
        access.decisions
    );
    assert!(
        access
            .decisions
            .iter()
            .any(|decision| decision.contains("optimizer catalog cache hit")),
        "{:?}",
        access.decisions
    );

    let _ = std::fs::remove_dir_all(&path);
}

/// The planning cache is shared across snapshots: a call planning against
/// a retained older snapshot must refresh, since the cached statistics
/// describe a newer graph than that snapshot can see — under every lag
/// setting, including the legacy `None`.
#[test]
fn statistics_commit_lag_refreshes_for_older_snapshots() {
    let path = unique_test_dir("stats_older_snapshot");
    let mut catalog = Catalog::default();
    let mut store = GraphStore::open(&path, &mut catalog).unwrap();
    store.create_node(&mut catalog, "T", node_props(0)).unwrap();
    let snapshot = store.snapshot();
    store.create_node(&mut catalog, "T", node_props(1)).unwrap();
    assert!(snapshot.commit_epoch() < store.commit_epoch());

    for lag in [None, Some(0), Some(8)] {
        let mut cache = OptimizerPlanningCache::default();
        let refresh = cache.ensure_statistics(&catalog, &store, true, lag);
        assert!(refresh.snapshot_refreshed, "lag={lag:?} populate");
        let refresh = cache.ensure_statistics(&catalog, &snapshot, true, lag);
        assert!(refresh.snapshot_refreshed, "lag={lag:?} older snapshot");
        assert_eq!(
            cache.statistics_source_graph_commit_epoch,
            Some(snapshot.commit_epoch()),
            "lag={lag:?}"
        );
    }
    let _ = std::fs::remove_dir_all(&path);
}

/// Declaring a property descriptor inside the lag window changes which
/// properties are eligible for statistics: a previously undeclared string
/// keeps a cached histogram that a TEXT declaration makes ineligible. The
/// schema key must notice even though labels and indexes are unchanged.
#[test]
fn descriptor_ddl_inside_lag_window_refreshes_statistics() {
    let path = unique_test_dir("stats_descriptor_ddl");
    let mut catalog = Catalog::default();
    let mut store = GraphStore::open(&path, &mut catalog).unwrap();
    let mut cache = OptimizerPlanningCache::default();

    let mut props = node_props(0);
    props.insert("s".to_string(), Value::String("x".to_string()));
    store.create_node(&mut catalog, "T", props).unwrap();
    let label_id = catalog.label_id("T").unwrap();

    let refresh = cache.ensure_statistics(&catalog, &store, true, Some(8));
    assert!(refresh.snapshot_refreshed);
    let stats = cache.statistics.as_ref().unwrap();
    let key = (label_id, "s".to_string());
    assert!(stats.property_histograms.contains_key(&key));
    assert!(stats.property_distinct_counts.contains_key(&key));

    // The TEXT declaration commits once — well inside the lag window —
    // but makes the property ineligible for statistics.
    store
        .create_property_descriptor(
            &mut catalog,
            TableKind::Node,
            "T",
            "s",
            PropertyType::Text,
            true,
        )
        .unwrap();
    let refresh = cache.ensure_statistics(&catalog, &store, true, Some(8));
    assert!(refresh.snapshot_refreshed);
    let stats = cache.statistics.as_ref().unwrap();
    assert!(!stats.property_histograms.contains_key(&key));
    assert!(!stats.property_distinct_counts.contains_key(&key));

    let _ = std::fs::remove_dir_all(&path);
}

#[test]
fn cached_environment_key_reuses_arc_on_hits_and_invalidates_on_ddl_index_stats_and_size_class() {
    let mut db = crate::Database::new();
    db.query("CREATE (:Item {id: 0, score: 10})").unwrap();
    db.query("CREATE INDEX ON :Item(id)").unwrap();

    let query = "MATCH (n:Item) WHERE n.id = $id RETURN n.id AS id, n.score AS score ORDER BY score LIMIT 5";
    let statement = cypher::parse(query).unwrap();
    let params_a = BTreeMap::from([("id".into(), Value::Int(0))]);
    let params_b = BTreeMap::from([("id".into(), Value::Int(1))]);

    let cold = db
        .optimized_query_plan_with_access_control_and_trace_mode(
            query,
            &statement,
            &params_a,
            None,
            PlanTraceMode::Template,
        )
        .unwrap();
    assert_eq!(cold.plan_cache_lookup, PlanCacheLookup::Miss);

    let mut hit1 = db
        .optimized_query_plan_with_access_control_and_trace_mode(
            query,
            &statement,
            &params_b,
            None,
            PlanTraceMode::Template,
        )
        .unwrap();
    assert_eq!(hit1.plan_cache_lookup, PlanCacheLookup::Hit);
    // Template cache hits defer OptimizerTrace cloning and explain/fingerprint formatting.
    assert!(matches!(hit1.trace, DeferredPlanTrace::CachedHit { .. }));
    assert!(Arc::ptr_eq(
        &cold.optimizer_environment.0,
        &hit1.optimizer_environment.0
    ));
    assert!(Arc::ptr_eq(
        cold.output_columns.as_ref().unwrap(),
        hit1.output_columns.as_ref().unwrap()
    ));

    let hit2 = db
        .optimized_query_plan_with_access_control_and_trace_mode(
            query,
            &statement,
            &params_a,
            None,
            PlanTraceMode::Template,
        )
        .unwrap();
    assert_eq!(hit2.plan_cache_lookup, PlanCacheLookup::Hit);
    assert!(Arc::ptr_eq(
        &hit1.optimizer_environment.0,
        &hit2.optimizer_environment.0
    ));

    // Materializing a deferred hit trace matches EXPLAIN's structural plan and query digest.
    let explained = db.explain_query_with_params(query, &params_b).unwrap();
    let hit1_trace = hit1.take_trace();
    assert_eq!(hit1_trace.selected_plan, explained.trace.selected_plan);
    assert_eq!(
        hit1_trace.selected_plan_fingerprint,
        explained.trace.selected_plan_fingerprint
    );
    assert_eq!(hit1_trace.query_digest, explained.trace.query_digest);
    assert!(hit1_trace
        .decisions
        .iter()
        .any(|decision| decision.contains("plan cache hit")));

    // DDL invalidates the cached environment key and triggers a miss.
    db.query("CREATE INDEX ON :Item(score)").unwrap();
    let after_ddl = db
        .optimized_query_plan_with_access_control_and_trace_mode(
            query,
            &statement,
            &params_a,
            None,
            PlanTraceMode::Template,
        )
        .unwrap();
    assert_eq!(after_ddl.plan_cache_lookup, PlanCacheLookup::Miss);
    assert!(!Arc::ptr_eq(
        &hit2.optimizer_environment.0,
        &after_ddl.optimizer_environment.0
    ));
    assert_ne!(hit2.optimizer_environment, after_ddl.optimizer_environment);

    // Growing the indexed label past NODE_INDEX_SMALL_LABEL_SCAN_THRESHOLD invalidates the size class.
    for id in 1..=(NODE_INDEX_SMALL_LABEL_SCAN_THRESHOLD + 2) {
        db.query(&format!("CREATE (:Item {{id: {id}, score: {id}}})"))
            .unwrap();
    }
    let after_growth = db
        .optimized_query_plan_with_access_control_and_trace_mode(
            query,
            &statement,
            &params_a,
            None,
            PlanTraceMode::Template,
        )
        .unwrap();
    assert_eq!(after_growth.plan_cache_lookup, PlanCacheLookup::Miss);
    assert_ne!(
        after_ddl.optimizer_environment,
        after_growth.optimizer_environment
    );
}

#[test]
fn arc_physical_plan_shares_slotless_hits_isolates_slots_explain_analyze_and_accounting() {
    let mut db = crate::Database::new();
    for id in 0..10_i64 {
        db.query(&format!("CREATE (:Item {{id: {id}, score: {id}}})"))
            .unwrap();
    }

    // 1. Slotless query shares the exact cached Arc<PhysicalPlan> on miss and hits.
    let slotless = "MATCH (n:Item) WHERE n.score >= 5 RETURN n.id ORDER BY n.id";
    let slotless_stmt = cypher::parse(slotless).unwrap();
    let miss = db
        .optimized_query_plan_with_access_control_and_trace_mode(
            slotless,
            &slotless_stmt,
            &BTreeMap::new(),
            None,
            PlanTraceMode::Template,
        )
        .unwrap();
    assert_eq!(miss.plan_cache_lookup, PlanCacheLookup::Miss);
    let hit1 = db
        .optimized_query_plan_with_access_control_and_trace_mode(
            slotless,
            &slotless_stmt,
            &BTreeMap::new(),
            None,
            PlanTraceMode::Template,
        )
        .unwrap();
    assert_eq!(hit1.plan_cache_lookup, PlanCacheLookup::Hit);
    let hit2 = db
        .optimized_query_plan_with_access_control_and_trace_mode(
            slotless,
            &slotless_stmt,
            &BTreeMap::new(),
            None,
            PlanTraceMode::Template,
        )
        .unwrap();
    assert_eq!(hit2.plan_cache_lookup, PlanCacheLookup::Hit);
    assert!(Arc::ptr_eq(&miss.physical_plan, &hit1.physical_plan));
    assert!(Arc::ptr_eq(&hit1.physical_plan, &hit2.physical_plan));

    // 2. Concurrent read-only execution over the shared Arc<PhysicalPlan> stays isolated
    //    (each execution builds its own QueryExecutionObserver address map).
    let runtime = db.runtime.get().unwrap();
    let shared_plan = Arc::clone(&hit1.physical_plan);
    let results: Vec<Vec<usize>> = std::thread::scope(|scope| {
        (0..4)
            .map(|_| {
                let plan = Arc::clone(&shared_plan);
                let store = &runtime.store;
                let catalog = &runtime.catalog;
                let mem = &db.config.execution_memory;
                scope.spawn(move || {
                    let mut external = crate::executor::NoExternalReadOperator;
                    let profiled = crate::executor::execute_with_request(
                        crate::executor::ExecutionRequest::new(&plan, &BTreeMap::new(), mem),
                        crate::executor::ExecutionResources::read_only(
                            catalog,
                            store,
                            &mut external,
                        ),
                    )
                    .unwrap();
                    assert_eq!(profiled.rows.len(), 5);
                    profiled
                        .profile
                        .operator_cardinality_profiles
                        .iter()
                        .filter_map(|p| p.actual_rows)
                        .collect()
                })
            })
            .collect::<Vec<_>>()
            .into_iter()
            .map(|h| h.join().unwrap())
            .collect()
    });
    assert!(results.windows(2).all(|pair| pair[0] == pair[1]));
    drop(runtime);

    // Serial EXPLAIN ANALYZE also stays exact across repeated hits on the shared Arc.
    let ea1 = db.explain_analyze_query(slotless).unwrap();
    let ea2 = db.explain_analyze_query(slotless).unwrap();
    assert_eq!(ea1.plan_cache_lookup, PlanCacheLookup::Hit);
    assert_eq!(ea2.plan_cache_lookup, PlanCacheLookup::Hit);
    assert_eq!(
        ea1.execution_profile.operator_cardinality_profiles,
        ea2.execution_profile.operator_cardinality_profiles
    );
    assert_eq!(ea1.output.rows.len(), 5);

    // 3. Parameterized query with slots returns distinct Arc instances without mutating template.
    let parameterized = "MATCH (n:Item) WHERE n.score = $s RETURN n.id AS id ORDER BY n.id";
    let param_stmt = cypher::parse(parameterized).unwrap();
    let p_low = BTreeMap::from([("s".into(), Value::Int(2))]);
    let p_high = BTreeMap::from([("s".into(), Value::Int(8))]);
    let p_miss = db
        .optimized_query_plan_with_access_control_and_trace_mode(
            parameterized,
            &param_stmt,
            &p_low,
            None,
            PlanTraceMode::Template,
        )
        .unwrap();
    let p_hit = db
        .optimized_query_plan_with_access_control_and_trace_mode(
            parameterized,
            &param_stmt,
            &p_high,
            None,
            PlanTraceMode::Template,
        )
        .unwrap();
    assert_eq!(p_miss.plan_cache_lookup, PlanCacheLookup::Miss);
    assert_eq!(p_hit.plan_cache_lookup, PlanCacheLookup::Hit);
    assert!(!Arc::ptr_eq(&p_miss.physical_plan, &p_hit.physical_plan));
    assert_eq!(
        db.query_with_params(parameterized, &p_low)
            .unwrap()
            .rows
            .iter()
            .map(|r| r.get("id").cloned().unwrap())
            .collect::<Vec<_>>(),
        vec![Value::Int(2)]
    );
    assert_eq!(
        db.query_with_params(parameterized, &p_high)
            .unwrap()
            .rows
            .iter()
            .map(|r| r.get("id").cloned().unwrap())
            .collect::<Vec<_>>(),
        vec![Value::Int(8)]
    );

    // 4. PlanCache weighted accounting stays positive while populated and resets cleanly on eviction.
    let runtime = db.runtime.get().unwrap();
    let charged = runtime.plan_cache.borrow().charged_bytes().unwrap();
    assert!(charged > 0);
    assert!(runtime.plan_cache.borrow().stats().entries >= 2);
    *runtime.plan_cache.borrow_mut() = PlanCache::with_byte_limit(Some(0), Some(0));
    assert_eq!(runtime.plan_cache.borrow().charged_bytes().unwrap(), 0);
    assert_eq!(runtime.plan_cache.borrow().stats().entries, 0);
}

#[test]
fn planning_eviction_scopes_graph_statistics_and_explicit_clear() {
    let mut db = crate::Database::new();
    db.query_sql("CREATE TABLE probe (id BIGINT PRIMARY KEY)")
        .unwrap();
    let sql = "SELECT id FROM probe";
    db.query_sql(sql).unwrap();
    db.query("CREATE (:Item {id: 1})").unwrap();
    let query = "MATCH (n:Item) WHERE n.id = $id RETURN n.id AS id";
    let params = BTreeMap::from([("id".into(), Value::Int(1))]);
    db.query_with_params(query, &params).unwrap();
    let snapshot = |db: &crate::Database| {
        let runtime = db.runtime.get().unwrap();
        let planning = runtime.optimizer_planning_cache.borrow();
        (
            Arc::clone(&planning.cached_schema.as_ref().unwrap().schema),
            planning.parameter_bindings.as_ref().unwrap().stats().hits,
        )
    };
    let (schema, binding_hits) = snapshot(&db);
    db.refresh_optimizer_statistics_now().unwrap();
    assert_eq!(db.plan_cache_stats().unwrap().entries, 0);
    {
        let runtime = db.runtime.get().unwrap();
        let planning = runtime.optimizer_planning_cache.borrow();
        assert!(planning.statistics.is_none());
        assert!(planning.catalog.is_none());
        assert!(planning.cached_environments.iter().all(Option::is_none));
        assert!(planning.query_identities.is_some());
    }
    let hits = db.relational_plan_template_cache_stats().unwrap().hits;
    db.query_sql(sql).unwrap();
    assert_eq!(
        db.relational_plan_template_cache_stats().unwrap().hits,
        hits + 1
    );
    db.query_with_params(query, &params).unwrap();
    assert!(db.plan_cache_stats().unwrap().entries > 0);
    let (reused, hits_after_refresh) = snapshot(&db);
    assert!(Arc::ptr_eq(&schema, &reused));
    assert!(hits_after_refresh > binding_hits);
    db.clear_query_caches().unwrap();
    assert_eq!(db.plan_cache_stats().unwrap().entries, 0);
    assert_eq!(
        db.relational_plan_template_cache_stats().unwrap().entries,
        0
    );
    {
        let runtime = db.runtime.get().unwrap();
        let planning = runtime.optimizer_planning_cache.borrow();
        assert!(planning.query_identities.is_none());
        assert!(planning.parameter_bindings.is_none());
        assert!(planning.cached_schema.is_none());
        assert!(planning.statistics.is_none());
    }
    assert_eq!(
        db.query_with_params(query, &params).unwrap().rows[0]["id"],
        Value::Int(1)
    );
    db.query_sql(sql).unwrap();
}
