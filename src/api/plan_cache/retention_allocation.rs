// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

//! Independent allocation oracle for the actual facade key/IR/trace owner.

use super::*;
use crate::api::query_request::ScoringRequest;
use hawdb_core::graph_rag::{
    DecayTerm, MissingScoringFeature, ScoreFeature, ScoringCombination, ScoringProgram,
    ScoringSpec, ScoringTerm, StabilityModulator, TermTransform, TimestampIntUnit,
};
use std::alloc::{GlobalAlloc, Layout, System};
use std::cell::Cell;

thread_local! {
    static TRACK: Cell<bool> = const { Cell::new(false) };
    static LIVE: Cell<usize> = const { Cell::new(0) };
    static LARGEST: Cell<usize> = const { Cell::new(0) };
    static ALLOCS: Cell<usize> = const { Cell::new(0) };
    // Highest net live bytes since the window opened; frees of older blocks go negative.
    static PEAK: Cell<isize> = const { Cell::new(0) };
}

struct Allocator;

fn allocated(bytes: usize) {
    #[cfg(not(target_arch = "wasm32"))]
    crate::test_heap::allocated(bytes);
    if TRACK.try_with(Cell::get).unwrap_or(false) {
        let _ = LIVE.try_with(|live| {
            let next = live.get().wrapping_add(bytes);
            live.set(next);
            let _ = PEAK.try_with(|peak| peak.set(peak.get().max(next as isize)));
        });
        let _ = ALLOCS.try_with(|allocs| allocs.set(allocs.get().wrapping_add(1)));
        let _ = LARGEST.try_with(|largest| largest.set(largest.get().max(bytes)));
    }
}

fn deallocated(bytes: usize) {
    #[cfg(not(target_arch = "wasm32"))]
    crate::test_heap::freed(bytes);
    if TRACK.try_with(Cell::get).unwrap_or(false) {
        let _ = LIVE.try_with(|live| live.set(live.get().wrapping_sub(bytes)));
    }
}

// SAFETY: unchanged layouts/pointers are forwarded to System. Const TLS and
// atomics do not allocate or panic. Only the oracle's thread enables tracking;
// all other unit tests retain ordinary allocation behavior.
unsafe impl GlobalAlloc for Allocator {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        // SAFETY: forwards caller's validated `GlobalAlloc::alloc` contract unchanged to `System`.
        let pointer = unsafe { System.alloc(layout) };
        if !pointer.is_null() {
            allocated(layout.size());
        }
        pointer
    }
    unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
        // SAFETY: forwards caller's validated `GlobalAlloc::alloc_zeroed` contract unchanged to `System`.
        let pointer = unsafe { System.alloc_zeroed(layout) };
        if !pointer.is_null() {
            allocated(layout.size());
        }
        pointer
    }
    unsafe fn dealloc(&self, pointer: *mut u8, layout: Layout) {
        // SAFETY: forwards caller's validated `GlobalAlloc::dealloc` contract unchanged to `System`.
        unsafe { System.dealloc(pointer, layout) };
        deallocated(layout.size());
    }
    unsafe fn realloc(&self, pointer: *mut u8, layout: Layout, size: usize) -> *mut u8 {
        // SAFETY: forwards caller's validated `GlobalAlloc::realloc` contract unchanged to `System`.
        let result = unsafe { System.realloc(pointer, layout, size) };
        if !result.is_null() {
            deallocated(layout.size());
            allocated(size);
        }
        result
    }
}

#[global_allocator]
static ALLOCATOR: Allocator = Allocator;

/// Tracks allocations on the opening thread only, until dropped.
pub(crate) struct Window;

impl Window {
    pub(crate) fn new() -> Self {
        LIVE.set(0);
        LARGEST.set(0);
        ALLOCS.set(0);
        PEAK.set(0);
        TRACK.set(true);
        Self
    }
    fn retained(&self) -> usize {
        LIVE.get()
    }
    fn allocations(&self) -> usize {
        ALLOCS.get()
    }
    /// Highest net live bytes this thread allocated while the window was open.
    pub(crate) fn peak(&self) -> usize {
        PEAK.get().max(0) as usize
    }
}

impl Drop for Window {
    fn drop(&mut self) {
        TRACK.set(false);
    }
}

fn fixture(candidates: usize) -> (String, BTreeMap<String, Value>) {
    let mut query = "MATCH (n:Memory) WHERE n.id IN $ids RETURN n.id AS id".to_owned();
    let mut parameters = BTreeMap::from([(
        "ids".into(),
        Value::List(
            (0..candidates)
                .map(|index| Value::String(format!("memory-{index:08}")))
                .collect(),
        ),
    )]);
    for field in 0..5 {
        query.push_str(", CASE n.id");
        for index in 0..candidates {
            query.push_str(&format!(" WHEN $id_{index} THEN $score_{field}_{index}"));
            parameters.insert(
                format!("id_{index}"),
                Value::String(format!("memory-{index:08}")),
            );
            parameters.insert(format!("score_{field}_{index}"), Value::Float(0.5));
        }
        query.push_str(&format!(" ELSE null END AS score_{field}"));
    }
    query.push_str(" ORDER BY score_0 LIMIT 20");
    (query, parameters)
}

fn cached(
    query: &str,
    statement: &cypher::Statement,
    parameters: &BTreeMap<String, Value>,
) -> (PlanCacheKey, Arc<CachedPlan>, usize) {
    let parameterized = parameterize_logical_plan(statement, parameters).unwrap();
    let (physical_template, mut trace) =
        CascadesOptimizer::default().optimize_with_trace(parameterized.logical());
    // Include spare capacity and nonempty framework-owned metadata.
    trace.warnings.reserve(32);
    trace.warnings.push("retention probe".repeat(32));
    trace.decisions.reserve(128);
    let scoring_request = ScoringRequest::new(
        ScoringProgram::new(
            ScoringCombination::WeightedSum,
            MissingScoringFeature::Reject,
            ScoringSpec {
                terms: vec![ScoringTerm {
                    weight: 1.0,
                    feature: ScoreFeature::NodeProperty("importance".repeat(32)),
                }],
                decay: vec![DecayTerm {
                    feature: ScoreFeature::TimestampProperty("updated_at".repeat(32)),
                    half_life: 1000.0,
                    min_factor: 0.1,
                }],
            },
        )
        .unwrap()
        .with_int_timestamp_unit("updated_at".repeat(32), TimestampIntUnit::Seconds)
        .unwrap()
        .with_term_transform(0, TermTransform::Saturating { pivot: 2.0 })
        .unwrap()
        .with_decay_stability(
            0,
            StabilityModulator {
                stability_property: "stability".repeat(32),
                transform: TermTransform::Log1p,
                gain: 1.5,
                min_scale: 0.5,
                max_scale: 4.0,
            },
        )
        .unwrap(),
        "score".repeat(32),
        20,
    )
    .unwrap()
    .with_graph_seed_input("seed".repeat(16), "candidate".repeat(16))
    .unwrap()
    .with_reference_time_millis(0);
    let physical_template = hawdb_plan_cypher::PhysicalPlan::ScoringProgramExec {
        score_column: "score".repeat(32),
        seed_graph_input: None,
        program: scoring_request.program().neutral_template(),
        reference_time_millis: 0,
        limit: 20,
        input: Box::new(physical_template),
    };
    let key = PlanCacheKey {
        normalized_query: query.to_owned(),
        statistics_values: BTreeMap::from([(
            Value::String("stat-marker".repeat(16)),
            StatisticsParameterValue::Exact(Value::String("hot-value".repeat(64))),
        )]),
        parameters: parameterized.cache_key().clone(),
        environment: OptimizerEnvironmentKey(Arc::new(OptimizerEnvironmentData::new(
            Arc::new(OptimizerSchemaKey::from_catalog(&Catalog::default())),
            Some(Arc::new(ProofSchemaKey {
                public_tables: vec![hawdb_core::TableId(7); 32],
                public_properties: vec![hawdb_core::PropertyId(9); 64],
                exists: vec![(
                    hawdb_core::ConstraintSubject::Node(LabelId(7)),
                    "required".repeat(32),
                )],
            })),
            Some(42),
            Arc::new(vec![("Memory".into(), "updated_at".into())]),
            Some(Arc::new(vec![(
                "Memory".into(),
                vec![
                    ("space_id".into(), PropertyType::String),
                    ("updated_at".into(), PropertyType::Int),
                ],
            )])),
            Arc::new(vec![(LabelId(7), true)]),
            OptimizerEnvironmentStamps::default(),
        ))),
        max_optimizer_groups: Some(128),
        access_control: Some(AccessControlPlanCacheKey {
            policy_epoch: 9,
            visibility_property: "visibility".repeat(16),
            visibility_value_count: 4,
        }),
        scoring: Some(scoring_request.bind().cache_key()),
        point_statistics: Some(PointStatisticsKey {
            label: "Memory".into(),
            property: "id".repeat(32),
            matched_rows: 3,
            index_seek_is_cheaper: true,
        }),
    };
    let value = Arc::new(CachedPlan {
        physical_template: Arc::new(physical_template),
        output_columns: output_schema::logical_output_columns(parameterized.logical(), false)
            .map(Arc::from),
        trace,
        has_parameter_slots: parameterized.slot_count() > 0,
        has_source_regexes: false,
    });
    let charge = key
        .retained_heap_bytes()
        .unwrap()
        .checked_add(value.retained_heap_bytes().unwrap())
        .unwrap();
    (key, value, charge)
}

#[test]
fn actual_physical_cache_requested_heap_stays_within_charges_and_limits() {
    row_unwind_refuses_large_output_before_copying();
    for candidates in [20, 100, 512] {
        let (query, parameters) = fixture(candidates);
        let statement = cypher::parse(&query).unwrap();
        let (actual, charged) = {
            let window = Window::new();
            let mut cache = PlanCache::with_byte_limits(Some(128), Some(16 << 20), Some(8 << 20));
            let (key, value, charge) = cached(&query, &statement, &parameters);
            cache.insert_weighted(key, value, charge);
            assert_eq!(cache.stats().entries, 1, "{candidates}: {charge}");
            let actual = window.retained();
            let charged = cache.charged_bytes().unwrap();
            assert!(
                actual <= charged,
                "{candidates}: actual={actual}, charged={charged}"
            );
            assert!(charged <= 16 << 20);
            drop(cache);
            assert_eq!(window.retained(), 0);
            (actual, charged)
        };
        println!("physical-cache candidates={candidates} actual={actual} charged={charged}");
    }
    // Observe owned list expressions and UNWIND source payloads independently
    // of the accounting implementation, including nested retained values.
    for query in [
        "MATCH (n:Memory) RETURN [x IN reverse(range(0, 128))[1..100] WHERE x > 3 | x] AS filtered, range(0, 12)[1] AS indexed, [n.id, [n.body, 'literal-owned-payload']] AS literal_list".to_owned(),
        format!("MATCH (n:Memory) UNWIND [n.id, '{}', ['{}'], null] AS candidate RETURN candidate", "unwind".repeat(4096), "nested".repeat(2048)),
        format!("UNWIND ['{}', ['{}'], null] AS candidate RETURN candidate", "unwind".repeat(4096), "nested".repeat(2048)),
    ] {
        let statement = cypher::parse(&query).unwrap();
        let parameters = BTreeMap::new();
        let window = Window::new();
        let mut cache = PlanCache::with_byte_limits(Some(8), Some(16 << 20), Some(8 << 20));
        let (key, value, charge) = cached(&query, &statement, &parameters);
        cache.insert_weighted(key, value, charge);
        assert_eq!(cache.stats().entries, 1);
        assert!(window.retained() <= cache.charged_bytes().unwrap());
        drop(cache);
        assert_eq!(window.retained(), 0);
    }
    // Temporal calls, property access, map literals and a boxed duration
    // parameter stay in the same observed cache owner.
    {
        let query = "MATCH (p:P) RETURN p.birthday.month AS month, duration.between(p.a, p.b).minutes AS minutes, date.truncate('month', p.on) AS start, {retained_temporal_key: p.a, took: $took} AS map, $took AS took";
        let statement = cypher::parse(query).unwrap();
        let parameters = BTreeMap::from([(
            "took".into(),
            Value::Duration(Box::new(
                hawdb_core::TemporalDuration::from_parts(14, 3, 7_200_000_000_000).unwrap(),
            )),
        )]);
        let window = Window::new();
        let mut cache = PlanCache::with_byte_limits(Some(8), Some(16 << 20), Some(8 << 20));
        let (key, value, charge) = cached(query, &statement, &parameters);
        cache.insert_weighted(key, value, charge);
        assert_eq!(cache.stats().entries, 1);
        assert!(window.retained() <= cache.charged_bytes().unwrap());
        drop(cache);
        assert_eq!(window.retained(), 0);
    }
    // Measure the temporal IR through the real owner. Duration boxes dominate
    // key/container slack, so omitting their heap charge cannot hide in it.
    {
        use hawdb_core::temporal::{self, TemporalFunction, TemporalKind};
        use hawdb_plan_cypher::{Projection, ProjectionExpression};
        let date = temporal::parse_date("2026-11-01").unwrap();
        let time = temporal::parse_local_time("12:34:56").unwrap();
        let local = temporal::parse_local_datetime("2026-11-01T12:34:56").unwrap();
        let zoned = temporal::parse_datetime("2026-11-01T12:34:56+02:00").unwrap();
        let duration = temporal::parse_duration("P1M2DT3S").unwrap();
        let (query, parameters) = fixture(20);
        let statement = cypher::parse(&query).unwrap();
        let window = Window::new();
        let mut cache = PlanCache::with_byte_limits(Some(8), Some(16 << 20), Some(8 << 20));
        let (key, mut value, _) = cached(&query, &statement, &parameters);
        let mut literals = (0..4096)
            .map(|_| ProjectionExpression::Literal(Value::duration(duration)))
            .collect::<Vec<_>>();
        literals.extend([
            ProjectionExpression::Literal(Value::Date(date)),
            ProjectionExpression::Literal(Value::LocalTime(time)),
            ProjectionExpression::Literal(Value::LocalDateTime(local)),
            ProjectionExpression::Literal(Value::DateTime(zoned)),
        ]);
        let mut arguments = Vec::with_capacity(32);
        arguments.push(ProjectionExpression::Literal(Value::String(
            "2026-11-01".into(),
        )));
        literals.push(ProjectionExpression::TemporalFunction {
            function: TemporalFunction::Construct(TemporalKind::Date),
            arguments,
        });
        let mut field = String::with_capacity(1024);
        field.push_str("temporal");
        Arc::get_mut(&mut value).unwrap().physical_template = Arc::new(PhysicalPlan::ProjectExec {
            items: vec![Projection {
                name: "temporal".into(),
                expression: ProjectionExpression::PropertyAccess {
                    expression: Box::new(ProjectionExpression::MapLiteral(vec![(
                        field.clone(),
                        ProjectionExpression::List(literals),
                    )])),
                    key: field,
                },
            }],
            input: Box::new(PhysicalPlan::EmptyExec),
        });
        let charge = key
            .retained_heap_bytes()
            .unwrap()
            .checked_add(value.retained_heap_bytes().unwrap())
            .unwrap();
        cache.insert_weighted(key, value, charge);
        assert_eq!(cache.stats().entries, 1);
        assert!(window.retained() <= cache.charged_bytes().unwrap());
        drop(cache);
        assert_eq!(window.retained(), 0);
    }
    // Keep newly added path IR in the actual cache owner under this same
    // independent allocator. Spare string capacities and the boxed traversal
    // descriptor must be charged even when their visible names are short.
    for selection in [
        hawdb_plan_cypher::ShortestPathSelection::Any,
        hawdb_plan_cypher::ShortestPathSelection::All,
    ] {
        use hawdb_plan_cypher::{
            GraphMatchNode, GraphMatchProgram, GraphMatchShortestPath, GraphMatchStep,
            PathFunction, Projection, ProjectionExpression,
        };
        let (query, parameters) = fixture(20);
        let statement = cypher::parse(&query).unwrap();
        let window = Window::new();
        let mut cache = PlanCache::with_byte_limits(Some(8), Some(16 << 20), Some(8 << 20));
        let (key, mut value, _) = cached(&query, &statement, &parameters);
        let spare = |value: &str| {
            let mut owned = String::with_capacity(1024);
            owned.push_str(value);
            owned
        };
        let program = GraphMatchProgram {
            imports: Vec::new(),
            introduced: vec!["a".into(), "b".into(), "p".into()],
            projected_nodes: BTreeMap::new(),
            projected_relationships: BTreeMap::new(),
            steps: vec![
                GraphMatchStep::Node(GraphMatchNode {
                    variable: "a".into(),
                    label: "Person".into(),
                    properties: BTreeMap::from([("id".into(), Value::Int(1))]),
                }),
                GraphMatchStep::Node(GraphMatchNode {
                    variable: "b".into(),
                    label: "Person".into(),
                    properties: BTreeMap::from([("id".into(), Value::Int(7))]),
                }),
                GraphMatchStep::ShortestPath(Box::new(GraphMatchShortestPath {
                    path: spare("p"),
                    source: spare("a"),
                    target: spare("b"),
                    rel_type: spare("KNOWS"),
                    direction: cypher::RelationshipDirection::Outgoing,
                    min_hops: 1,
                    max_hops: 4,
                    bounded: true,
                    selection,
                    projection: Default::default(),
                })),
            ],
            predicate: None,
            predicate_steps: Vec::new(),
            edge_predicates: Vec::new(),
            optional: true,
            hash_join: None,
            id_set_conjuncts: Vec::new(),
            seeded_union: Vec::new(),
        };
        let items = [
            PathFunction::Length,
            PathFunction::Nodes,
            PathFunction::Relationships,
            PathFunction::NodeProperties(spare("name")),
        ]
        .into_iter()
        .enumerate()
        .map(|(index, function)| Projection {
            name: format!("path_field_{index}"),
            expression: ProjectionExpression::Path {
                function,
                column: spare("p"),
            },
        })
        .collect();
        Arc::get_mut(&mut value).unwrap().physical_template = Arc::new(PhysicalPlan::ProjectExec {
            items,
            input: Box::new(PhysicalPlan::GraphMatchExec {
                program,
                input: None,
            }),
        });
        let charge = key
            .retained_heap_bytes()
            .unwrap()
            .checked_add(value.retained_heap_bytes().unwrap())
            .unwrap();
        cache.insert_weighted(key, value, charge);
        assert_eq!(cache.stats().entries, 1);
        assert!(window.retained() <= cache.charged_bytes().unwrap());
        drop(cache);
        assert_eq!(window.retained(), 0);
    }
    let (query, parameters) = fixture(20);
    let statement = cypher::parse(&query).unwrap();
    let entry_charge = cached(&query, &statement, &parameters).2;
    let budget = entry_charge.checked_mul(4).unwrap();
    let window = Window::new();
    let mut cache = PlanCache::with_byte_limits(Some(128), Some(budget), Some(entry_charge * 2));
    for index in 0..32 {
        let (mut key, value, _) = cached(&query, &statement, &parameters);
        if index % 2 == 0 {
            key.scoring = Some(ScoringPlanCacheKey::Host {
                plan: hawdb_plan_cypher::HostScoringPlan::new(
                    "host-retention".repeat(16),
                    "version".repeat(16),
                    std::num::NonZeroU64::new(1).unwrap(),
                    "score".repeat(16),
                    std::num::NonZeroUsize::new(512).unwrap(),
                    20,
                )
                .unwrap()
                .with_graph_seed_input("seed".repeat(16), "candidate".repeat(16))
                .unwrap(),
                candidate_window: true,
            });
        }
        key.normalized_query
            .push_str(&format!(" /* shape-{index} */"));
        let charge = key
            .retained_heap_bytes()
            .unwrap()
            .checked_add(value.retained_heap_bytes().unwrap())
            .unwrap();
        cache.insert_weighted(key, value, charge);
        assert!(window.retained() <= cache.charged_bytes().unwrap());
        assert!(cache.charged_bytes().unwrap() <= budget);
    }
    assert!(cache.stats().evictions > 0);
    drop(cache);
    assert_eq!(window.retained(), 0);
}

fn row_unwind_refuses_large_output_before_copying() {
    use hawdb_executor::binding::Binding;
    use hawdb_executor::observer::NoopExecutionObserver;
    use hawdb_executor::pipeline::{
        BatchControl, BatchExecutionContext, BindingBatch, BindingBatchSource,
    };
    use hawdb_executor::{ExecutionLimit, ExecutionMemoryConfig, QueryMemoryLedger};
    use hawdb_plan_cypher::ProjectionExpression;
    use std::num::NonZeroUsize;
    struct OneRow;
    impl BindingBatchSource for OneRow {
        fn execute(
            &mut self,
            _: &PhysicalPlan,
            _: ExecutionLimit,
            emit: &mut dyn FnMut(BindingBatch) -> hawdb_core::Result<BatchControl>,
        ) -> hawdb_core::Result<BatchControl> {
            emit(vec![Binding::values(BTreeMap::new())])
        }
    }
    let expression =
        ProjectionExpression::Literal(Value::List(vec![Value::String("x".repeat(1 << 20))]));
    let catalog = Catalog::default();
    let memory = ExecutionMemoryConfig {
        batch_payload_bytes: NonZeroUsize::new(1024).unwrap(),
        ..ExecutionMemoryConfig::default()
    };
    let ledger = QueryMemoryLedger::new(memory.query_memory_bytes);
    let window = Window::new();
    let error = hawdb_executor::transform::stream_unwind_rows_batches(
        hawdb_executor::transform::UnwindRows {
            expression: &expression,
            variable: "item",
            consumes_source: false,
        },
        &PhysicalPlan::EmptyExec,
        &mut OneRow,
        BatchExecutionContext {
            catalog: &catalog,
            memory: &memory,
            memory_ledger: &ledger,
            task_context: None,
            observer: &NoopExecutionObserver,
            graph: None,
        },
        ExecutionLimit::unlimited(),
        &mut |_| panic!("over-budget output"),
    )
    .unwrap_err();
    assert!(error.to_string().contains("batch_payload_bytes"), "{error}");
    assert!(
        LARGEST.get() < 1 << 20,
        "UNWIND cloned the rejected payload"
    );
    assert_eq!(ledger.snapshot().used_bytes, 0);
    drop(error);
    drop(window);
}

#[test]
fn repeated_query_identity_and_plan_cache_key_allocate_zero_times() {
    let planning_cache = SharedState::new(OptimizerPlanningCache::default());
    let query = "MATCH (n:Memory {id: $id}) WHERE n.kind = $kind RETURN n.title LIMIT $limit";
    let (expected_identity, expected_plan_key) =
        hawdb_query::QueryIdentity::new_with_plan_cache_key("cypher", query);
    let (first_identity, first_plan_key) =
        OptimizerPlanningCache::query_identity_and_plan_cache_key(
            &planning_cache,
            query,
            Some(DEFAULT_PLAN_CACHE_MAX_ENTRIES),
        );
    assert_eq!(first_identity, expected_identity);
    assert_eq!(first_plan_key.as_ref(), expected_plan_key);
    let window = Window::new();
    for _ in 0..8 {
        let (identity, plan_key) = OptimizerPlanningCache::query_identity_and_plan_cache_key(
            &planning_cache,
            query,
            Some(DEFAULT_PLAN_CACHE_MAX_ENTRIES),
        );
        assert_eq!(
            identity.normalized_query(),
            expected_identity.normalized_query()
        );
        assert_eq!(identity.query_digest(), expected_identity.query_digest());
        assert_eq!(
            identity.query_text_hash(),
            expected_identity.query_text_hash()
        );
        assert_eq!(plan_key.as_ref(), expected_plan_key);
    }
    assert_eq!(
        window.allocations(),
        0,
        "repeated query identity/plan-cache key lookup allocated on hit"
    );
    drop(window);

    // Disabled cache (`Some(0)`) retains nothing.
    let disabled_cache = SharedState::new(OptimizerPlanningCache::default());
    let (disabled_identity, disabled_key) =
        OptimizerPlanningCache::query_identity_and_plan_cache_key(&disabled_cache, query, Some(0));
    assert_eq!(disabled_identity, expected_identity);
    assert_eq!(disabled_key.as_ref(), expected_plan_key);
    assert!(disabled_cache.borrow().query_identities.is_none());

    // Adversarial oversized queries are refused without bloating the cache.
    let oversized = format!(
        "MATCH (n:Memory) WHERE n.note = '{}' RETURN n",
        "x".repeat(MAX_QUERY_IDENTITY_ENTRY_BYTES + 64)
    );
    let (big_identity, big_key) = OptimizerPlanningCache::query_identity_and_plan_cache_key(
        &planning_cache,
        &oversized,
        Some(DEFAULT_PLAN_CACHE_MAX_ENTRIES),
    );
    let (expected_big_id, expected_big_key) =
        hawdb_query::QueryIdentity::new_with_plan_cache_key("cypher", &oversized);
    assert_eq!(big_identity, expected_big_id);
    assert_eq!(big_key.as_ref(), expected_big_key);
    assert_eq!(
        planning_cache
            .borrow()
            .query_identities
            .as_ref()
            .unwrap()
            .entries
            .stats()
            .entries,
        1
    );

    // `invalidate()` clears cached query identities.
    planning_cache.borrow_mut().invalidate();
    assert!(planning_cache.borrow().query_identities.is_none());
}
