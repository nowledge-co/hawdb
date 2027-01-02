// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

//! Independent requested-allocation oracle for the pinned standard-library
//! layouts. Run this target again when an embedding host changes toolchains.

use hawdb_core::{RetainedHeapBytes, Value};
use hawdb_plan_cache::{parameterize_logical_plan, LfuCache, ParameterBindingTemplate};
use std::alloc::{GlobalAlloc, Layout, System};
use std::cell::Cell;
use std::collections::BTreeMap;
use std::hash::{Hash, Hasher};
use std::sync::Arc;

thread_local! {
    static TRACK: Cell<bool> = const { Cell::new(false) };
    static LIVE: Cell<usize> = const { Cell::new(0) };
}

fn allocated(bytes: usize) {
    if TRACK.try_with(Cell::get).unwrap_or(false) {
        let _ = LIVE.try_with(|live| live.set(live.get().saturating_add(bytes)));
    }
}

fn deallocated(bytes: usize) {
    if TRACK.try_with(Cell::get).unwrap_or(false) {
        let _ = LIVE.try_with(|live| live.set(live.get().saturating_sub(bytes)));
    }
}

struct CountingAllocator;

// SAFETY: every operation delegates unchanged pointer/layout arguments to
// System. Const TLS cells and atomic counters never allocate or panic. Only
// allocations on the test's thread are counted, excluding harness activity.
unsafe impl GlobalAlloc for CountingAllocator {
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
static ALLOCATOR: CountingAllocator = CountingAllocator;

struct Window;

impl Window {
    fn new() -> Self {
        LIVE.with(|live| live.set(0));
        TRACK.with(|track| track.set(true));
        Self
    }

    fn retained(&self) -> usize {
        LIVE.with(Cell::get)
    }
}

impl Drop for Window {
    fn drop(&mut self) {
        TRACK.with(|track| track.set(false));
    }
}

#[test]
fn charges_cover_actual_template_and_churn_allocations() {
    for candidates in [20, 100, 512] {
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
        query.push_str(" ORDER BY score_0");
        let statement = hawdb_cypher::parse(&query).unwrap();
        let (retained, charged) = {
            let window = Window::new();
            let plan = parameterize_logical_plan(&statement, &parameters).unwrap();
            let template = Arc::new(ParameterBindingTemplate::new(&plan, &parameters).unwrap());
            drop(plan);
            let retained = window.retained();
            let charged = template.retained_heap_bytes().unwrap();
            assert!(retained <= charged, "{candidates}: {retained} > {charged}");
            drop(template);
            assert_eq!(window.retained(), 0);
            (retained, charged)
        };
        println!("candidates={candidates} retained={retained} charged={charged}");

        let (retained, charged) = {
            let window = Window::new();
            let logical = parameterize_logical_plan(&statement, &parameters).unwrap();
            let physical = Arc::new(
                hawdb_optimizer_graph::CascadesOptimizer::default().optimize(logical.logical()),
            );
            drop(logical);
            let retained = window.retained();
            let charged = physical.retained_heap_bytes().unwrap();
            assert!(
                retained <= charged,
                "physical {candidates}: {retained} > {charged}"
            );
            drop(physical);
            assert_eq!(window.retained(), 0);
            (retained, charged)
        };
        println!("physical candidates={candidates} retained={retained} charged={charged}");
    }

    // Regex templates retain only validated source. Execution compilation must
    // neither live in nor grow the charged cache owner.
    {
        // Initialize regex's process/thread bookkeeping outside the owner
        // window; it survives dropping every Regex and is not cache ownership.
        let warmup = hawdb_core::ValidatedRegex::new("warmup").unwrap();
        assert!(warmup.is_match("warmup"));
        drop(warmup);
        let statement = hawdb_cypher::parse(
            "MATCH (n:Memory) WHERE n.id =~ '(memory|thread)-[0-9]+' AND LOWER(COALESCE(n.id, '')) =~ '^(memory|thread)-[0-9]+$' RETURN n.id AS id",
        )
        .unwrap();
        let window = Window::new();
        let logical = parameterize_logical_plan(&statement, &BTreeMap::new()).unwrap();
        let mut physical =
            hawdb_optimizer_graph::CascadesOptimizer::default().optimize(logical.logical());
        drop(logical);
        assert_eq!(physical.retained_heap_bytes(), None);
        assert!(hawdb_plan_cache::prepare_physical_plan_for_cache(&mut physical).unwrap());
        let physical = Arc::new(physical);
        let retained = window.retained();
        let charged = physical.retained_heap_bytes().unwrap();
        assert!(retained <= charged, "regex source: {retained} > {charged}");
        for _ in 0..3 {
            let mut execution =
                hawdb_plan_cache::bind_physical_plan_parameters(&physical, &BTreeMap::new(), false)
                    .unwrap();
            hawdb_plan_cache::prepare_physical_regexes_for_execution(&mut execution).unwrap();
            assert_eq!(execution.retained_heap_bytes(), None);
            drop(execution);
            assert_eq!(window.retained(), retained);
            assert_eq!(physical.retained_heap_bytes(), Some(charged));
        }
        drop(physical);
        assert_eq!(window.retained(), 0);
    }

    // Temporal projections retain their calls, access keys, map keys and the
    // boxed duration payload of temporal parameters.
    {
        let statement = hawdb_cypher::parse(
            "MATCH (p:P) RETURN p.birthday.month AS month, \
             duration.between(p.a, p.b).minutes AS minutes, \
             date.truncate('month', p.on) AS start, \
             {retained_temporal_key: p.a, took: $took} AS map, $took AS took",
        )
        .unwrap();
        let parameters = BTreeMap::from([(
            "took".into(),
            Value::Duration(Box::new(
                hawdb_core::TemporalDuration::from_parts(14, 3, 7_200_000_000_000).unwrap(),
            )),
        )]);
        let (retained, charged) = {
            let window = Window::new();
            let plan = parameterize_logical_plan(&statement, &parameters).unwrap();
            let template = Arc::new(ParameterBindingTemplate::new(&plan, &parameters).unwrap());
            drop(plan);
            let retained = window.retained();
            let charged = template.retained_heap_bytes().unwrap();
            assert!(
                retained <= charged,
                "temporal template: {retained} > {charged}"
            );
            drop(template);
            assert_eq!(window.retained(), 0);
            (retained, charged)
        };
        println!("temporal retained={retained} charged={charged}");
        let (retained, charged) = {
            let window = Window::new();
            let logical = parameterize_logical_plan(&statement, &parameters).unwrap();
            let physical = Arc::new(
                hawdb_optimizer_graph::CascadesOptimizer::default().optimize(logical.logical()),
            );
            drop(logical);
            let retained = window.retained();
            let charged = physical.retained_heap_bytes().unwrap();
            assert!(
                retained <= charged,
                "temporal physical: {retained} > {charged}"
            );
            drop(physical);
            assert_eq!(window.retained(), 0);
            (retained, charged)
        };
        println!("temporal physical retained={retained} charged={charged}");
    }

    // General projection parameters retain exact guards. Include a large
    // nested map/list and vector, independently of the slot-marker fixtures.
    let properties = (0..512)
        .map(|index| (format!("property-{index}"), Value::String("x".repeat(4096))))
        .collect();
    let payload = Value::List(vec![
        Value::Map(properties),
        Value::Binary(vec![7; 16384]),
        Value::Vector(hawdb_core::Vector::new(&vec![0.5; 1024]).unwrap()),
    ]);
    let parameters = BTreeMap::from([("payload".into(), payload)]);
    let statement = hawdb_cypher::parse("MATCH (n:Memory) RETURN $payload AS payload").unwrap();
    let (retained, charged) = {
        let window = Window::new();
        let plan = parameterize_logical_plan(&statement, &parameters).unwrap();
        assert_eq!(plan.exact_variant_count(), 1);
        let template = Arc::new(ParameterBindingTemplate::new(&plan, &parameters).unwrap());
        drop(plan);
        let retained = window.retained();
        let charged = template.retained_heap_bytes().unwrap();
        assert!(retained <= charged, "exact payload: {retained} > {charged}");
        drop(template);
        assert_eq!(window.retained(), 0);
        (retained, charged)
    };
    println!("exact_payload retained={retained} charged={charged}");

    // Allocate the entire nested/shared owner inside the window, including
    // spare capacity. The observer must see the backing allocation and Arc
    // control block rather than only a clone of pre-existing test input.
    {
        let window = Window::new();
        let mut values = Vec::with_capacity(64);
        let mut encoded = Vec::with_capacity(32 * 1024);
        encoded.extend_from_slice(&2u32.to_le_bytes());
        encoded.extend_from_slice(&0.5f32.to_le_bytes());
        encoded.extend_from_slice(&0.25f32.to_le_bytes());
        values.push(Value::Vector(
            hawdb_core::Vector::from_encoded(encoded).unwrap(),
        ));
        let mut text = String::with_capacity(4096);
        text.push_str("retained");
        values.push(Value::Map(BTreeMap::from([(
            "key".into(),
            Value::String(text),
        )])));
        let shared = Arc::new(values);
        assert!(window.retained() <= shared.retained_heap_bytes().unwrap());
        drop(shared);
        assert_eq!(window.retained(), 0);
    }

    let (maximum_retained, maximum_charged) = {
        let window = Window::new();
        let budget = 64 * 1024;
        let mut cache = LfuCache::with_byte_limit(Some(128), Some(budget));
        let mut maximum_retained = 0;
        let mut maximum_charged = 0;
        for index in 0..4096 {
            let key = format!("retention-probe-{index:08}");
            let value = vec![index as u8; 512];
            let bytes = key.capacity() + value.capacity();
            cache.insert_weighted(key, value, bytes);
            let retained = window.retained();
            let charged = cache.charged_bytes().unwrap();
            assert!(retained <= charged, "{index}: {retained} > {charged}");
            assert!(charged <= budget);
            maximum_retained = maximum_retained.max(retained);
            maximum_charged = maximum_charged.max(charged);
        }
        assert!(cache.stats().evictions > 0);
        drop(cache);
        assert_eq!(window.retained(), 0);
        (maximum_retained, maximum_charged)
    };
    println!("churn retained_max={maximum_retained} charged_max={maximum_charged} budget=65536");
}

#[derive(Clone, Debug, Eq, Ord, PartialEq, PartialOrd)]
struct CollisionKey(u64);

impl Hash for CollisionKey {
    fn hash<H: Hasher>(&self, state: &mut H) {
        0u64.hash(state);
    }
}

#[cfg(target_pointer_width = "64")]
#[test]
fn byte_budget_covers_bucket_allocation_after_tombstone_shrink_noop() {
    // A replacement can leave the table sized for the old, tombstoned set.
    // The charge must cover the allocation that actually remains, not the
    // advertised capacity after removals lowered `capacity()`.
    let budget = 12_808;
    let window = Window::new();
    let mut cache = LfuCache::<CollisionKey, Vec<u8>>::with_byte_limits(None, Some(budget), None);
    for key in 0..112 {
        assert!(cache.insert_weighted(CollisionKey(key), Vec::new(), 0));
    }
    assert!(cache.insert_weighted(CollisionKey(111), vec![0; 6000], 6000));

    let retained = window.retained();
    let charged = cache.charged_bytes().unwrap();
    assert!(
        retained <= charged,
        "retained {retained} exceeds charged {charged}"
    );
    assert!(charged <= budget, "charged {charged} exceeds {budget}");
    drop(cache);
    assert_eq!(window.retained(), 0);
}
