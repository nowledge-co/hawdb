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

use hawdb_core::Value;
use hawdb_executor::ExecutionMemoryConfig;
use hawdb_optimizer::RelationalJoinEnumerationConfig;
use hawdb_relational::index_runtime::RelationalIndexReadMode;
use hawdb_relational::query::{
    execute_prepared_relational_query_with_resources, RelationalQueryLimits,
    RelationalQueryReadModes, RelationalQueryResourceContext,
};
use hawdb_relational::row_runtime::RelationalRowReadMode;
use hawdb_relational::{compile_relational_statement_sql, RelationalMaterializedReader};
use hawdb_sql::{BoundRelationalPlanSlot, PreparedRelationalSql};
use hawdb_storage::relational::{
    RelationalMutationLimits, RelationalOverflowConfig, RelationalState,
};
use std::alloc::{GlobalAlloc, Layout, System};
use std::cell::Cell;
use std::sync::Arc;

struct CountingAllocator;

thread_local! {
    static TRACKING: Cell<bool> = const { Cell::new(false) };
    static ALLOC_CALLS: Cell<usize> = const { Cell::new(0) };
    static ALLOC_BYTES: Cell<usize> = const { Cell::new(0) };
}

fn record_alloc(bytes: usize) {
    let _ = TRACKING.try_with(|active| {
        if active.get() {
            let _ = ALLOC_CALLS.try_with(|c| c.set(c.get().saturating_add(1)));
            let _ = ALLOC_BYTES.try_with(|b| b.set(b.get().saturating_add(bytes)));
        }
    });
}

// SAFETY: Forwards unmodified layouts and pointers to the system allocator.
// Thread-local counters do not allocate and isolate concurrent tests.
unsafe impl GlobalAlloc for CountingAllocator {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        // SAFETY: Forward original layout unchanged.
        let ptr = unsafe { System.alloc(layout) };
        if !ptr.is_null() {
            record_alloc(layout.size());
        }
        ptr
    }

    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        // SAFETY: Pointer and layout came from System.
        unsafe { System.dealloc(ptr, layout) };
    }

    unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
        // SAFETY: Forward original layout unchanged.
        let ptr = unsafe { System.alloc_zeroed(layout) };
        if !ptr.is_null() {
            record_alloc(layout.size());
        }
        ptr
    }

    unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, new_size: usize) -> *mut u8 {
        // SAFETY: Forward original pointer, layout, and requested size.
        let ptr = unsafe { System.realloc(ptr, layout, new_size) };
        if !ptr.is_null() {
            record_alloc(new_size);
        }
        ptr
    }
}

#[global_allocator]
static ALLOCATOR: CountingAllocator = CountingAllocator;

struct AllocGuard;

impl AllocGuard {
    fn start_all() -> Self {
        ALLOC_CALLS.set(0);
        ALLOC_BYTES.set(0);
        TRACKING.set(true);
        Self
    }

    fn finish(self) -> (usize, usize) {
        let stats = (ALLOC_CALLS.get(), ALLOC_BYTES.get());
        drop(self);
        stats
    }
}

impl Drop for AllocGuard {
    fn drop(&mut self) {
        TRACKING.set(false);
    }
}

#[test]
fn cached_pk_select_hit_stays_below_pre_slice23_allocation_budget() {
    let mut state = RelationalState::default();
    let ddl = "CREATE TABLE district (d_w_id BIGINT NOT NULL, d_id BIGINT NOT NULL, d_tax DOUBLE PRECISION NOT NULL, d_next_o_id BIGINT NOT NULL, PRIMARY KEY (d_w_id, d_id))";
    let txn = compile_relational_statement_sql(ddl, &[], &state).expect("compile DDL");
    state = state
        .stage_transaction(
            txn,
            RelationalMutationLimits::default(),
            RelationalOverflowConfig::default(),
        )
        .expect("apply DDL");
    let insert = compile_relational_statement_sql(
        "INSERT INTO district VALUES (1, 1, 0.08, 100)",
        &[],
        &state,
    )
    .expect("compile INSERT");
    state = state
        .stage_transaction(
            insert,
            RelationalMutationLimits::default(),
            RelationalOverflowConfig::default(),
        )
        .expect("apply INSERT");

    let sql = "SELECT d_tax, d_next_o_id FROM district WHERE d_w_id = $1 AND d_id = $2";
    let template = Arc::new(hawdb_sql::prepare_postgres_sql(sql).expect("parse SELECT"));
    let slot = Arc::new(BoundRelationalPlanSlot::default());
    let params = [Value::Int(1), Value::Int(1)];
    let read_modes = RelationalQueryReadModes::new(
        RelationalIndexReadMode::<RelationalMaterializedReader>::Materialized,
        RelationalRowReadMode::<RelationalMaterializedReader>::CanonicalMemory,
    );
    let limits = RelationalQueryLimits {
        max_output_rows: 16,
        max_output_payload_bytes: 64 * 1024,
        max_intermediate_rows: 128,
        max_candidate_work: 128,
        hydration: hawdb_storage::relational::RelationalHydrationBudget::default(),
        index_read: hawdb_storage::relational::RelationalIndexReadLimits::default(),
        row_read: hawdb_storage::relational::RelationalRowPageSnapshotReadLimits::default(),
    };
    let memory = ExecutionMemoryConfig::default();
    let resources = RelationalQueryResourceContext::new(
        RelationalJoinEnumerationConfig::default(),
        limits,
        &memory,
        None,
    );

    let make_prepared = || PreparedRelationalSql {
        template: Arc::clone(&template),
        parse_nanos: 0,
        bound_plan: Some(Arc::clone(&slot)),
        bound_mutation: None,
    };

    // Warm the cached bound select (populates streaming_projection, field_plan, output_schema).
    let warm = execute_prepared_relational_query_with_resources(
        make_prepared(),
        &params,
        &state,
        read_modes,
        resources,
    )
    .expect("warm cached SELECT");
    assert_eq!(warm.rows.len(), 1);

    let prepared = make_prepared();
    let guard = AllocGuard::start_all();
    let hit = execute_prepared_relational_query_with_resources(
        prepared, &params, &state, read_modes, resources,
    )
    .expect("cached SELECT hit");
    let (calls, bytes) = guard.finish();
    assert_eq!(hit.rows.len(), 1);
    assert_eq!(hit.rows.schema().columns(), &["d_tax", "d_next_o_id"]);
    // Pre-Slice 23 baseline for cached PK SELECT hit was 46 allocs / 3,658 B;
    // Slice 23 removes 8 allocs / 528 B (BoundStreamingProjection cache +
    // uncancelled default task + inline conjunctive equalities).
    assert!(
        calls <= 39,
        "expected cached PK SELECT hit <= 39 allocs, got {calls} ({bytes} bytes)"
    );
    assert!(
        bytes <= 3_200,
        "expected cached PK SELECT hit <= 3,200 bytes, got {bytes} bytes ({calls} allocs)"
    );
}
