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

use hawdb_relational::compile_relational_statement_sql;
use hawdb_relational::field_plan::plan_relational_execution_field_plan;
use hawdb_sql::SqlStatement;
use hawdb_storage::relational::RelationalState;
use std::alloc::{GlobalAlloc, Layout, System};
use std::cell::Cell;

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
fn single_table_select_field_plan_avoids_redundant_heap_allocations() {
    let mut state = RelationalState::default();
    let ddl = compile_relational_statement_sql(
        "CREATE TABLE district (d_id BIGINT, d_w_id BIGINT, d_tax DOUBLE PRECISION, d_next_o_id BIGINT, PRIMARY KEY (d_w_id, d_id))",
        &[],
        &state,
    )
    .unwrap();
    state = state
        .stage_transaction(ddl, Default::default(), Default::default())
        .unwrap();
    let select = match hawdb_sql::prepare_postgres_sql(
        "SELECT d_tax, d_next_o_id FROM district WHERE d_w_id = $1 AND d_id = $2",
    )
    .unwrap()
    .statement
    {
        SqlStatement::Select(select) => select,
        _ => panic!("expected SELECT"),
    };

    let guard = AllocGuard::start_all();
    let plan = plan_relational_execution_field_plan(&select, &state, false).unwrap();
    let (calls, bytes) = guard.finish();

    assert_eq!(plan.scan_fields("district").unwrap(), &[0, 1, 2, 3]);
    assert_eq!(
        plan.scan_hydration_fields("district").unwrap(),
        &[0, 1, 2, 3]
    );
    assert_eq!(plan.output_fields("district").unwrap(), &[0, 1, 2, 3]);
    // Exact budget: 1 Arc<BTreeMap> + 1 BTreeMap leaf node + 1 table String + 1 Arc<[usize]>.
    assert!(
        calls <= 4,
        "expected <= 4 allocations for single-table non-metadata field plan, got {calls} ({bytes} bytes)"
    );
}
