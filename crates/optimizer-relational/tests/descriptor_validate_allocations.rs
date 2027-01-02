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

use hawdb_optimizer_relational::{
    RelationalAccessPathDescriptor, RelationalAccessPathKind, RelationalJoinEnumerationConfig,
    RelationalJoinPlanningOutcome, RelationalJoinPlanningReason,
};
use std::alloc::{GlobalAlloc, Layout, System};
use std::cell::Cell;
use std::collections::BTreeSet;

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

fn descriptor(
    kind: RelationalAccessPathKind,
    name: &str,
    index_cols: &[&str],
    access_cols: &[&str],
    equality_prefix_len: usize,
) -> RelationalAccessPathDescriptor {
    RelationalAccessPathDescriptor {
        kind,
        name: name.to_string(),
        index_columns: index_cols.iter().map(|c| (*c).to_string()).collect(),
        access_columns: access_cols
            .iter()
            .map(|c| (*c).to_string())
            .collect::<BTreeSet<_>>(),
        equality_prefix_len,
        order_prefix_len: 0,
        exclusive_range: false,
        range: None,
        reverse_order: false,
        unique_point: kind == RelationalAccessPathKind::PrimaryKey
            && equality_prefix_len == index_cols.len(),
        covering: false,
        requires_row_fetch: false,
        estimated_rows: 1,
    }
}

#[test]
fn access_path_descriptor_validate_is_zero_alloc_and_preserves_duplicate_semantics() {
    let full_scan = descriptor(
        RelationalAccessPathKind::FullScan,
        "__full_scan",
        &[],
        &[],
        0,
    );
    let single_pk = descriptor(
        RelationalAccessPathKind::PrimaryKey,
        "__primary_key",
        &["w_id"],
        &["w_id"],
        1,
    );
    let composite_pk = descriptor(
        RelationalAccessPathKind::PrimaryKey,
        "__primary_key",
        &["d_w_id", "d_id"],
        &["d_w_id", "d_id"],
        2,
    );
    let dup_valid = descriptor(
        RelationalAccessPathKind::Index,
        "idx_dup",
        &["a", "a", "b"],
        &["a"],
        2,
    );

    let guard = AllocGuard::start_all();
    full_scan.validate().unwrap();
    single_pk.validate().unwrap();
    composite_pk.validate().unwrap();
    dup_valid.validate().unwrap();
    let (calls, bytes) = guard.finish();
    assert_eq!(
        (calls, bytes),
        (0, 0),
        "validate() must perform zero heap allocations, got {calls} calls ({bytes} bytes)"
    );

    let dup_extra = descriptor(
        RelationalAccessPathKind::Index,
        "idx_dup_extra",
        &["a", "a", "b"],
        &["a", "b"],
        2,
    );
    assert_eq!(
        dup_extra.validate().unwrap_err(),
        "relational access columns must equal the constrained leading prefix"
    );

    let missing_col = descriptor(
        RelationalAccessPathKind::PrimaryKey,
        "__primary_key",
        &["d_w_id", "d_id"],
        &["d_w_id"],
        2,
    );
    assert_eq!(
        missing_col.validate().unwrap_err(),
        "relational access columns must equal the constrained leading prefix"
    );

    let extra_col = descriptor(
        RelationalAccessPathKind::PrimaryKey,
        "__primary_key",
        &["d_w_id", "d_id"],
        &["d_w_id", "d_id", "extra"],
        2,
    );
    assert_eq!(
        extra_col.validate().unwrap_err(),
        "relational access columns must equal the constrained leading prefix"
    );
}

#[test]
fn not_eligible_join_planning_outcome_allocates_exact_single_attempt_slot() {
    let outcome = RelationalJoinPlanningOutcome::not_eligible(
        RelationalJoinPlanningReason::NoJoin,
        vec!["district".to_string()],
        RelationalJoinEnumerationConfig::default(),
    );
    assert_eq!(outcome.attempts.len(), 1);
    assert_eq!(outcome.attempts.capacity(), 1);
}
