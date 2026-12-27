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

use hawdb_optimizer::{RelationalAccessPathDescriptor, RelationalAccessPathKind};
use hawdb_relational::physical_plan::{
    base_access_matches_descriptor, join_access_matches_descriptor, RelationalAccessCandidate,
    RelationalBaseAccess, RelationalJoinAccess, RelationalJoinAccessCandidate,
};
use hawdb_sql::SqlColumnRef;
use hawdb_storage::relational::{RelationalKey, RelationalValue};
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
    cols: &[&str],
) -> RelationalAccessPathDescriptor {
    let index_columns: Vec<String> = cols.iter().map(|c| (*c).to_string()).collect();
    let access_columns: BTreeSet<String> = index_columns.iter().cloned().collect();
    RelationalAccessPathDescriptor {
        kind,
        name: name.to_string(),
        index_columns,
        access_columns,
        equality_prefix_len: cols.len(),
        order_prefix_len: 0,
        exclusive_range: false,
        range: None,
        reverse_order: false,
        unique_point: matches!(kind, RelationalAccessPathKind::PrimaryKey),
        covering: false,
        requires_row_fetch: true,
        estimated_rows: 1,
    }
}

#[test]
fn descriptor_access_matching_is_zero_allocation() {
    let pk_base = RelationalAccessCandidate {
        descriptor: descriptor(
            RelationalAccessPathKind::PrimaryKey,
            "PRIMARY",
            &["d_w_id", "d_id"],
        ),
        access: RelationalBaseAccess::PrimaryKey(RelationalKey(vec![
            RelationalValue::BigInt(1),
            RelationalValue::BigInt(1),
        ])),
    };
    let pk_in_base = RelationalAccessCandidate {
        descriptor: {
            let mut d = descriptor(
                RelationalAccessPathKind::PrimaryKey,
                "PRIMARY",
                &["d_w_id", "d_id"],
            );
            d.unique_point = false;
            d
        },
        access: RelationalBaseAccess::PrimaryKeyIn(vec![RelationalKey(vec![
            RelationalValue::BigInt(1),
            RelationalValue::BigInt(1),
        ])]),
    };
    let col_ref = |name: &str| SqlColumnRef {
        qualifier: None,
        name: name.to_string(),
    };
    let pk_join = RelationalJoinAccessCandidate {
        descriptor: descriptor(
            RelationalAccessPathKind::PrimaryKey,
            "PRIMARY",
            &["d_w_id", "d_id"],
        ),
        access: RelationalJoinAccess::PrimaryKey(vec![
            ("d_w_id".to_string(), col_ref("d_w_id")),
            ("d_id".to_string(), col_ref("d_id")),
        ]),
    };
    let idx_join = RelationalJoinAccessCandidate {
        descriptor: descriptor(
            RelationalAccessPathKind::Index,
            "idx_dist",
            &["d_w_id", "d_id"],
        ),
        access: RelationalJoinAccess::Index {
            name: "idx_dist".to_string(),
            columns: vec![
                ("d_w_id".to_string(), col_ref("d_w_id")),
                ("d_id".to_string(), col_ref("d_id")),
            ],
        },
    };
    let guard = AllocGuard::start_all();
    assert!(base_access_matches_descriptor(&pk_base));
    assert!(base_access_matches_descriptor(&pk_in_base));
    assert!(join_access_matches_descriptor(&pk_join));
    assert!(join_access_matches_descriptor(&idx_join));
    let (calls, bytes) = guard.finish();
    assert_eq!(
        (calls, bytes),
        (0, 0),
        "descriptor matching must perform zero heap allocations, got {calls} calls ({bytes} bytes)"
    );
}
