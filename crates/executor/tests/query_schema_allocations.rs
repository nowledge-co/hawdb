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

use hawdb_executor::QuerySchema;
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
fn query_schema_try_new_skips_btreeset_for_small_schemas_and_rejects_duplicates() {
    let two: Vec<String> = vec!["d_tax".into(), "d_next_o_id".into()];
    let guard = AllocGuard::start_all();
    let schema = QuerySchema::try_new(two).unwrap();
    let (calls, bytes) = guard.finish();
    assert_eq!(
        calls, 1,
        "2-col QuerySchema::try_new should only allocate Arc<[String]>, got {calls} calls ({bytes} bytes)"
    );
    assert_eq!(schema.columns(), &["d_tax", "d_next_o_id"]);

    let sixteen: Vec<String> = (0..16).map(|i| format!("c{i}")).collect();
    let guard = AllocGuard::start_all();
    let schema = QuerySchema::try_new(sixteen).unwrap();
    let (calls, bytes) = guard.finish();
    assert_eq!(
        calls, 1,
        "16-col QuerySchema::try_new should stay on zero-BTreeSet path, got {calls} calls ({bytes} bytes)"
    );
    assert_eq!(schema.len(), 16);

    let dup_small: Vec<String> = vec!["a".into(), "b".into(), "a".into()];
    let err = QuerySchema::try_new(dup_small).unwrap_err().to_string();
    assert!(
        err.contains("query result schema contains duplicate column a"),
        "{err}"
    );

    let mut dup_wide: Vec<String> = (0..17).map(|i| format!("c{i}")).collect();
    dup_wide.push("c5".into());
    let err = QuerySchema::try_new(dup_wide).unwrap_err().to_string();
    assert!(
        err.contains("query result schema contains duplicate column c5"),
        "{err}"
    );
}
