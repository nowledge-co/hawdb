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

use hawdb_executor::binding::GraphSlots;
use std::alloc::{GlobalAlloc, Layout, System};
use std::cell::Cell;

struct CountingAllocator;

thread_local! {
    static TRACKING: Cell<bool> = const { Cell::new(false) };
    static ALLOC_CALLS: Cell<usize> = const { Cell::new(0) };
    static REALLOC_CALLS: Cell<usize> = const { Cell::new(0) };
}

fn record_alloc(is_realloc: bool) {
    let _ = TRACKING.try_with(|active| {
        if active.get() {
            let _ = ALLOC_CALLS.try_with(|c| c.set(c.get().saturating_add(1)));
            if is_realloc {
                let _ = REALLOC_CALLS.try_with(|r| r.set(r.get().saturating_add(1)));
            }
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
            record_alloc(false);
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
            record_alloc(false);
        }
        ptr
    }

    unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, new_size: usize) -> *mut u8 {
        // SAFETY: Forward original pointer, layout, and requested size.
        let ptr = unsafe { System.realloc(ptr, layout, new_size) };
        if !ptr.is_null() {
            record_alloc(true);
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
        REALLOC_CALLS.set(0);
        TRACKING.set(true);
        Self
    }

    fn finish(self) -> (usize, usize) {
        let stats = (ALLOC_CALLS.get(), REALLOC_CALLS.get());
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
fn graph_slots_uses_single_arc_slice_without_vec_indirection_or_realloc() {
    assert_eq!(
        std::mem::size_of::<GraphSlots<u64>>(),
        std::mem::size_of::<usize>(),
        "GraphSlots must stay a thin pointer so Binding does not grow"
    );
    // singleton allocates only Arc<str> + Arc<T> + Arc<SlotStorage> (no inner Vec).
    let guard = AllocGuard::start_all();
    let mut unique = GraphSlots::singleton("person", 10u64);
    let (calls, reallocs) = guard.finish();
    assert_eq!(
        calls, 3,
        "singleton should take Arc<str> + Arc<T> + Arc<[Slot; 1]>"
    );
    assert_eq!(reallocs, 0);

    // Replacing an existing slot when uniquely owned updates in place (only Arc<T>).
    let key = String::from("person");
    let guard = AllocGuard::start_all();
    assert_eq!(unique.insert(key, 20), Some(10));
    let (calls, reallocs) = guard.finish();
    assert_eq!(calls, 1, "unique replace should allocate only Arc<T>");
    assert_eq!(reallocs, 0);

    // Replacing an existing slot when shared builds one Arc<[Slot]> + Arc<T> (reusing Arc<str>).
    let mut shared = unique.clone();
    let key = String::from("person");
    let guard = AllocGuard::start_all();
    assert_eq!(shared.insert(key, 30), Some(20));
    let (calls, reallocs) = guard.finish();
    assert_eq!(
        calls, 2,
        "shared replace should allocate only Arc<[Slot]> + Arc<T>"
    );
    assert_eq!(reallocs, 0);
    assert_eq!(unique.get("person"), Some(&20));
    assert_eq!(shared.get("person"), Some(&30));

    // Inserting a second slot builds Arc<[Slot; 2]> directly (no Vec grow/realloc).
    let key = String::from("friend");
    let guard = AllocGuard::start_all();
    assert_eq!(shared.insert(key, 40), None);
    let (calls, reallocs) = guard.finish();
    assert_eq!(
        calls, 3,
        "shared insert of new key should allocate only Arc<str> + Arc<T> + Arc<[Slot; 2]>"
    );
    assert_eq!(reallocs, 0);
    assert_eq!(shared.keys().collect::<Vec<_>>(), vec!["friend", "person"]);
}
