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

use hawdb_core::{HawDBError, ResourceBudgetOption};
use hawdb_executor::{QueryMemoryClass, QueryMemoryLedger};
use std::alloc::{GlobalAlloc, Layout, System};
use std::cell::Cell;
use std::num::NonZeroUsize;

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
fn static_account_registration_is_zero_allocation_and_preserves_owner_label() {
    let budget = NonZeroUsize::new(1024).unwrap();
    let ledger = QueryMemoryLedger::new(budget);

    let guard = AllocGuard::start_all();
    assert_eq!(ledger.query_budget_bytes(), budget);
    let a = ledger.account_static(QueryMemoryClass::PipelineBatch, "static-owner", budget);
    let b = ledger.account_static_with_budget_option(
        QueryMemoryClass::BlockingState,
        "static-blocking",
        NonZeroUsize::new(64).unwrap(),
        ResourceBudgetOption::ExecutionMemoryConfigBlockingOperatorBytes,
    );
    let (calls, bytes) = guard.finish();
    assert_eq!(
        (calls, bytes),
        (0, 0),
        "static account registration must perform zero heap allocations, got {calls} calls ({bytes} bytes)"
    );

    assert!(a.reserve(16).is_ok());
    let err = b.reserve(128).unwrap_err();
    match err {
        HawDBError::ResourceBudgetExceeded(detail) => {
            assert_eq!(detail.owner, "static-blocking");
            assert_eq!(detail.budget, 64);
        }
        other => panic!("expected ResourceBudgetExceeded, got {other:?}"),
    }
    assert_eq!(ledger.snapshot().account_count, 2);
}
