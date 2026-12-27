// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

//! Native test-only allocation counter scoped to the calling thread.

use std::alloc::{GlobalAlloc, Layout, System};
use std::cell::Cell;

thread_local! {
    static OBSERVING: Cell<bool> = const { Cell::new(false) };
    static ALLOCATED_BYTES: Cell<usize> = const { Cell::new(0) };
    static DEALLOCATED_BYTES: Cell<usize> = const { Cell::new(0) };
}

struct TestAllocator;

fn observe(size: usize, allocated: bool) {
    let _ = OBSERVING.try_with(|active| {
        if !active.get() {
            return;
        }
        if allocated {
            let _ = ALLOCATED_BYTES.try_with(|cell| cell.set(cell.get().saturating_add(size)));
        } else {
            let _ = DEALLOCATED_BYTES.try_with(|cell| cell.set(cell.get().saturating_add(size)));
        }
    });
}

// SAFETY: every operation forwards the original valid layout and pointer to
// `System`. Accounting uses allocation-free TLS cells and never alters results.
unsafe impl GlobalAlloc for TestAllocator {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        // SAFETY: `GlobalAlloc` callers supply a valid non-zero layout.
        let pointer = unsafe { System.alloc(layout) };
        if !pointer.is_null() {
            observe(layout.size(), true);
        }
        pointer
    }

    unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
        // SAFETY: `GlobalAlloc` callers supply a valid non-zero layout.
        let pointer = unsafe { System.alloc_zeroed(layout) };
        if !pointer.is_null() {
            observe(layout.size(), true);
        }
        pointer
    }

    unsafe fn realloc(&self, pointer: *mut u8, layout: Layout, size: usize) -> *mut u8 {
        // SAFETY: callers supply a live `System` pointer, original layout, and valid size.
        let result = unsafe { System.realloc(pointer, layout, size) };
        if !result.is_null() {
            observe(layout.size(), false);
            observe(size, true);
        }
        result
    }

    unsafe fn dealloc(&self, pointer: *mut u8, layout: Layout) {
        // SAFETY: callers supply a live `System` pointer and its original layout.
        unsafe { System.dealloc(pointer, layout) };
        observe(layout.size(), false);
    }
}

#[global_allocator]
static ALLOCATOR: TestAllocator = TestAllocator;

/// Starts observing `System` allocator layout bytes on the calling thread.
/// Must be dropped on the same thread.
pub(crate) struct ThreadAllocationGuard(std::marker::PhantomData<std::rc::Rc<()>>);

impl ThreadAllocationGuard {
    pub(crate) fn start() -> Self {
        ALLOCATED_BYTES.with(|cell| cell.set(0));
        DEALLOCATED_BYTES.with(|cell| cell.set(0));
        OBSERVING.with(|cell| {
            assert!(!cell.replace(true), "nested allocation observation");
        });
        Self(std::marker::PhantomData)
    }

    pub(crate) fn allocated_bytes(&self) -> usize {
        ALLOCATED_BYTES.with(Cell::get)
    }

    pub(crate) fn live_bytes(&self) -> isize {
        let allocated = ALLOCATED_BYTES.with(Cell::get) as isize;
        let deallocated = DEALLOCATED_BYTES.with(Cell::get) as isize;
        allocated.saturating_sub(deallocated)
    }
}

impl Drop for ThreadAllocationGuard {
    fn drop(&mut self) {
        let _ = OBSERVING.try_with(|cell| cell.set(false));
    }
}
