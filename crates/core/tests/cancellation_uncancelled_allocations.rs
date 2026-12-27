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

use hawdb_core::{RuntimeCancellationToken, RuntimeTaskContext};
use std::alloc::{GlobalAlloc, Layout, System};
use std::cell::Cell;
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Waker};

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
fn uncancelled_token_is_zero_alloc_niche_sized_and_never_poisons_default() {
    assert_eq!(
        std::mem::size_of::<RuntimeCancellationToken>(),
        std::mem::size_of::<Arc<()>>(),
    );
    let mut cx = Context::from_waker(Waker::noop());

    let guard = AllocGuard::start_all();
    let token = RuntimeCancellationToken::uncancelled();
    let task = RuntimeTaskContext::without_deadline(token.clone());
    assert!(!token.cancel());
    assert!(!token.cancel_for_resource_exhaustion());
    assert!(!token.is_cancelled());
    assert!(task.checkpoint().is_ok());
    {
        let mut fut = std::pin::pin!(token.cancelled());
        assert!(Pin::new(&mut fut).poll(&mut cx).is_pending());
    }
    drop(task);
    drop(token);
    let (calls, bytes) = guard.finish();
    assert_eq!(
        (calls, bytes),
        (0, 0),
        "uncancelled token lifecycle must perform zero heap allocations, got {calls} calls ({bytes} bytes)"
    );

    // Child of an uncancelled token is independently cancellable.
    let parent = RuntimeCancellationToken::uncancelled();
    let child = parent.child();
    assert!(child.cancel());
    assert!(child.is_cancelled());
    assert!(!parent.is_cancelled());

    // Default tokens keep their existing cancellable contract.
    let default_task = RuntimeTaskContext::default();
    assert!(default_task.cancellation().cancel());
    assert!(default_task.cancellation().is_cancelled());
}
