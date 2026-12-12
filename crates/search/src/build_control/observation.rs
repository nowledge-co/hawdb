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

//! Count actual cooperative checks on the current test thread only.

use hawdb_core::RuntimeCancellationToken;
use std::cell::{Cell, RefCell};

thread_local! {
    static CALLS: Cell<Option<usize>> = const { Cell::new(None) };
    static CANCEL: RefCell<Option<(usize, RuntimeCancellationToken)>> = const { RefCell::new(None) };
}

pub(super) fn record() {
    CALLS.with(|calls| calls.set(calls.get().map(|count| count + 1)));
    CANCEL.with(|cancel| {
        let mut cancel = cancel.borrow_mut();
        if let Some((remaining, token)) = cancel.as_mut() {
            *remaining -= 1;
            if *remaining == 0 {
                token.cancel();
                *cancel = None;
            }
        }
    });
}

pub(crate) fn measure<T>(work: impl FnOnce() -> T) -> (T, usize) {
    struct Restore(Option<usize>);
    impl Drop for Restore {
        fn drop(&mut self) {
            CALLS.set(self.0);
        }
    }
    let _restore = Restore(CALLS.replace(Some(0)));
    let result = work();
    (result, CALLS.get().expect("active checkpoint observation"))
}

/// Inject cancellation at an actual cooperative boundary on this test thread.
pub(crate) fn cancel_after<T>(
    checks: usize,
    token: RuntimeCancellationToken,
    work: impl FnOnce() -> T,
) -> T {
    assert!(checks > 0);
    struct Restore(Option<(usize, RuntimeCancellationToken)>);
    impl Drop for Restore {
        fn drop(&mut self) {
            CANCEL.with(|cancel| *cancel.borrow_mut() = self.0.take());
        }
    }
    let _restore = Restore(CANCEL.with(|cancel| cancel.replace(Some((checks, token)))));
    work()
}
