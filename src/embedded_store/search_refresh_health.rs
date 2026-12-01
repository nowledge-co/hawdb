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

//! Health of incremental search reader refreshes (#2117).
//!
//! A failed refresh keeps the previous immutable reader serving search and is
//! recorded for `runtime_status()`; a successful one clears the record.

use super::*;

impl EmbeddedStore {
    /// Records the outcome of one incremental reader refresh and returns it.
    pub(super) fn record_search_projection_refresh(&mut self, result: Result<()>) -> Result<()> {
        let error = match result {
            Ok(()) => {
                self.search_projection_refresh_failure = None;
                return Ok(());
            }
            Err(error) => error,
        };
        let serving_generation = self
            .out_of_core_search_projection
            .as_ref()
            .map_or(0, |projection| projection.reader.generation());
        let failed_at_unix_ms = crate::time::SystemTime::now()
            .duration_since(crate::time::UNIX_EPOCH)
            .map_or(0, |elapsed| {
                u64::try_from(elapsed.as_millis()).unwrap_or(u64::MAX)
            });
        let consecutive_failures = self
            .search_projection_refresh_failure
            .as_ref()
            .map_or(0, |failure| failure.consecutive_failures)
            .saturating_add(1);
        self.search_projection_refresh_failure = Some(SearchProjectionRefreshFailure {
            code: error.code().to_string(),
            message: error.to_string(),
            failed_at_unix_ms,
            consecutive_failures,
            serving_generation,
        });
        Err(error)
    }
}

/// Test hook: the next incremental reader refreshes on this thread fail with
/// the given error before reading anything.
#[cfg(test)]
pub(super) mod refresh_fault {
    use crate::HawDBError;
    use std::cell::RefCell;

    thread_local! {
        static FAULTS: RefCell<Vec<HawDBError>> = const { RefCell::new(Vec::new()) };
    }

    pub(crate) fn fail_next_refresh(error: HawDBError) {
        FAULTS.with(|faults| faults.borrow_mut().push(error));
    }

    pub(crate) fn take() -> Option<HawDBError> {
        FAULTS.with(|faults| faults.borrow_mut().pop())
    }
}
