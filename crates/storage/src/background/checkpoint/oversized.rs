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

//! Canonical records larger than one segment (#2081). The working-memory
//! floor excludes them; the writer admits their extra memory on demand.

use hawdb_core::RuntimeMemoryError;
use std::fmt::{Display, Formatter};
use std::sync::Mutex;

/// One canonical record larger than the target segment, and the advance
/// admission of the memory it needs: its encoded payload and an exactly
/// sized segment buffer.
#[non_exhaustive]
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CheckpointOversizedRecord {
    /// `"node"` or `"relationship"`.
    pub kind: &'static str,
    /// The node or relationship id.
    pub id: u64,
    /// Encoded record bytes, framing included.
    pub record_bytes: u64,
    /// The segment target the record exceeds.
    pub target_segment_bytes: u64,
    /// Working memory the record needs: its payload and its buffer.
    pub needed_bytes: u64,
    /// Bytes admitted beyond what the up-front floor already covered.
    pub admitted_bytes: u64,
    /// The governor's refusal, if the advance admission was refused. A
    /// retryable refusal means other work holds the memory; a non-retryable
    /// one means the floor plus the extra memory exceed the capacity.
    pub refusal: Option<RuntimeMemoryError>,
}

impl Display for CheckpointOversizedRecord {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> std::fmt::Result {
        write!(
            formatter,
            "canonical {} {} record of {} bytes exceeds the {}-byte segment target and needs {} bytes of checkpoint working memory",
            self.kind, self.id, self.record_bytes, self.target_segment_bytes, self.needed_bytes
        )?;
        match self.refusal {
            None => write!(
                formatter,
                "; {} bytes admitted beyond the floor",
                self.admitted_bytes
            ),
            Some(refusal) => write!(
                formatter,
                "; refused ({}): {refusal}",
                if matches!(
                    refusal,
                    RuntimeMemoryError::AdmissionDenied {
                        retryable: false,
                        ..
                    } | RuntimeMemoryError::ReservationExceeded { .. }
                ) {
                    "not retryable"
                } else {
                    "retryable"
                }
            ),
        }
    }
}

/// Counts oversized records seen by the checkpoints that share it and keeps
/// the latest. Hosts read it through the automatic checkpoint report.
#[doc(hidden)]
#[derive(Debug, Default)]
pub struct CheckpointOversizedRecordLog {
    state: Mutex<(u64, Option<CheckpointOversizedRecord>)>,
}

impl CheckpointOversizedRecordLog {
    pub(crate) fn record(&self, record: CheckpointOversizedRecord) {
        let mut state = self.state.lock().unwrap_or_else(|error| error.into_inner());
        state.0 += 1;
        state.1 = Some(record);
    }

    /// Oversized records seen, including refused ones, and the latest.
    pub fn snapshot(&self) -> (u64, Option<CheckpointOversizedRecord>) {
        self.state
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .clone()
    }
}
