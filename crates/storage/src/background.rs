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

//! Storage-owned admission boundary for optional background maintenance.

use std::fmt::Debug;

mod checkpoint;
mod explicit;
#[cfg(test)]
pub(crate) use checkpoint::charge_tests as checkpoint_charge_tests;
#[cfg(test)]
pub(crate) use checkpoint::tests::rebinds as checkpoint_rebinds;
#[cfg(test)]
pub(crate) use checkpoint::tests::CheckpointWorkProbe;
#[doc(hidden)]
pub use checkpoint::{
    attributed_live_bytes, CheckpointChargeLedger, CheckpointChargeScaling, CheckpointChargeScope,
    CheckpointChargeSource, CheckpointChargeTotals, CheckpointMemoryCharge,
    CheckpointOperationError, CheckpointOversizedRecord, CheckpointOversizedRecordLog,
    CheckpointServedCharges, CheckpointSharedBytes, CheckpointText, CheckpointUnitBatchStats,
    CheckpointWorkContext, CheckpointWorkError, CHECKPOINT_UNITS_PER_ADMISSION,
    CHECKPOINT_UNITS_PER_GROUP, CHECKPOINT_UNIT_GROUP_TIME_CAP,
};
pub(crate) use checkpoint::{
    checkpoint_decode_allocation, CheckpointBytes, CheckpointDecodeContext, CheckpointVectorPush,
    CheckpointWorkUnit,
};
/// Unstable diagnostics for benchmarks; no compatibility guarantee.
#[doc(hidden)]
pub mod unstable {
    pub use super::checkpoint::{
        checkpoint_unit_group_stats, CheckpointUnitGroupStats, CHECKPOINT_GROUP_HOLD_BUCKETS,
    };
}
pub(crate) use checkpoint::{decode_vector, validate_vector};
pub(crate) use checkpoint::{reserve_checkpoint_vector, CheckpointSharedValues, CheckpointValues};
pub(crate) use checkpoint::{
    CheckpointAllocationLookup, CheckpointAllocationOwner, CheckpointAllocationToken,
};
#[doc(hidden)]
pub use explicit::{
    admit_explicit_maintenance, checkpoint_memory_refusal, classify_explicit_checkpoint,
    explicit_checkpoint_floor_refusal, explicit_maintenance_wait, explicit_work_task,
    CallerPermitCheckpointWork, CheckpointMemoryMeter, ExplicitCheckpointAdmission,
    EXPLICIT_CHECKPOINT_FLOOR_BEYOND_OWNER_BYTES, EXPLICIT_CHECKPOINT_OWNER_MEMORY_BYTES,
    EXPLICIT_CHECKPOINT_PLANNING_MEMORY_BYTES, EXPLICIT_CHECKPOINT_WORKING_MEMORY_FLOOR_BYTES,
};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct BackgroundWorkRequest {
    pub cpu_slots: usize,
    pub memory_bytes: u64,
    pub io_slots: usize,
}

/// An explicitly implemented resource lease for admitted background work.
/// Implementations must retain their reservation until this value is dropped.
/// Providers may implement this trait without depending on a particular governor.
///
/// Arbitrary values are not permits:
///
/// ```compile_fail
/// use hawdb_storage::background::BackgroundWorkPermit;
/// let permit: Box<dyn BackgroundWorkPermit> = Box::new(());
/// ```
pub trait BackgroundWorkPermit: Debug + Send {}

pub trait BackgroundWorkAdmission: Debug + Send + Sync {
    fn try_admit(
        &self,
        request: BackgroundWorkRequest,
    ) -> std::result::Result<Box<dyn BackgroundWorkPermit>, String>;

    /// The runtime governor behind this admission, when there is one.
    /// Explicit checkpoint and compaction admit through it directly (#2070).
    fn runtime_governor(&self) -> Option<&hawdb_qos::RuntimeGovernor> {
        None
    }
}
