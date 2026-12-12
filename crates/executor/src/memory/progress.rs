// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

//! Plan-derived startup minima, distinct from full work-area estimates.

use super::*;
use crate::binding::Binding;
use hawdb_qos::unstable::{ElasticMemoryError, ElasticMemoryPolicy};

/// Known simultaneously live startup workspace for a single execution lane.
/// Row/key/path payloads remain data dependent and require ordinary admission.
/// This is not a guarantee that an arbitrary query completes at its floor.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ExecutionMemoryRequirements {
    startup_bytes: u64,
    configured_limit_bytes: u64,
    spill_workspace_bytes: u64,
}

impl ExecutionMemoryRequirements {
    pub fn startup_bytes(self) -> u64 {
        self.startup_bytes
    }

    /// Additional desired workspace for fixed-buffer spill paths. It is a
    /// target, not a prerequisite for tiny queries that never need to spill.
    pub fn spill_workspace_bytes(self) -> u64 {
        self.spill_workspace_bytes
    }

    /// Derives a query policy without widening any configured hard ceiling.
    /// The initial target may be smaller than the known floor; it is raised
    /// only to that floor, never to the full configured batch/work-area size.
    pub fn policy(
        self,
        initial: NonZeroU64,
        hard: NonZeroU64,
    ) -> std::result::Result<ElasticMemoryPolicy, ElasticMemoryError> {
        let hard = hard.get().min(self.configured_limit_bytes);
        let floor = self.startup_bytes.max(1);
        if floor > hard || initial.get() > hard {
            return Err(ElasticMemoryError::InvalidPolicy);
        }
        ElasticMemoryPolicy::new(
            NonZeroU64::new(floor).unwrap(),
            NonZeroU64::new(initial.get().max(floor)).unwrap(),
            NonZeroU64::new(hard).unwrap(),
        )
    }
}

/// Inspect the physical plan used for execution, rather than the query text.
/// Binary build/probe children run in separate phases; the parent's retained
/// state overlaps the larger child path. Fixed external-read contracts remain
/// fully reserved because their providers do not implement elastic workspace.
pub fn execution_memory_requirements(
    plan: &PhysicalPlan,
    memory: &ExecutionMemoryConfig,
) -> ExecutionMemoryRequirements {
    let (startup_bytes, spill_workspace_bytes) = requirements(plan, memory);
    ExecutionMemoryRequirements {
        startup_bytes,
        spill_workspace_bytes,
        configured_limit_bytes: usize_to_u64(memory.query_memory_bytes.get()),
    }
}

fn requirements(plan: &PhysicalPlan, memory: &ExecutionMemoryConfig) -> (u64, u64) {
    if matches!(plan, PhysicalPlan::EmptyExec) {
        return (0, 0);
    }
    let (mut startup, mut spill) = match plan.children() {
        PlanChildren::None => (0, 0),
        PlanChildren::Unary(child) => requirements(child, memory),
        PlanChildren::Binary(left, right) => {
            let left = requirements(left, memory);
            let right = requirements(right, memory);
            (left.0.max(right.0), left.1.max(right.1))
        }
    };
    // Each live pipeline edge needs one binding slot. Variable-size contents
    // are admitted by the actual producer before constructing the next row.
    let slot = usize_to_u64(size_of::<Binding>());
    startup = startup.saturating_add(slot);
    if retains_blocking_state(plan) {
        startup = startup.saturating_add(slot);
    }
    if matches!(plan, PhysicalPlan::SourceSegmentScan { .. }) {
        startup = startup.saturating_add(SOURCE_SEGMENT_SCAN_MAX_WAVE_BYTES);
    }
    match plan {
        PhysicalPlan::VectorIndexScan(_) => {
            startup = startup.saturating_add(
                usize_to_u64(memory.blocking_operator_bytes.get()).saturating_mul(2),
            );
        }
        PhysicalPlan::VectorSeedScan {
            resource_profile, ..
        }
        | PhysicalPlan::TextSeedScan {
            resource_profile, ..
        } => {
            startup = startup.saturating_add(usize_to_u64(
                external_read_memory_budget(*resource_profile, memory).reserved_bytes(),
            ));
        }
        PhysicalPlan::SortExec { .. }
        | PhysicalPlan::AggregateExec { .. }
        | PhysicalPlan::DistinctExec { .. }
        | PhysicalPlan::HashJoinExec { .. }
        | PhysicalPlan::NodeCartesianProductExec { .. } => {
            // A two-input merge and its output writer; encoded sort may use
            // smaller buffers, whereas fixed-buffer paths need this workspace.
            let streams = 3 * crate::spill::SPILL_IO_BUFFER_BYTES
                + 2 * size_of::<crate::spill::SpillReader>()
                + size_of::<crate::spill::SpillWriter>();
            spill = spill.saturating_add(usize_to_u64(streams));
        }
        _ => {}
    }
    (startup, spill)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn scan() -> PhysicalPlan {
        PhysicalPlan::SeqNodeScan {
            variable: "n".into(),
            label: "Node".into(),
        }
    }

    #[test]
    fn startup_does_not_prepay_full_batch_or_blocking_caps() {
        let memory = ExecutionMemoryConfig::default();
        let plan = PhysicalPlan::SortExec {
            items: vec![],
            input: Box::new(scan()),
        };
        let need = execution_memory_requirements(&plan, &memory);
        assert_eq!(need.startup_bytes(), (3 * size_of::<Binding>()) as u64);
        assert!(need.startup_bytes() < memory.batch_payload_bytes.get() as u64);
        assert!(need.spill_workspace_bytes() >= 3 * crate::spill::SPILL_IO_BUFFER_BYTES as u64);
        let floor = NonZeroU64::new(need.startup_bytes()).unwrap();
        assert!(need.policy(NonZeroU64::new(1).unwrap(), floor).is_ok());
        assert!(need
            .policy(floor, NonZeroU64::new(floor.get() - 1).unwrap())
            .is_err());
    }

    #[test]
    fn parent_state_overlaps_the_larger_child_phase() {
        let memory = ExecutionMemoryConfig::default();
        let left = PhysicalPlan::SortExec {
            items: vec![],
            input: Box::new(scan()),
        };
        let left_need = execution_memory_requirements(&left, &memory);
        let plan = PhysicalPlan::NodeCartesianProductExec {
            left: Box::new(left),
            right: Box::new(scan()),
        };
        let need = execution_memory_requirements(&plan, &memory);
        assert_eq!(
            need.startup_bytes(),
            left_need.startup_bytes() + (2 * size_of::<Binding>()) as u64
        );
        assert_eq!(
            need.spill_workspace_bytes(),
            2 * left_need.spill_workspace_bytes()
        );
    }

    #[test]
    fn fixed_external_wave_and_configured_query_cap_remain_authoritative() {
        let mut memory = ExecutionMemoryConfig::default();
        let plan = PhysicalPlan::SourceSegmentScan {
            variable: "n".into(),
            predicate: hawdb_plan_cypher::Predicate::ConstantBool(true),
        };
        let need = execution_memory_requirements(&plan, &memory);
        assert!(need.startup_bytes() >= SOURCE_SEGMENT_SCAN_MAX_WAVE_BYTES);
        memory.query_memory_bytes = NonZeroUsize::new(128).unwrap();
        let need = execution_memory_requirements(&plan, &memory);
        assert!(need
            .policy(
                NonZeroU64::new(1).unwrap(),
                NonZeroU64::new(u64::MAX).unwrap()
            )
            .is_err());
    }
}
