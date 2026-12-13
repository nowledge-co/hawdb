// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

use hawdb::experimental::{ElasticQueryReport, ElasticSpillCounters};
use serde_json::{json, Value};

pub fn report(report: ElasticQueryReport) -> Value {
    let memory = report.memory.map(|memory| {
        json!({
            "peak_used_bytes":memory.memory.peak_bytes,
            "peak_grant_bytes":memory.diagnostics.peak_grant_bytes,
            "initial_grant_bytes":memory.diagnostics.initial_grant_bytes,
            "released_grant_bytes":memory.diagnostics.released_grant_bytes,
            "retained_charge_bytes":memory.retained_charge_bytes,
            "queue_ns":memory.diagnostics.queue_duration.as_nanos(),
            "reclaim_requested_bytes":memory.events.reclaim_requested_bytes,
            "donor_released_bytes":memory.events.donor_released_bytes,
            "reclaim_ns":memory.events.reclaim_duration.as_nanos(),
            "reclaim_attempts":memory.events.reclaim_attempts,
            "reclaim_callback_passes":memory.events.reclaim_callback_passes,
            "recovered_retries":memory.events.recovered_retries,
            "benefit_observations":memory.events.benefit_observations,
            "benefit_target_increases":memory.events.benefit_target_increases,
            "completed_spill_trackers":memory.events.completed_spill_trackers,
            "logical_spill_bytes":memory.events.logical_spill_bytes,
            "spill_runs":memory.events.spill_runs,
            "completed_compaction_passes":memory.events.completed_compaction_passes,
            "interrupted_compaction_passes":memory.events.interrupted_compaction_passes,
            "spill_attribution": {
                "operators": memory.spill_attribution.operators.iter().flatten().map(|entry| json!({
                    "operator": entry.operator,
                    "counters": spill_counters(entry.counters),
                })).collect::<Vec<_>>(),
                "overflow": spill_counters(memory.spill_attribution.overflow),
            },
            "hard_refusals":memory.events.hard_limit_refusals,
            "capacity_refusals":memory.events.capacity_refusals,
            "governor_refusals":memory.events.governor_refusals,
        })
    });
    let execution = report.execution.map(|execution| {
        json!({
            "planned_blocking_operators":execution.blocking_operator_kinds,
            "query_ledger_peak_bytes":execution.pipeline.query_memory_peak_bytes,
            "operators":execution.operators.iter().map(|operator| json!({
                "operator":operator.operator,
                "peak_tracked_bytes":operator.peak_tracked_bytes,
                "input_rows":operator.input_rows,
                "replay_rows":operator.replay_rows,
                "repartitions":operator.repartitions,
                "logical_spill_bytes":operator.spilled_bytes,
                "spill_runs":operator.spill_run_count,
            })).collect::<Vec<_>>()
        })
    });
    json!({"outcome":format!("{:?}",report.outcome), "memory":memory, "execution":execution})
}

fn spill_counters(counters: ElasticSpillCounters) -> Value {
    json!({
        "settled_trackers": counters.settled_trackers,
        "logical_bytes": counters.logical_bytes,
        "created_runs": counters.created_runs,
        "completed_compaction_passes": counters.completed_compaction_passes,
        "interrupted_compaction_passes": counters.interrupted_compaction_passes,
    })
}
