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

//! Seeded randomized power-loss cascade and full-disk (`ENOSPC`) recovery
//! verification.
//!
//! Fast fixed-seed smoke tests run in ordinary PR CI (`hawdb_storage_tests`);
//! the ignored `randomized_durability_campaign` entrypoint runs deep
//! rotating-seed batches via `make fuzz-durability` and Prow's daily fuzz job.

use super::{
    set_wal_append_failpoint, Catalog, DurabilityPolicy, GraphStore, Value, WalAppendFailure,
    WalReplayConfig,
};
use crate::error::HawDBError;
use crate::file_descriptors::ProjectFileDescriptors;
use crate::power_loss::image::{CrashPlan, ImageLimits, PersistOperation};
use crate::power_loss::PowerLossModel;
use crate::pressure::DiskCapacityPolicy;
use hawdb_core::error::{DiskCapacityErrorKind, DiskCapacityRecovery};
use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};

const PROTOCOL: &str = "hawdb-durability-randomized-fuzz-v1";
const DEFAULT_CAMPAIGN_SEED: u64 = 7;
const DEFAULT_CAMPAIGN_CASES: usize = 64;

#[derive(Debug, Clone)]
struct SplitMix64(u64);

impl SplitMix64 {
    fn new(seed: u64) -> Self {
        Self(seed.wrapping_add(0x9e37_79b9_7f4a_7c15))
    }

    fn next_u64(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        z ^ (z >> 31)
    }

    fn next_usize(&mut self, upper_exclusive: usize) -> usize {
        debug_assert!(upper_exclusive > 0);
        (self.next_u64() as usize) % upper_exclusive
    }

    fn next_bool(&mut self) -> bool {
        (self.next_u64() & 1) == 1
    }

    fn shuffle<T>(&mut self, slice: &mut [T]) {
        for i in (1..slice.len()).rev() {
            let j = self.next_usize(i + 1);
            slice.swap(i, j);
        }
    }
}

fn mix_seed(campaign_seed: u64, case_index: usize) -> u64 {
    let mut rng = SplitMix64::new(campaign_seed ^ ((case_index as u64).wrapping_mul(0x517c_c1b7)));
    rng.next_u64()
}

fn unique_dir(prefix: &str) -> PathBuf {
    static NEXT: AtomicU64 = AtomicU64::new(0);
    std::env::temp_dir().join(format!(
        "hawdb-rand-durability-{prefix}-{}-{}",
        std::process::id(),
        NEXT.fetch_add(1, Ordering::Relaxed)
    ))
}

struct DirGuard(PathBuf);

impl Drop for DirGuard {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

type LogicalState = BTreeMap<i64, i64>;

fn observe_logical_state(store: &GraphStore, catalog: &Catalog) -> Result<LogicalState, String> {
    let Some(label) = catalog.label_id("Item") else {
        return Ok(BTreeMap::new());
    };
    let mut observed = BTreeMap::new();
    for node in store.scan_nodes(Some(label)) {
        let key = match node.properties.get("k") {
            Some(Value::Int(k)) => *k,
            other => {
                return Err(format!(
                    "node {:?} missing integer key k: {other:?}",
                    node.id
                ));
            }
        };
        let value = match node.properties.get("v") {
            Some(Value::Int(v)) => *v,
            other => {
                return Err(format!(
                    "node {:?} missing integer value v: {other:?}",
                    node.id
                ));
            }
        };
        if observed.insert(key, value).is_some() {
            return Err(format!(
                "duplicate logical key {key} observed after recovery"
            ));
        }
    }
    Ok(observed)
}

fn find_node_by_key(
    store: &GraphStore,
    catalog: &Catalog,
    target_key: i64,
) -> Option<crate::NodeId> {
    let label = catalog.label_id("Item")?;
    store.scan_nodes(Some(label)).find_map(|node| {
        matches!(node.properties.get("k"), Some(Value::Int(k)) if *k == target_key)
            .then_some(node.id)
    })
}

fn apply_random_mutation(
    rng: &mut SplitMix64,
    store: &mut GraphStore,
    catalog: &mut Catalog,
    state: &mut LogicalState,
    next_key: &mut i64,
    step_value: i64,
) -> Result<String, HawDBError> {
    let action = if state.is_empty() {
        0
    } else {
        rng.next_usize(4)
    };
    match action {
        0 | 1 => {
            let key = *next_key;
            let props = BTreeMap::from([
                ("k".to_string(), Value::Int(key)),
                ("v".to_string(), Value::Int(step_value)),
            ]);
            store.create_node(catalog, "Item", props)?;
            *next_key += 1;
            state.insert(key, step_value);
            Ok(format!("create(k={key},v={step_value})"))
        }
        2 => {
            let keys: Vec<i64> = state.keys().copied().collect();
            let key = keys[rng.next_usize(keys.len())];
            let node_id =
                find_node_by_key(store, catalog, key).expect("oracle key must exist in live store");
            store.set_node_properties_by_ids(
                catalog,
                &[node_id],
                &[crate::mutation::NodeSetAssignment {
                    property: "v".to_string(),
                    value: crate::mutation::NodeSetValue::Value(Value::Int(step_value)),
                }],
            )?;
            state.insert(key, step_value);
            Ok(format!("update(k={key},v={step_value})"))
        }
        _ => {
            let keys: Vec<i64> = state.keys().copied().collect();
            let key = keys[rng.next_usize(keys.len())];
            let node_id =
                find_node_by_key(store, catalog, key).expect("oracle key must exist in live store");
            store.delete_node_ids_counted(
                catalog,
                &[node_id],
                true,
                crate::mutation::MutationLimits::default(),
            )?;
            state.remove(&key);
            Ok(format!("delete(k={key})"))
        }
    }
}

fn random_crash_plan(
    rng: &mut SplitMix64,
    snapshot: &crate::power_loss::PowerLossSnapshot,
    wal_relative_path: &Path,
) -> (String, CrashPlan) {
    let persist_all = snapshot.persist_all_plan();
    if persist_all.persistence.is_empty() {
        return ("lose_all(empty)".to_string(), CrashPlan::default());
    }
    match rng.next_usize(4) {
        0 => ("lose_all".to_string(), CrashPlan::default()),
        1 => ("persist_all".to_string(), persist_all),
        2 => {
            let mut ops = persist_all.persistence;
            rng.shuffle(&mut ops);
            let keep = rng.next_usize(ops.len() + 1);
            ops.truncate(keep);
            (
                format!("shuffled_subset(keep={keep})"),
                CrashPlan { persistence: ops },
            )
        }
        _ => {
            if let Ok(writes) = snapshot.uncovered_writes(wal_relative_path)
                && !writes.is_empty()
            {
                let chosen = &writes[rng.next_usize(writes.len())];
                if chosen.length > 1 {
                    let cut = match rng.next_usize(3) {
                        0 => (chosen.length / 2).max(1),
                        1 => 512.min(chosen.length - 1),
                        _ => (rng.next_usize(chosen.length - 1)) + 1,
                    };
                    let mut ops: Vec<PersistOperation> = persist_all
                        .persistence
                        .into_iter()
                        .filter(|op| {
                            !matches!(op, PersistOperation::Whole(id) if *id == chosen.operation)
                                && rng.next_bool()
                        })
                        .collect();
                    ops.push(PersistOperation::TornWrite {
                        operation: chosen.operation,
                        bytes: 0..cut,
                    });
                    rng.shuffle(&mut ops);
                    return (
                        format!("torn_write(bytes=0..{cut}/len={})", chosen.length),
                        CrashPlan { persistence: ops },
                    );
                }
            }
            let mut ops = persist_all.persistence;
            ops.reverse();
            ("reversed".to_string(), CrashPlan { persistence: ops })
        }
    }
}

fn run_power_loss_cascade_case(case_seed: u64) -> Result<Vec<String>, String> {
    let mut rng = SplitMix64::new(case_seed);
    let mut trace = Vec::new();
    let anchor = DirGuard(unique_dir("cascade-anchor"));
    let db_path = anchor.0.join("db");

    // Seed baseline checkpoint so the active WAL generation has a durable
    // 28-byte header before randomized fault exploration begins.
    let mut current_image = {
        let files = ProjectFileDescriptors::acquire_with_capacity_limit(&anchor.0, 64, true)
            .map_err(|e| format!("acquire anchor descriptors: {e}"))?;
        let model = PowerLossModel::attach(&files, ImageLimits::default())
            .map_err(|e| format!("attach power-loss model: {e}"))?;
        let mut catalog = Catalog::default();
        let mut store = GraphStore::open(&db_path, &mut catalog)
            .map_err(|e| format!("open baseline store: {e}"))?;
        store
            .create_node(
                &mut catalog,
                "Item",
                BTreeMap::from([
                    ("k".to_string(), Value::Int(0)),
                    ("v".to_string(), Value::Int(0)),
                ]),
            )
            .map_err(|e| format!("seed baseline node: {e}"))?;
        store
            .checkpoint(&catalog)
            .map_err(|e| format!("baseline checkpoint: {e}"))?;
        let captured = model
            .capture()
            .map_err(|e| format!("baseline capture: {e}"))?;
        drop(store);
        drop(model);
        drop(files);
        captured
            .crash(&CrashPlan::default())
            .map_err(|e| format!("baseline crash image: {e}"))?
    };

    let mut recovered_state = LogicalState::from([(0, 0)]);
    let mut next_key: i64 = 1;
    let mut step_value: i64 = 1;

    // Two cascading crash-recovery rounds: mutate -> crash #1 -> reopen &
    // resume recording from crash image -> mutate/checkpoint -> crash #2 ->
    // verify oracle + double-reopen stability.
    for round in 0..2 {
        let durability = if rng.next_bool() {
            DurabilityPolicy::SyncOnEveryWrite
        } else {
            DurabilityPolicy::SyncOnCheckpoint
        };
        trace.push(format!("round={round} durability={durability:?}"));

        let round_dir = DirGuard(unique_dir(&format!("cascade-r{round}")));
        current_image
            .materialize(&round_dir.0)
            .map_err(|e| format!("materialize round {round}: {e}"))?;
        let round_db = round_dir.0.join("db");

        let files = ProjectFileDescriptors::acquire_with_capacity_limit(&round_dir.0, 64, true)
            .map_err(|e| format!("acquire round {round} descriptors: {e}"))?;
        let model =
            PowerLossModel::resume_from_image(&files, &current_image, ImageLimits::default())
                .map_err(|e| format!("resume power-loss model round {round}: {e}"))?;

        let mut catalog = Catalog::default();
        let mut store = GraphStore::open_with_durability(&round_db, &mut catalog, durability)
            .map_err(|e| format!("open round {round} store: {e}"))?;
        let mut live_state = observe_logical_state(&store, &catalog)?;
        if live_state != recovered_state {
            return Err(format!(
                "round {round} resumed state mismatch: expected {recovered_state:?}, got {live_state:?}"
            ));
        }

        let mut history = vec![live_state.clone()];
        let mut sync_floor_index = 0usize;
        let ops_in_round = 2 + rng.next_usize(4);
        for _ in 0..ops_in_round {
            if rng.next_usize(5) == 0 && history.len() > 1 {
                store
                    .checkpoint(&catalog)
                    .map_err(|e| format!("round {round} checkpoint: {e}"))?;
                sync_floor_index = history.len() - 1;
                trace.push("checkpoint()".to_string());
                continue;
            }
            let op_desc = apply_random_mutation(
                &mut rng,
                &mut store,
                &mut catalog,
                &mut live_state,
                &mut next_key,
                step_value,
            )
            .map_err(|e| format!("round {round} mutation: {e}"))?;
            step_value += 1;
            history.push(live_state.clone());
            if durability == DurabilityPolicy::SyncOnEveryWrite {
                sync_floor_index = history.len() - 1;
            }
            trace.push(op_desc);
        }

        let wal_file_name = store
            .durable
            .as_ref()
            .and_then(|d| d.wal_path.file_name())
            .map(|name| PathBuf::from("db").join(name))
            .unwrap_or_else(|| PathBuf::from("db/wal.1.hawdb"));
        let snapshot = model
            .capture()
            .map_err(|e| format!("capture round {round}: {e}"))?;
        drop(store);
        drop(model);
        drop(files);

        let (plan_desc, plan) = random_crash_plan(&mut rng, &snapshot, &wal_file_name);
        trace.push(format!("crash({plan_desc})"));
        let crashed = snapshot
            .crash(&plan)
            .map_err(|e| format!("materialize crash plan round {round}: {e}"))?;

        let verify_dir = DirGuard(unique_dir(&format!("cascade-verify-r{round}")));
        crashed
            .materialize(&verify_dir.0)
            .map_err(|e| format!("materialize verify round {round}: {e}"))?;
        let verify_db = verify_dir.0.join("db");

        let mut verify_catalog = Catalog::default();
        let reopened = GraphStore::open_with_durability(
            &verify_db,
            &mut verify_catalog,
            durability,
        )
        .map_err(|e| {
            format!("reopen after round {round} crash ({plan_desc}) failed: {e}; trace={trace:?}")
        })?;
        let observed = observe_logical_state(&reopened, &verify_catalog)?;
        drop(reopened);

        // Verify recovered state is a valid complete transaction state at or
        // after the durable synchronization floor.
        let matched = history[sync_floor_index..]
            .iter()
            .position(|expected| expected == &observed);
        if matched.is_none() {
            return Err(format!(
                "round {round} oracle mismatch after {plan_desc}: observed={observed:?}, allowed_history={:?}, trace={trace:?}",
                &history[sync_floor_index..]
            ));
        }

        // Reopen a second time to verify recovery is idempotent and durable.
        let mut second_catalog = Catalog::default();
        let second = GraphStore::open_with_durability(&verify_db, &mut second_catalog, durability)
            .map_err(|e| format!("second reopen after round {round} failed: {e}"))?;
        let second_observed = observe_logical_state(&second, &second_catalog)?;
        drop(second);
        if second_observed != observed {
            return Err(format!(
                "round {round} second reopen diverged: first={observed:?}, second={second_observed:?}"
            ));
        }

        recovered_state = observed;
        current_image = crashed;
    }

    Ok(trace)
}

fn run_full_disk_case(case_seed: u64) -> Result<Vec<String>, String> {
    let mut rng = SplitMix64::new(case_seed);
    let mut trace = Vec::new();
    let dir = DirGuard(unique_dir("enospc"));

    let stop_pct = 1 + (rng.next_usize(4) as u8);
    let warning_pct = stop_pct + 1 + (rng.next_usize(4) as u8);
    let recovery_pct = warning_pct + 1 + (rng.next_usize(4) as u8);
    let total_bytes: u64 = 100_000_000;
    let policy = DiskCapacityPolicy::new(stop_pct, warning_pct, recovery_pct, None)
        .map_err(|e| format!("invalid generated policy: {e}"))?;

    let mut catalog = Catalog::default();
    let mut store = GraphStore::open_with_durability_and_replay_config(
        &dir.0,
        &mut catalog,
        DurabilityPolicy::SyncOnEveryWrite,
        WalReplayConfig {
            disk_capacity_policy: Some(policy),
            ..WalReplayConfig::default()
        },
    )
    .map_err(|e| format!("open full-disk store: {e}"))?;

    let set_space = |store: &mut GraphStore, policy_avail: Option<u64>, fs_avail: u64| {
        let durable = store.durable.as_mut().expect("durable store");
        durable.disk_capacity_sample_override =
            Some(policy_avail.map(|bytes| (bytes, total_bytes)));
        durable.set_wal_available_space_override(fs_avail);
    };

    set_space(&mut store, Some(50_000_000), 50_000_000);
    let mut expected = LogicalState::new();
    let mut next_key: i64 = 0;
    let mut step_value: i64 = 1;

    // Seed initial committed item.
    apply_random_mutation(
        &mut rng,
        &mut store,
        &mut catalog,
        &mut expected,
        &mut next_key,
        step_value,
    )
    .map_err(|e| format!("seed initial item: {e}"))?;
    step_value += 1;

    let steps = 8 + rng.next_usize(9);
    for step in 0..steps {
        match rng.next_usize(6) {
            0 => {
                // DiskCapacityPolicy Stopped refusal.
                let below_stop = (u64::from(stop_pct) * total_bytes / 100).saturating_sub(10_000);
                set_space(&mut store, Some(below_stop), 50_000_000);
                let mut shadow = expected.clone();
                let mut shadow_key = next_key;
                let err = apply_random_mutation(
                    &mut rng,
                    &mut store,
                    &mut catalog,
                    &mut shadow,
                    &mut shadow_key,
                    step_value,
                )
                .unwrap_err();
                if !matches!(
                    err,
                    HawDBError::DiskCapacity(ref e)
                        if e.kind == DiskCapacityErrorKind::Admission
                            && e.recovery == DiskCapacityRecovery::RetryAfterSpaceAvailable
                ) {
                    return Err(format!(
                        "step {step}: expected Admission/RetryAfterSpaceAvailable on policy stop, got {err:?}"
                    ));
                }
                if err.sqlstate() != Some("53000") {
                    return Err(format!(
                        "step {step}: expected SQLSTATE 53000, got {:?}",
                        err.sqlstate()
                    ));
                }
                if store.storage_handle_poisoned() || store.writes_fenced().is_some() {
                    return Err(format!("step {step}: policy stop poisoned/fenced handle"));
                }
                trace.push(format!("step={step} policy_stop_refused"));
            }
            1 => {
                // ProbeUnavailable refusal.
                set_space(&mut store, None, 50_000_000);
                let mut shadow = expected.clone();
                let mut shadow_key = next_key;
                let err = apply_random_mutation(
                    &mut rng,
                    &mut store,
                    &mut catalog,
                    &mut shadow,
                    &mut shadow_key,
                    step_value,
                )
                .unwrap_err();
                if !matches!(
                    err,
                    HawDBError::DiskCapacity(ref e)
                        if e.kind == DiskCapacityErrorKind::ProbeUnavailable
                            && e.recovery == DiskCapacityRecovery::RetryAfterSpaceAvailable
                ) {
                    return Err(format!(
                        "step {step}: expected ProbeUnavailable, got {err:?}"
                    ));
                }
                if err.sqlstate() != Some("58030") {
                    return Err(format!(
                        "step {step}: expected SQLSTATE 58030, got {:?}",
                        err.sqlstate()
                    ));
                }
                if store.storage_handle_poisoned() {
                    return Err(format!("step {step}: probe unavailable poisoned handle"));
                }
                trace.push(format!("step={step} probe_unavailable_refused"));
            }
            2 => {
                // FreeSpaceReserve pre-WAL refusal.
                set_space(&mut store, Some(50_000_000), 0);
                let mut shadow = expected.clone();
                let mut shadow_key = next_key;
                let err = apply_random_mutation(
                    &mut rng,
                    &mut store,
                    &mut catalog,
                    &mut shadow,
                    &mut shadow_key,
                    step_value,
                )
                .unwrap_err();
                if !matches!(
                    err,
                    HawDBError::DiskCapacity(ref e)
                        if e.kind == DiskCapacityErrorKind::Admission
                            && e.recovery == DiskCapacityRecovery::RetryAfterSpaceAvailable
                ) {
                    return Err(format!(
                        "step {step}: expected FreeSpaceReserve Admission refusal, got {err:?}"
                    ));
                }
                if store.storage_handle_poisoned() {
                    return Err(format!("step {step}: free space reserve poisoned handle"));
                }
                trace.push(format!("step={step} free_space_reserve_refused"));
            }
            3 => {
                // Partial-write StorageFull rollback on WAL append.
                set_space(&mut store, Some(50_000_000), 50_000_000);
                set_wal_append_failpoint(WalAppendFailure::PartialWrite);
                let mut shadow = expected.clone();
                let mut shadow_key = next_key;
                let err = apply_random_mutation(
                    &mut rng,
                    &mut store,
                    &mut catalog,
                    &mut shadow,
                    &mut shadow_key,
                    step_value,
                )
                .unwrap_err();
                if !matches!(
                    err,
                    HawDBError::DiskCapacity(ref e)
                        if e.kind == DiskCapacityErrorKind::StorageFull
                            && e.recovery == DiskCapacityRecovery::RetryAfterSpaceAvailable
                ) {
                    return Err(format!(
                        "step {step}: expected rolled-back StorageFull, got {err:?}"
                    ));
                }
                if err.sqlstate() != Some("53100") {
                    return Err(format!(
                        "step {step}: expected SQLSTATE 53100, got {:?}",
                        err.sqlstate()
                    ));
                }
                if store.storage_handle_poisoned() || store.writes_fenced().is_some() {
                    return Err(format!(
                        "step {step}: rolled-back partial write poisoned/fenced handle"
                    ));
                }
                trace.push(format!("step={step} wal_partial_write_rolled_back"));
            }
            4 => {
                // Healthy space restoration + checkpoint.
                set_space(&mut store, Some(50_000_000), 50_000_000);
                store
                    .checkpoint(&catalog)
                    .map_err(|e| format!("step {step} checkpoint: {e}"))?;
                trace.push(format!("step={step} checkpoint"));
            }
            _ => {
                // Healthy space restoration + commit.
                set_space(&mut store, Some(50_000_000), 50_000_000);
                let desc = apply_random_mutation(
                    &mut rng,
                    &mut store,
                    &mut catalog,
                    &mut expected,
                    &mut next_key,
                    step_value,
                )
                .map_err(|e| format!("step {step} healthy mutation: {e}"))?;
                step_value += 1;
                trace.push(format!("step={step} {desc}"));
            }
        }

        let live = observe_logical_state(&store, &catalog)?;
        if live != expected {
            return Err(format!(
                "step {step}: live state mismatch: expected={expected:?}, got={live:?}, trace={trace:?}"
            ));
        }
    }

    drop(store);

    // Reopen and verify full durability after all disk-full refusals & rollbacks.
    let mut reopened_catalog = Catalog::default();
    let reopened = GraphStore::open(&dir.0, &mut reopened_catalog)
        .map_err(|e| format!("reopen after full-disk sequence failed: {e}; trace={trace:?}"))?;
    let observed = observe_logical_state(&reopened, &reopened_catalog)?;
    drop(reopened);
    if observed != expected {
        return Err(format!(
            "reopen mismatch after full-disk sequence: expected={expected:?}, got={observed:?}, trace={trace:?}"
        ));
    }
    Ok(trace)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum DurabilityCaseKind {
    PowerLossCascade,
    FullDiskRecovery,
}

impl DurabilityCaseKind {
    const fn as_str(self) -> &'static str {
        match self {
            Self::PowerLossCascade => "power_loss_cascade",
            Self::FullDiskRecovery => "full_disk_recovery",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct ScheduledDurabilityCase {
    campaign_index: usize,
    kind: DurabilityCaseKind,
    case_seed: u64,
}

fn schedule_case(campaign_seed: u64, campaign_index: usize) -> ScheduledDurabilityCase {
    let kind = if campaign_index.is_multiple_of(2) {
        DurabilityCaseKind::PowerLossCascade
    } else {
        DurabilityCaseKind::FullDiskRecovery
    };
    ScheduledDurabilityCase {
        campaign_index,
        kind,
        case_seed: mix_seed(campaign_seed, campaign_index),
    }
}

fn run_scheduled_case(case: ScheduledDurabilityCase) -> Result<Vec<String>, String> {
    match case.kind {
        DurabilityCaseKind::PowerLossCascade => run_power_loss_cascade_case(case.case_seed),
        DurabilityCaseKind::FullDiskRecovery => run_full_disk_case(case.case_seed),
    }
}

fn replay_command(campaign_seed: u64, campaign_index: usize) -> String {
    format!("make fuzz-durability FUZZ_SEED={campaign_seed} FUZZ_CASE_INDEX={campaign_index}")
}

const POWER_LOSS_SMOKE_INDICES: [usize; 6] = [0, 2, 4, 6, 8, 10];
const FULL_DISK_SMOKE_INDICES: [usize; 8] = [1, 3, 5, 7, 9, 11, 13, 15];

#[cfg(test)]
mod tests {
    use super::*;

    /// Verifies that every PR smoke case uses the exact same campaign index,
    /// kind, and derived seed that `make fuzz-durability FUZZ_SEED=...
    /// FUZZ_CASE_INDEX=...` executes on replay.
    #[test]
    fn smoke_indices_replay_identical_kind_and_seed_in_campaign() {
        for &campaign_index in &POWER_LOSS_SMOKE_INDICES {
            let scheduled = schedule_case(DEFAULT_CAMPAIGN_SEED, campaign_index);
            assert_eq!(scheduled.kind, DurabilityCaseKind::PowerLossCascade);
            assert_eq!(
                scheduled.case_seed,
                mix_seed(DEFAULT_CAMPAIGN_SEED, campaign_index)
            );
            let cmd = replay_command(DEFAULT_CAMPAIGN_SEED, scheduled.campaign_index);
            let parsed_index: usize = cmd
                .rsplit("FUZZ_CASE_INDEX=")
                .next()
                .expect("replay command includes FUZZ_CASE_INDEX")
                .parse()
                .expect("numeric campaign index");
            assert_eq!(
                schedule_case(DEFAULT_CAMPAIGN_SEED, parsed_index),
                scheduled
            );
        }
        for &campaign_index in &FULL_DISK_SMOKE_INDICES {
            let scheduled = schedule_case(DEFAULT_CAMPAIGN_SEED, campaign_index);
            assert_eq!(scheduled.kind, DurabilityCaseKind::FullDiskRecovery);
            assert_eq!(
                scheduled.case_seed,
                mix_seed(DEFAULT_CAMPAIGN_SEED, campaign_index)
            );
            let cmd = replay_command(DEFAULT_CAMPAIGN_SEED, scheduled.campaign_index);
            let parsed_index: usize = cmd
                .rsplit("FUZZ_CASE_INDEX=")
                .next()
                .expect("replay command includes FUZZ_CASE_INDEX")
                .parse()
                .expect("numeric campaign index");
            assert_eq!(
                schedule_case(DEFAULT_CAMPAIGN_SEED, parsed_index),
                scheduled
            );
        }
        assert_eq!(
            POWER_LOSS_SMOKE_INDICES.len() + FULL_DISK_SMOKE_INDICES.len(),
            14
        );
    }

    /// Fast deterministic PR-CI smoke over seeded cascading power-loss cuts.
    #[test]
    fn randomized_power_loss_cascade_pr_smoke() {
        for &campaign_index in &POWER_LOSS_SMOKE_INDICES {
            let case = schedule_case(DEFAULT_CAMPAIGN_SEED, campaign_index);
            assert_eq!(case.kind, DurabilityCaseKind::PowerLossCascade);
            if let Err(detail) = run_scheduled_case(case) {
                panic!(
                    "power-loss cascade failed (seed={DEFAULT_CAMPAIGN_SEED}, campaign_index={}, case_seed={}): {detail}\nreplay: {}",
                    case.campaign_index,
                    case.case_seed,
                    replay_command(DEFAULT_CAMPAIGN_SEED, case.campaign_index),
                );
            }
        }
    }

    /// Fast deterministic PR-CI smoke over seeded full-disk (`ENOSPC`) refusal
    /// and rollback sequences.
    #[test]
    fn randomized_full_disk_recovery_pr_smoke() {
        for &campaign_index in &FULL_DISK_SMOKE_INDICES {
            let case = schedule_case(DEFAULT_CAMPAIGN_SEED, campaign_index);
            assert_eq!(case.kind, DurabilityCaseKind::FullDiskRecovery);
            if let Err(detail) = run_scheduled_case(case) {
                panic!(
                    "full-disk recovery failed (seed={DEFAULT_CAMPAIGN_SEED}, campaign_index={}, case_seed={}): {detail}\nreplay: {}",
                    case.campaign_index,
                    case.case_seed,
                    replay_command(DEFAULT_CAMPAIGN_SEED, case.campaign_index),
                );
            }
        }
    }

    /// Deep seeded campaign invoked by `make fuzz-durability` and daily Prow
    /// fuzz runs. Reads `HAWDB_DURABILITY_FUZZ_SEED`,
    /// `HAWDB_DURABILITY_FUZZ_CASES`, `HAWDB_DURABILITY_FUZZ_CASE_INDEX`, and
    /// `HAWDB_DURABILITY_FUZZ_LOG_DIRECTORY`.
    #[test]
    #[ignore = "deep seeded durability campaign; run via `make fuzz-durability`"]
    fn randomized_durability_campaign() {
        let seed: u64 = std::env::var("HAWDB_DURABILITY_FUZZ_SEED")
            .ok()
            .and_then(|v| v.parse().ok())
            .unwrap_or(DEFAULT_CAMPAIGN_SEED);
        let cases: usize = std::env::var("HAWDB_DURABILITY_FUZZ_CASES")
            .ok()
            .and_then(|v| v.parse().ok())
            .unwrap_or(DEFAULT_CAMPAIGN_CASES);
        let single_case: Option<usize> = std::env::var("HAWDB_DURABILITY_FUZZ_CASE_INDEX")
            .ok()
            .filter(|v| !v.trim().is_empty())
            .and_then(|v| v.parse().ok());
        let log_dir: Option<PathBuf> = std::env::var("HAWDB_DURABILITY_FUZZ_LOG_DIRECTORY")
            .ok()
            .filter(|v| !v.trim().is_empty())
            .map(PathBuf::from);

        let indexes: Vec<usize> = match single_case {
            Some(index) => vec![index],
            None => (0..cases).collect(),
        };

        let mut power_loss_cases = 0usize;
        let mut full_disk_cases = 0usize;
        let mut failures = Vec::new();

        for &campaign_index in &indexes {
            let case = schedule_case(seed, campaign_index);
            match case.kind {
                DurabilityCaseKind::PowerLossCascade => power_loss_cases += 1,
                DurabilityCaseKind::FullDiskRecovery => full_disk_cases += 1,
            }
            let outcome =
                std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| run_scheduled_case(case)));
            let error = match outcome {
                Ok(Ok(_)) => None,
                Ok(Err(detail)) => Some(detail),
                Err(_) => Some(format!("{} panicked", case.kind.as_str())),
            };
            if let Some(detail) = error {
                failures.push(serde_json::json!({
                    "index": case.campaign_index,
                    "case_seed": case.case_seed,
                    "kind": case.kind.as_str(),
                    "detail": detail,
                    "reproduction_command": replay_command(seed, case.campaign_index),
                }));
            }
        }

        let report = serde_json::json!({
            "protocol": PROTOCOL,
            "seed": seed,
            "requested_case_count": indexes.len(),
            "power_loss_cases": power_loss_cases,
            "full_disk_cases": full_disk_cases,
            "failed_case_count": failures.len(),
            "success": failures.is_empty(),
            "failures": failures,
        });
        let rendered = serde_json::to_string_pretty(&report).expect("serialize durability report");
        if let Some(dir) = log_dir {
            std::fs::create_dir_all(&dir).expect("create durability fuzz log directory");
            let report_path = dir.join(format!(
                "durability-fuzz-seed-{seed}-cases-{}.json",
                indexes.len()
            ));
            std::fs::write(&report_path, &rendered).expect("write durability fuzz report");
        }
        println!("{rendered}");
        assert!(
            failures.is_empty(),
            "randomized durability campaign failed {} of {} cases (seed={seed})",
            failures.len(),
            indexes.len()
        );
    }
}
