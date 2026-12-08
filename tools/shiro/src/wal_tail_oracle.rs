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

use hawdb::{BranchSelector, Database, DatabaseConfig, RecoveryMode, StorageResidencyMode, Value};
use serde_json::{json, Value as JsonValue};
use std::collections::BTreeMap;
use std::error::Error;
use std::fs;
use std::path::Path;
use std::time::{SystemTime, UNIX_EPOCH};

mod replay;
use replay::{recovery_step, Violation};
pub use replay::{replay_wal_tail_case, shrink_wal_tail_case, WalTailCase};

pub const WAL_TAIL_RECOVERY_PROTOCOL: &str = "hawdb-wal-tail-recovery-fuzz-v2";

pub fn run_wal_tail_recovery_case(seed: u64) -> Result<JsonValue, String> {
    let report = replay_wal_tail_case(
        &WalTailCase::generate(seed),
        &std::env::temp_dir().join("shiro-wal-evidence"),
    )?;
    if report["success"] == true {
        Ok(report)
    } else {
        Err(report.to_string())
    }
}

fn run_case(path: &Path, case: &WalTailCase) -> Result<JsonValue, Box<dyn Error>> {
    let seed = case.seed;
    let durability = if case.relaxed {
        hawdb::DurabilityPolicy::SyncOnCheckpoint
    } else {
        hawdb::DurabilityPolicy::SyncOnEveryWrite
    };
    let config = DatabaseConfig {
        storage_residency_mode: if case.out_of_core {
            StorageResidencyMode::OutOfCore
        } else {
            StorageResidencyMode::Materialized
        },
        recovery_mode: RecoveryMode::Strict,
        ..DatabaseConfig::default()
    };
    let mut db = Database::open_with_durability_and_config(path, durability, config.clone())?;
    db.query("CREATE (:Memory {id: 1, payload: 'checkpoint'})")?;
    let checkpoint = case.checkpoint;
    if checkpoint {
        db.checkpoint()?;
    }
    db.query("CREATE (:Memory {id: 2, payload: 'acknowledged'})")?;
    let query = "MATCH (m:Memory) RETURN m.id AS id, m.payload AS payload ORDER BY id";
    let expected = db.query(query)?.rows;
    let expected_epoch = db.commit_epoch()?;
    let main = db.describe_branch(BranchSelector::Name("main".into()))?;
    let branch_directory = path.join("branches").join(main.id.to_string());
    let wal = fs::read_dir(&branch_directory)?
        .filter_map(|entry| {
            let path = entry.ok()?.path();
            let generation = path
                .file_name()?
                .to_str()?
                .strip_prefix("wal.")?
                .strip_suffix(".hawdb")?
                .parse::<u64>()
                .ok()?;
            Some((generation, path))
        })
        .max_by_key(|(generation, _)| *generation)
        .ok_or("missing WAL fixture")?
        .1;
    let prefix = fs::read(&wal)?;
    let payload_len = case.payload_bytes;
    let mut tx = db.begin_transaction()?;
    for index in 0..case.batch_operations {
        tx.query_with_params(
            "CREATE (:Memory {id: $id, payload: $payload})",
            &BTreeMap::from([
                ("id".to_string(), Value::Int(100 + index as i64)),
                ("payload".to_string(), Value::String(case.payload(index))),
            ]),
        )?;
    }
    tx.commit()?;
    drop(db);
    let complete = fs::read(&wal)?;
    let record_bytes = complete
        .len()
        .checked_sub(prefix.len())
        .ok_or("WAL shrank during append")?;
    if record_bytes < 32 * 1024 {
        return Err(Box::new(Violation(
            "fixture_did_not_produce_a_fragmented_batch",
        )));
    }
    let next_block = 28 + ((prefix.len() - 28) / (32 * 1024) + 1) * (32 * 1024);
    let cut = match case.cut_mode {
        0 => prefix.len() + 1,
        1 => prefix.len() + 7,
        2 => prefix.len() + 14,
        3 => prefix.len() + 15,
        4 => next_block - 1,
        5 => next_block + 1,
        6 => complete.len() - 1,
        _ => prefix.len() + 1 + (seed.rotate_right(27) as usize % (record_bytes - 1)),
    };
    // Only bytes in the not-yet-acknowledged batch are removed. The expected
    // result comes from the pre-batch query, independently of decoder framing.
    if cut <= prefix.len() || cut >= complete.len() {
        return Err(Box::new(Violation("cut_outside_unacknowledged_batch")));
    }
    let evidence = path.parent().ok_or("missing evidence root")?;
    fs::write(evidence.join("wal-before.bin"), &prefix)?;
    fs::write(evidence.join("wal-complete.bin"), &complete)?;
    fs::write(
        evidence.join("trace.json"),
        serde_json::to_vec_pretty(&json!({
            "case": case.json(), "query": query, "expected_epoch": expected_epoch,
            "expected_rows": expected.iter().map(|row| crate::row_json(&row.to_owned_row())).collect::<Vec<_>>(),
            "cut_offset": cut, "wal_relative_path": wal.strip_prefix(path)?,
            "note": "Synthetic truncation after close; not a physical power-loss simulation"
        }))?,
    )?;
    let torn = &complete[..cut];
    fs::write(&wal, torn)?;
    let mut strict = Database::open_with_durability_and_config(path, durability, config.clone())?;
    if strict.query(query).is_ok() {
        return Err(Box::new(Violation(
            "strict_data_admission_accepted_the_incomplete_batch",
        )));
    }
    if fs::read(&wal)? != torn {
        return Err(Box::new(Violation("strict_open_modified_the_WAL")));
    }
    let mut repaired = recovery_step(
        "repair_open",
        Database::open_with_durability_and_config(
            path,
            durability,
            DatabaseConfig {
                recovery_mode: RecoveryMode::AutoRepairTornTail,
                ..config.clone()
            },
        ),
    )?;
    if recovery_step("repair_read", repaired.query(query))?.rows != expected
        || recovery_step("repair_epoch", repaired.commit_epoch())? != expected_epoch
    {
        return Err(Box::new(Violation(
            "repair_did_not_recover_exactly_the_acknowledged_prefix",
        )));
    }
    let report = recovery_step("repair_report", repaired.storage_recovery_report())?;
    if !report.torn_tail_repaired || report.discarded_wal_tail_bytes != (cut - prefix.len()) as u64
    {
        return Err(Box::new(Violation(
            "repair_report_disagrees_with_the_injected_tail",
        )));
    }
    if fs::read(&wal)? != prefix {
        return Err(Box::new(Violation(
            "repair_changed_the_acknowledged_WAL_prefix",
        )));
    }
    drop(strict);
    let audits = fs::read_dir(branch_directory.join("doctor"))?
        .filter_map(|entry| {
            let path = entry.ok()?.path();
            path.to_string_lossy()
                .ends_with(".repair.applied.json")
                .then_some(path)
        })
        .collect::<Vec<_>>();
    if audits.len() != 1 {
        return Err(Box::new(Violation("missing_unique_applied_audit")));
    }
    let audit: JsonValue = serde_json::from_slice(&fs::read(&audits[0])?)?;
    let quarantine = audit["quarantine_file"]
        .as_str()
        .ok_or("missing quarantine identity")?;
    if fs::read(branch_directory.join("doctor/quarantine").join(quarantine))?
        != torn[prefix.len()..]
    {
        return Err(Box::new(Violation(
            "quarantine_did_not_retain_exact_discarded_suffix_bytes",
        )));
    }
    recovery_step(
        "post_repair_write",
        repaired.query("CREATE (:Memory {id: 3, payload: 'after-repair'})"),
    )?;
    let after_repair = recovery_step("post_repair_read", repaired.query(query))?.rows;
    drop(repaired);
    let mut reopened = recovery_step(
        "strict_reopen",
        Database::open_with_durability_and_config(path, durability, config),
    )?;
    if recovery_step("strict_reopen_read", reopened.query(query))?.rows != after_repair
        || recovery_step("strict_reopen_epoch", reopened.commit_epoch())? != expected_epoch + 1
    {
        return Err(Box::new(Violation(
            "post-repair_append_did_not_survive_strict_reopen",
        )));
    }
    Ok(json!({
        "protocol": WAL_TAIL_RECOVERY_PROTOCOL,
        "seed": seed,
        "case": case.json(),
        "checkpoint": checkpoint,
        "payload_bytes": payload_len,
        "prefix_bytes": prefix.len(),
        "batch_bytes": record_bytes,
        "cut_offset": cut,
        "recovered_commit_epoch": expected_epoch,
        "success": true,
    }))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn seeded_wal_tail_recovery_covers_fragment_boundaries_and_residency_modes() {
        for seed in 0..64 {
            let report = run_wal_tail_recovery_case(seed).unwrap();
            assert_eq!(report["success"], true, "seed {seed}");
        }
    }

    #[test]
    fn wal_tail_payload_patterns_recover_in_both_durability_and_residency_modes() {
        for pattern in 0..4 {
            for mode in 0..4 {
                let seed = (pattern << 6) | (mode << 4) | 15 | (((pattern + mode) % 7) << 8);
                let case = WalTailCase::generate(seed);
                let artifacts = std::env::temp_dir().join("shiro-wal-pattern-evidence");
                let report = replay_wal_tail_case(&case, &artifacts).unwrap();
                assert_eq!(report["success"], true, "{report}");
            }
        }
    }

    #[test]
    fn wal_tail_replay_is_identical_from_fresh_state() {
        assert_eq!(
            run_wal_tail_recovery_case(19).unwrap(),
            run_wal_tail_recovery_case(19).unwrap()
        );
    }
}
