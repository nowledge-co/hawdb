// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

//! `RuntimeGovernor::active_background_tasks` lists who holds the
//! Background slots, read-only.

use super::*;
use crate::{RuntimeMemorySnapshot, RuntimeResourceBudget};

const GIB: u64 = 1024 * 1024 * 1024;

fn governor() -> RuntimeGovernor {
    RuntimeGovernor::new(
        RuntimeGovernorConfig {
            background_task_limit: NonZeroUsize::new(2),
            ..RuntimeGovernorConfig::shared_host()
        },
        RuntimeResourceSnapshot::from_parts(
            RuntimeResourceBudget::from_limits(NonZeroUsize::new(4).unwrap(), None, None),
            RuntimeMemorySnapshot::from_limits(Some(8 * GIB), Some(6 * GIB), None, None, None),
        ),
        IoConcurrencyBudget::new(4, 1),
    )
}

#[test]
fn lists_background_holders_with_label_and_elapsed_until_release() {
    let governor = governor();
    assert!(governor.active_background_tasks().is_empty());
    let foreground = governor
        .try_admit(RuntimeWorkRequest::foreground_query(0, 0).with_blocking(false))
        .unwrap();
    let labelled = governor
        .try_admit(RuntimeWorkRequest::background_maintenance(0).with_label("search_compaction"))
        .unwrap();
    std::thread::sleep(Duration::from_millis(2));
    let unlabelled = governor
        .try_admit(RuntimeWorkRequest::background_maintenance(0))
        .unwrap();
    // Foreground work is not listed; Background holders are, oldest first.
    let first = governor.active_background_tasks();
    assert_eq!(
        first.iter().map(|task| task.label).collect::<Vec<_>>(),
        ["search_compaction", "maintenance"]
    );
    assert!(first
        .iter()
        .all(|task| task.kind == RuntimeWorkKind::Maintenance));
    std::thread::sleep(Duration::from_millis(2));
    let second = governor.active_background_tasks();
    assert_eq!(second[0].started_at, first[0].started_at);
    assert!(second[0].elapsed >= first[0].elapsed);
    assert!(second[0].elapsed >= Duration::from_millis(2));
    drop(labelled);
    let after = governor.active_background_tasks();
    assert_eq!(after.len(), 1);
    assert_eq!(after[0].label, "maintenance");
    drop((unlabelled, foreground));
    assert!(governor.active_background_tasks().is_empty());
    // Listing never changes admission accounting.
    let snapshot = governor.snapshot();
    assert_eq!(snapshot.admissions, snapshot.completions);
    assert_eq!(snapshot.active_background_tasks, 0);
}

#[test]
fn paused_maintenance_is_not_listed_and_resume_relists_it() {
    let governor = governor();
    let mut work = governor
        .admit_incremental_maintenance_with_floor_queued(
            RuntimeWorkRequest::background_maintenance(0)
                .with_io_wave_slots(1)
                .with_label("automatic_checkpoint"),
            0,
            1 << 20,
            RuntimeTaskContext::default(),
            None,
        )
        .unwrap();
    let listed = governor.active_background_tasks();
    assert_eq!(listed.len(), 1);
    assert_eq!(listed[0].label, "automatic_checkpoint");
    work.pause();
    assert!(governor.active_background_tasks().is_empty());
    work.resume_queued(RuntimeTaskContext::default(), None)
        .unwrap();
    assert_eq!(
        governor.active_background_tasks()[0].label,
        "automatic_checkpoint"
    );
    drop(work);
    assert!(governor.active_background_tasks().is_empty());
}
