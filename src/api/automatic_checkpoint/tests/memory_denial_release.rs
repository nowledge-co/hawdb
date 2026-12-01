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

//! A memory-refused owner releases its working memory and backs off (#2081).

use super::*;
use crate::Value;
use std::collections::BTreeMap;

const NODES: i64 = 2048;

/// 2048 small nodes behind a frozen owner clock. The owner starts its first
/// round when this returns; later rounds start only when the test advances
/// the clock past the memory backoff.
fn denied_database(fixture: &Fixture, resources: &RuntimeGovernor) -> (Database, Instant) {
    denied_database_with(fixture, resources, NODES, |_| {})
}

fn denied_database_with(
    fixture: &Fixture,
    resources: &RuntimeGovernor,
    nodes: i64,
    install: impl FnOnce(&mut State),
) -> (Database, Instant) {
    let mut db = Database::open_with_config(
        &fixture.0,
        DatabaseConfig {
            automatic_checkpoint_max_age: Duration::from_millis(20),
            ..DatabaseConfig::default()
        },
    )
    .unwrap();
    let suspension = db.runtime.suspend_automatic_checkpoint().unwrap();
    // Bounded WAL records: commit the seed in 2048-node transactions.
    for chunk in (0..nodes).collect::<Vec<_>>().chunks(2048) {
        let mut transaction = db.begin_transaction().unwrap();
        for &id in chunk {
            transaction
                .query_with_params(
                    "CREATE (:Denied {id: $id, body: $body})",
                    &BTreeMap::from([
                        ("id".into(), Value::Int(id)),
                        ("body".into(), Value::String("s".repeat(1024))),
                    ]),
                )
                .unwrap();
        }
        transaction.commit().unwrap();
    }
    db.set_runtime_governor(resources.clone());
    let now = Instant::now();
    let control = db.runtime.checkpoint_control_for_test();
    control.set_frontend_time(now);
    install(&mut control.lock().unwrap());
    drop(suspension);
    (db, now)
}

fn write(db: &mut Database, id: i64) {
    db.query_with_params(
        "CREATE (:Foreground {id: $id})",
        &BTreeMap::from([("id".into(), Value::Int(id))]),
    )
    .unwrap();
}

/// Waits until the owner has deferred its `denials`-th memory-refused round.
fn wait_for_denials(control: &Control, denials: u64) {
    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        let state = control.lock().unwrap();
        if state.memory_stall.denials >= denials && state.phase == Phase::Idle {
            assert_eq!(state.memory_stall.denials, denials, "{:?}", state.report);
            return;
        }
        assert!(
            Instant::now() < deadline,
            "owner did not defer denial {denials}: {:?} {:?}",
            state.phase,
            state.report
        );
        drop(state);
        std::thread::sleep(Duration::from_millis(5));
    }
}

fn assert_rows(db: &mut Database, label: &str, count: i64) {
    let rows = db
        .query(&format!("MATCH (n:{label}) RETURN n.id AS id ORDER BY id"))
        .unwrap()
        .rows;
    assert_eq!(rows.len(), count as usize);
    for (id, row) in rows.iter().enumerate() {
        assert_eq!(row["id"], Value::Int(id as i64));
    }
}

#[test]
fn memory_refused_owner_holds_nothing_between_rounds_and_reports_stall() {
    let fixture = Fixture::new();
    let resources = governor(3 * 1024 * 1024);
    let (mut db, mut now) = denied_database(&fixture, &resources);
    let control = db.runtime.checkpoint_control_for_test();
    for denials in 1..=MEMORY_STALL_DENIALS {
        wait_for_denials(&control, denials);
        {
            let state = control.lock().unwrap();
            assert!(state.latest.as_ref().unwrap().preparing.is_none());
            assert!(state.pending.is_none());
            assert_eq!(
                state.memory_stall.retry_at,
                Some(now + memory_retry_delay(denials))
            );
            assert_eq!(state.report.completed_checkpoints, 0);
            assert_eq!(state.report.operation_failures, 0);
        }
        // Deferred: the owner holds no frame, lease or fixed charge. A
        // foreground mutation the old retained charge refused is admitted.
        let snapshot = resources.snapshot();
        assert_eq!(snapshot.admitted_memory_bytes, 0, "{snapshot:?}");
        assert_eq!(snapshot.active_background_tasks, 0);
        drop(
            resources
                .try_admit(RuntimeWorkRequest::mutation(
                    hawdb_qos::RuntimeWorkPriority::Foreground,
                    2 * 1024 * 1024,
                ))
                .unwrap(),
        );
        write(&mut db, denials as i64 - 1);
        let stall = db.automatic_checkpoint_stall().unwrap().unwrap();
        assert_eq!(stall.consecutive_memory_denials, denials);
        assert_eq!(stall.stalled, denials >= MEMORY_STALL_DENIALS);
        assert_eq!(stall.stalled_since.is_some(), stall.stalled);
        assert!(stall.last_memory_denial_bytes.unwrap() > 0);
        assert!(stall.last_completed_at.is_none());
        assert!(stall.capacity_below_checkpoint_floor);
        // Writes and notifications do not start a round before the backoff.
        assert_eq!(control.lock().unwrap().memory_stall.denials, denials);
        now += memory_retry_delay(denials);
        control.set_frontend_time(now);
    }
    wait_for_denials(&control, MEMORY_STALL_DENIALS + 1);
    let report = db.automatic_checkpoint_report().unwrap().unwrap();
    assert!(
        report.deferred_attempts > MEMORY_STALL_DENIALS,
        "{report:?}"
    );
    // Below the floor each round is refused before it starts, typed and not
    // retryable (#2081): the round never charges an allocation.
    let denial = report.preparation_admission_denial.unwrap();
    assert_eq!(denial.requested, CHECKPOINT_WORKING_MEMORY_FLOOR_BYTES);
    assert!(!denial.retryable);
    // Below the floor an explicit checkpoint is refused too, at once and not
    // retryably (#2070): it reserves the same floor.
    let refused = match db.checkpoint().unwrap_err() {
        HawDBError::RuntimeAdmissionRefused(refusal) => refusal,
        other => panic!("expected a typed admission refusal, got {other:?}"),
    };
    assert!(!refused.retryable);
    assert_eq!(refused.requested, CHECKPOINT_WORKING_MEMORY_FLOOR_BYTES);
    // Any new checkpoint generation ends the stall at the next frontend
    // submit; publish one the way an exempt schema checkpoint does.
    db.checkpoint_exempt_for_test().unwrap();
    write(&mut db, MEMORY_STALL_DENIALS as i64);
    let stall = db.automatic_checkpoint_stall().unwrap().unwrap();
    assert_eq!(stall.consecutive_memory_denials, 0);
    assert!(!stall.stalled);
    assert!(stall.stalled_since.is_none());
    assert!(control.lock().unwrap().memory_stall.retry_at.is_none());
    assert_rows(&mut db, "Denied", NODES);
    assert_rows(&mut db, "Foreground", MEMORY_STALL_DENIALS as i64 + 1);
    drop(control);
    drop(db);
    assert_eq!(resources.snapshot().admitted_memory_bytes, 0);
    let mut reopened = Database::open(&fixture.0).unwrap();
    assert_rows(&mut reopened, "Denied", NODES);
    assert_rows(&mut reopened, "Foreground", MEMORY_STALL_DENIALS as i64 + 1);
}

#[test]
fn transient_memory_denial_completes_once_memory_frees_and_clears_stall() {
    let fixture = Fixture::new();
    let resources = governor(64 * 1024 * 1024);
    // A competing owner leaves the checkpoint less than it needs.
    let competing = resources
        .try_admit(RuntimeWorkRequest::foreground_query(1, 0))
        .unwrap();
    let held = competing
        .reserve_retained_memory(63 * 1024 * 1024 - 64 * 1024)
        .unwrap();
    drop(competing);
    let baseline = resources.snapshot().admitted_memory_bytes;
    let (mut db, mut now) = denied_database(&fixture, &resources);
    let control = db.runtime.checkpoint_control_for_test();
    wait_for_denials(&control, 1);
    now += memory_retry_delay(1);
    control.set_frontend_time(now);
    wait_for_denials(&control, 2);
    // Time since the first denial also stalls the owner, before 8 denials.
    now += MEMORY_STALL_AFTER;
    control.set_frontend_time(now);
    wait_for_denials(&control, 3);
    let stall = db.automatic_checkpoint_stall().unwrap().unwrap();
    assert!(stall.stalled, "{stall:?}");
    assert_eq!(stall.consecutive_memory_denials, 3);
    assert!(!stall.capacity_below_checkpoint_floor);
    assert_eq!(resources.snapshot().admitted_memory_bytes, baseline);
    drop(held);
    now += memory_retry_delay(3);
    control.set_frontend_time(now);
    wait_for(&db, |report| report.completed_checkpoints >= 1);
    let stall = db.automatic_checkpoint_stall().unwrap().unwrap();
    assert_eq!(stall.consecutive_memory_denials, 0);
    assert!(!stall.stalled);
    assert!(stall.stalled_since.is_none());
    assert!(stall.last_completed_at.is_some());
    assert!(stall.last_memory_denial_bytes.is_some());
    {
        let state = control.lock().unwrap();
        assert_eq!(state.memory_stall.retry_streak, 0);
        assert!(state.memory_stall.retry_at.is_none());
    }
    assert_rows(&mut db, "Denied", NODES);
    drop(control);
    drop(db);
    let mut reopened = Database::open(&fixture.0).unwrap();
    assert_rows(&mut reopened, "Denied", NODES);
}

#[test]
fn memory_retry_delay_doubles_from_retry_delay_to_its_cap() {
    let delays: Vec<_> = (1..=9).map(memory_retry_delay).collect();
    assert_eq!(delays[0], RETRY_DELAY);
    for pair in delays.windows(2) {
        assert!(pair[1] == pair[0] * 2 || pair[1] == MEMORY_RETRY_MAX_DELAY);
    }
    assert_eq!(
        delays,
        [100, 200, 400, 800, 1600, 3200, 5000, 5000, 5000].map(Duration::from_millis)
    );
    assert_eq!(MEMORY_RETRY_MAX_DELAY, Duration::from_secs(5));
    assert_eq!(memory_retry_delay(u64::MAX), MEMORY_RETRY_MAX_DELAY);
}

#[test]
fn unrelated_wal_generation_change_keeps_stall_and_backoff() {
    let fixture = Fixture::new();
    let resources = governor(3 * 1024 * 1024);
    let (mut db, mut now) = denied_database(&fixture, &resources);
    let control = db.runtime.checkpoint_control_for_test();
    wait_for_denials(&control, 1);
    now += memory_retry_delay(1);
    control.set_frontend_time(now);
    wait_for_denials(&control, 2);
    now += MEMORY_STALL_AFTER;
    control.set_frontend_time(now);
    wait_for_denials(&control, 3);
    let before = db.automatic_checkpoint_stall().unwrap().unwrap();
    assert!(before.stalled);
    let (retry_at, streak, generation) = {
        let mut state = control.lock().unwrap();
        // The next submit sees another WAL generation, as after an
        // immutable-root WAL handoff, with no published checkpoint.
        let generation = state.operation_generation;
        state.operation_generation = generation.map(|generation| generation + 1);
        (
            state.memory_stall.retry_at,
            state.memory_stall.retry_streak,
            generation,
        )
    };
    write(&mut db, 0);
    {
        let state = control.lock().unwrap();
        // The generation-change branch ran: it restored the real generation.
        assert_eq!(state.operation_generation, generation);
        assert_eq!(state.memory_stall.retry_at, retry_at);
        assert_eq!(state.memory_stall.retry_streak, streak);
    }
    assert_eq!(db.automatic_checkpoint_stall().unwrap().unwrap(), before);
    // A published checkpoint does clear it. Below the floor explicit
    // checkpoints are refused (#2070); publish the way an exempt schema
    // checkpoint does.
    assert!(matches!(
        db.checkpoint(),
        Err(HawDBError::RuntimeAdmissionRefused(ref refusal)) if !refusal.retryable
    ));
    db.checkpoint_exempt_for_test().unwrap();
    write(&mut db, 1);
    let after = db.automatic_checkpoint_stall().unwrap().unwrap();
    assert!(!after.stalled);
    assert_eq!(after.consecutive_memory_denials, 0);
    assert!(control.lock().unwrap().memory_stall.retry_at.is_none());
}

fn add_suffix(db: &mut Database, from: i64, count: i64) {
    let mut transaction = db.begin_transaction().unwrap();
    for id in from..from + count {
        transaction
            .query_with_params(
                "CREATE (:Suffix {id: $id, body: $body})",
                &BTreeMap::from([
                    ("id".into(), Value::Int(id)),
                    ("body".into(), Value::String("c".repeat(1024))),
                ]),
            )
            .unwrap();
    }
    transaction.commit().unwrap();
}

/// Reserves every byte the governor still has, as a competing owner.
fn occupy_rest(resources: &RuntimeGovernor) -> hawdb_qos::RuntimeRetainedMemory {
    let snapshot = resources.snapshot();
    let rest = snapshot.limits.memory_budget_bytes - snapshot.admitted_memory_bytes;
    let admission = resources
        .try_admit(RuntimeWorkRequest::foreground_query(1, 0))
        .unwrap();
    // The retained lease charges its own payload: take what remains then.
    let held = admission
        .reserve_retained_memory(rest)
        .or_else(|denial| admission.reserve_retained_memory(denial.available))
        .unwrap();
    drop(admission);
    held
}

fn catch_up_probe() -> (
    Arc<OwnerPauseProbe>,
    std::sync::mpsc::Receiver<()>,
    std::sync::mpsc::Sender<()>,
) {
    let (paused, observed) = std::sync::mpsc::channel();
    let (resume, continuation) = std::sync::mpsc::channel();
    let probe = Arc::new(OwnerPauseProbe {
        paused,
        resume: Mutex::new(continuation),
    });
    (probe, observed, resume)
}

#[test]
fn prepared_candidate_refused_during_catch_up_releases_memory_and_backs_off() {
    const ROUNDS: u64 = 3;
    let fixture = Fixture::new();
    let resources = governor(64 * 1024 * 1024);
    let (probe, observed, resume) = catch_up_probe();
    let (mut db, mut now) = denied_database_with(&fixture, &resources, 256, |state| {
        // Catch-up refusals are charges beyond the up-front floor; without
        // one, occupying the governor refuses them on this small store.
        state.floor_for_test = Some(0);
        state.catch_up_probe = Some(probe.clone());
    });
    let control = db.runtime.checkpoint_control_for_test();
    let mut suffix = 0;
    for denials in 1..=ROUNDS {
        // The candidate is fully prepared. Commits after its base and a
        // competing owner of all remaining memory refuse its catch-up.
        observed.recv_timeout(Duration::from_secs(30)).unwrap();
        add_suffix(&mut db, suffix, 64);
        suffix += 64;
        let held = occupy_rest(&resources);
        resume.send(()).unwrap();
        wait_for_denials(&control, denials);
        drop(held);
        {
            let state = control.lock().unwrap();
            assert!(state.pending.is_none());
            assert!(state.latest.as_ref().unwrap().preparing.is_none());
            assert_eq!(
                state.memory_stall.retry_at,
                Some(now + memory_retry_delay(denials))
            );
            assert!(matches!(
                state.report.preparation_memory_denial,
                Some(RuntimeMemoryError::AdmissionDenied { .. })
            ));
            assert_eq!(state.report.completed_checkpoints, 0);
            assert_eq!(state.report.operation_failures, 0);
            assert_eq!(state.report.failed_attempts, 0);
        }
        // Deferred: the candidate's leases and the owner charge are gone.
        let snapshot = resources.snapshot();
        assert_eq!(snapshot.admitted_memory_bytes, 0, "{snapshot:?}");
        drop(
            resources
                .try_admit(RuntimeWorkRequest::mutation(
                    hawdb_qos::RuntimeWorkPriority::Foreground,
                    32 * 1024 * 1024,
                ))
                .unwrap(),
        );
        write(&mut db, denials as i64 - 1);
        let stall = db.automatic_checkpoint_stall().unwrap().unwrap();
        assert_eq!(stall.consecutive_memory_denials, denials);
        assert!(stall.last_memory_denial_bytes.is_some());
        now += memory_retry_delay(denials);
        if denials == ROUNDS {
            control.lock().unwrap().catch_up_probe = None;
        }
        control.set_frontend_time(now);
    }
    // Memory is free: the next round prepares, catches up and publishes.
    wait_for(&db, |report| report.completed_checkpoints >= 1);
    let stall = db.automatic_checkpoint_stall().unwrap().unwrap();
    assert_eq!(stall.consecutive_memory_denials, 0);
    assert!(!stall.stalled);
    assert!(stall.last_completed_at.is_some());
    {
        let state = control.lock().unwrap();
        assert_eq!(state.memory_stall.retry_streak, 0);
        assert!(state.memory_stall.retry_at.is_none());
    }
    assert_rows(&mut db, "Denied", 256);
    assert_rows(&mut db, "Suffix", suffix);
    assert_rows(&mut db, "Foreground", ROUNDS as i64);
    drop(control);
    drop(db);
    let mut reopened = Database::open(&fixture.0).unwrap();
    assert_rows(&mut reopened, "Denied", 256);
    assert_rows(&mut reopened, "Suffix", suffix);
    assert_rows(&mut reopened, "Foreground", ROUNDS as i64);
}

/// Bytes of every file under `root`, staging directories included.
fn tree_bytes(root: &std::path::Path) -> u64 {
    std::fs::read_dir(root)
        .map(|entries| {
            entries
                .filter_map(|entry| entry.ok())
                .map(|entry| match entry.metadata() {
                    Ok(metadata) if metadata.is_dir() => tree_bytes(&entry.path()),
                    Ok(metadata) => metadata.len(),
                    Err(_) => 0,
                })
                .sum()
        })
        .unwrap_or(0)
}

/// Process CPU, bytes passed to write(2) (`wchar`) and bytes sent to the
/// storage layer (`write_bytes`; 0 on tmpfs).
fn process_io() -> (Duration, u64, u64) {
    let stat = std::fs::read_to_string("/proc/self/stat").unwrap();
    let fields: Vec<&str> = stat.rsplit_once(") ").unwrap().1.split(' ').collect();
    let ticks = fields[11].parse::<u64>().unwrap() + fields[12].parse::<u64>().unwrap();
    let io = std::fs::read_to_string("/proc/self/io").unwrap_or_default();
    let field = |name: &str| {
        io.lines()
            .find_map(|line| line.strip_prefix(name))
            .and_then(|value| value.trim().parse().ok())
            .unwrap_or(0)
    };
    // USER_HZ is 100 on Linux.
    (
        Duration::from_millis(ticks * 10),
        field("wchar: "),
        field("write_bytes: "),
    )
}

/// The extra cost of one catch-up refusal: the discarded base is prepared
/// again. Prints wall time, process CPU and bytes written for that
/// re-preparation, beside the bytes the discard removed and the rebuild
/// recreated in the store directory.
///
/// `HAWDB_2081_REPREPARE_NODES=2048 cargo test --locked -p hawdb --lib
///  measure_catch_up_refusal_repreparation_cost -- --ignored --nocapture`
#[test]
#[ignore = "#2081 measurement; set HAWDB_2081_REPREPARE_NODES (default 2048)"]
fn measure_catch_up_refusal_repreparation_cost() {
    let nodes = std::env::var("HAWDB_2081_REPREPARE_NODES")
        .ok()
        .and_then(|value| value.parse().ok())
        .unwrap_or(2048);
    let fixture = Fixture::new();
    let resources = governor(512 * 1024 * 1024);
    let (probe, observed, resume) = catch_up_probe();
    let (mut db, now) = denied_database_with(&fixture, &resources, nodes, |state| {
        state.floor_for_test = Some(0);
        state.catch_up_probe = Some(probe.clone());
    });
    let control = db.runtime.checkpoint_control_for_test();
    // First preparation, then a refused catch-up that discards it.
    observed.recv_timeout(Duration::from_secs(300)).unwrap();
    add_suffix(&mut db, 0, 16);
    let held = occupy_rest(&resources);
    let prepared_tree = tree_bytes(&fixture.0);
    resume.send(()).unwrap();
    wait_for_denials(&control, 1);
    drop(held);
    let discarded_tree = tree_bytes(&fixture.0);
    // Re-preparation from scratch, measured up to the next catch-up.
    let (cpu_before, wchar_before, written_before) = process_io();
    let started = Instant::now();
    control.set_frontend_time(now + memory_retry_delay(1));
    observed.recv_timeout(Duration::from_secs(300)).unwrap();
    let wall = started.elapsed();
    let (cpu_after, wchar_after, written_after) = process_io();
    let rebuilt_tree = tree_bytes(&fixture.0);
    println!(
        "#2081 re-preparation after one catch-up refusal: nodes={nodes} wall={wall:?} \
         process_cpu={:?} wchar_bytes={} write_bytes={} \
         discarded_store_bytes={} rebuilt_store_bytes={}",
        cpu_after - cpu_before,
        wchar_after - wchar_before,
        written_after - written_before,
        prepared_tree.saturating_sub(discarded_tree),
        rebuilt_tree.saturating_sub(discarded_tree),
    );
    control.lock().unwrap().catch_up_probe = None;
    resume.send(()).unwrap();
    wait_for(&db, |report| report.completed_checkpoints >= 1);
}

/// Count and bytes of every object in the project immutable-object store,
/// per kind directory (`checkpoint-artifact`, `checkpoint`, ...).
fn objects(root: &std::path::Path) -> BTreeMap<String, (u64, u64)> {
    let mut kinds = BTreeMap::new();
    let Ok(entries) = std::fs::read_dir(root.join("branches/objects/objects")) else {
        return kinds;
    };
    for kind in entries.filter_map(|entry| entry.ok()) {
        let mut total = (0, 0);
        for object in std::fs::read_dir(kind.path())
            .into_iter()
            .flatten()
            .filter_map(|entry| entry.ok())
        {
            let metadata = object.metadata().unwrap();
            if metadata.is_file() {
                total.0 += 1;
                total.1 += metadata.len();
            }
        }
        kinds.insert(kind.file_name().to_string_lossy().into_owned(), total);
    }
    kinds
}

fn object_names(root: &std::path::Path, kind: &str) -> std::collections::BTreeSet<String> {
    std::fs::read_dir(root.join("branches/objects/objects").join(kind))
        .into_iter()
        .flatten()
        .filter_map(|entry| entry.ok())
        .map(|entry| entry.file_name().to_string_lossy().into_owned())
        .collect()
}

/// The checkpoint-artifact object names of the newest unpublished sealed root.
fn candidate_artifacts(
    root: &std::path::Path,
    published_roots: &std::collections::BTreeSet<String>,
) -> std::collections::BTreeSet<String> {
    let roots = object_names(root, "sealed-root");
    let mut candidates = roots.difference(published_roots);
    let name = candidates.next().expect("a prepared candidate root");
    assert!(candidates.next().is_none(), "one candidate root at a time");
    let bytes =
        std::fs::read(root.join("branches/objects/objects/sealed-root").join(name)).unwrap();
    hawdb_storage::sealed_root::SealedRoot::decode(&bytes)
        .unwrap()
        .checkpoint_references
        .into_iter()
        .filter(|reference| {
            reference.kind == hawdb_storage::immutable_object::ObjectKind::CheckpointArtifact
        })
        .map(|reference| reference.sha256.to_string())
        .collect()
}

/// A store refused on every catch-up never publishes, so the post-publication
/// object sweep (#1736/#1743) never runs. Each discard reclaims its own
/// unshared objects at once; objects it shares with the published head stay.
#[test]
fn refused_catch_up_rounds_do_not_accumulate_checkpoint_objects() {
    const ROUNDS: u64 = 5;
    let fixture = Fixture::new();
    let resources = governor(64 * 1024 * 1024);
    let (probe, observed, resume) = catch_up_probe();
    let root = fixture.0.clone();
    let mut published = BTreeMap::new();
    let mut published_artifacts = std::collections::BTreeSet::new();
    let mut published_roots = std::collections::BTreeSet::new();
    let (mut db, mut now) = denied_database_with(&fixture, &resources, 256, |state| {
        // Catch-up refusals are charges beyond the up-front floor; without
        // one, occupying the governor refuses them on this small store.
        state.floor_for_test = Some(0);
        // Before the first preparation only published objects exist.
        published = objects(&root);
        published_artifacts = object_names(&root, "checkpoint-artifact");
        published_roots = object_names(&root, "sealed-root");
        state.catch_up_probe = Some(probe.clone());
    });
    let published_artifact_totals = published["checkpoint-artifact"];
    let control = db.runtime.checkpoint_control_for_test();
    let mut shared_seen = 0;
    for denials in 1..=ROUNDS {
        // Paused before catch-up: exactly one prepared candidate is pending.
        observed.recv_timeout(Duration::from_secs(30)).unwrap();
        let pending = objects(&fixture.0)["checkpoint-artifact"];
        assert!(pending.0 > published_artifact_totals.0);
        let closure = candidate_artifacts(&fixture.0, &published_roots);
        let shared: Vec<_> = closure
            .intersection(&published_artifacts)
            .cloned()
            .collect();
        shared_seen += shared.len();
        add_suffix(&mut db, denials as i64 * 64, 64);
        let held = occupy_rest(&resources);
        resume.send(()).unwrap();
        wait_for_denials(&control, denials);
        drop(held);
        // Released, no candidate pending: no published artifact was removed,
        // including those the candidate shared, and nothing was added.
        let after = object_names(&fixture.0, "checkpoint-artifact");
        assert_eq!(after, published_artifacts, "round {denials}");
        assert_eq!(
            objects(&fixture.0)["checkpoint-artifact"],
            published_artifact_totals,
            "round {denials}: count and bytes"
        );
        for name in &shared {
            assert!(after.contains(name), "a live head's object was deleted");
        }
        assert_eq!(object_names(&fixture.0, "sealed-root"), published_roots);
        now += memory_retry_delay(denials);
        if denials == ROUNDS {
            control.lock().unwrap().catch_up_probe = None;
        }
        control.set_frontend_time(now);
    }
    // Every candidate shared unchanged artifacts with the published head.
    assert!(shared_seen >= ROUNDS as usize, "{shared_seen}");
    wait_for(&db, |report| report.completed_checkpoints >= 1);
    let rows = 256 + ROUNDS as i64 * 64;
    drop(control);
    drop(db);
    let mut reopened = Database::open(&fixture.0).unwrap();
    assert_rows(&mut reopened, "Denied", 256);
    let suffix = reopened
        .query("MATCH (n:Suffix) RETURN count(n) AS count")
        .unwrap()
        .rows;
    assert_eq!(suffix[0]["count"], Value::Int(rows - 256));
}

fn suffix_count(db: &mut Database) -> Value {
    db.query("MATCH (n:Suffix) RETURN count(n) AS count")
        .unwrap()
        .rows[0]["count"]
        .clone()
}

/// Opens a crash image, checks every committed write, checkpoints it and
/// checks again after a further reopen. Returns the reopened database.
fn recover_image(image: &std::path::Path, suffix: i64) {
    let mut db = Database::open(image).unwrap();
    assert_rows(&mut db, "Denied", 256);
    assert_eq!(suffix_count(&mut db), Value::Int(suffix));
    db.checkpoint().unwrap();
    drop(db);
    let mut db = Database::open(image).unwrap();
    assert_rows(&mut db, "Denied", 256);
    assert_eq!(suffix_count(&mut db), Value::Int(suffix));
}

/// Branch-root store (the `Database` default). Writes committed while a
/// prepared candidate waits for catch-up survive its discard (which removes
/// the candidate's own branch WAL and generation files) across a clean
/// reopen and two crash images: one taken before the discard and its object
/// reclamation, one after. The next checkpoint publishes them, and its
/// post-publication sweep (#1743) reclaims the crash image's leftover
/// candidate objects.
#[test]
fn catch_up_refusal_keeps_writes_committed_during_catch_up_on_a_branch_root_store() {
    let fixture = Fixture::new();
    let resources = governor(64 * 1024 * 1024);
    let (probe, observed, resume) = catch_up_probe();
    let root = fixture.0.clone();
    let mut published_roots = std::collections::BTreeSet::new();
    let mut published_artifacts = std::collections::BTreeSet::new();
    let (mut db, now) = denied_database_with(&fixture, &resources, 256, |state| {
        // Catch-up refusals are charges beyond the up-front floor; without
        // one, occupying the governor refuses them on this small store.
        state.floor_for_test = Some(0);
        published_roots = object_names(&root, "sealed-root");
        published_artifacts = object_names(&root, "checkpoint-artifact");
        state.catch_up_probe = Some(probe.clone());
    });
    let control = db.runtime.checkpoint_control_for_test();
    observed.recv_timeout(Duration::from_secs(30)).unwrap();
    // Committed after the candidate's base, before its catch-up.
    add_suffix(&mut db, 0, 64);
    let candidate = candidate_artifacts(&fixture.0, &published_roots);
    let unshared: Vec<_> = candidate
        .difference(&published_artifacts)
        .cloned()
        .collect();
    assert!(!unshared.is_empty());
    // Crash image before the discard and the synchronous object reclamation.
    let before = Fixture::new();
    super::manual::copy_project(&fixture.0, &before.0);
    let held = occupy_rest(&resources);
    resume.send(()).unwrap();
    wait_for_denials(&control, 1);
    drop(held);
    for name in &unshared {
        assert!(!object_names(&fixture.0, "checkpoint-artifact").contains(name));
    }
    add_suffix(&mut db, 64, 16);
    // Crash image after the discard, with no clean shutdown.
    let after = Fixture::new();
    super::manual::copy_project(&fixture.0, &after.0);
    // Clean path: the owner re-prepares, catches up and publishes.
    control.lock().unwrap().catch_up_probe = None;
    control.set_frontend_time(now + memory_retry_delay(1));
    wait_for(&db, |report| report.completed_checkpoints >= 1);
    assert_eq!(suffix_count(&mut db), Value::Int(80));
    drop(control);
    drop(db);
    recover_image(&fixture.0, 80);
    recover_image(&after.0, 80);
    recover_image(&before.0, 64);
    // The leftover candidate objects in the earlier image were reclaimed by
    // the publishing checkpoint's sweep.
    let remaining = object_names(&before.0, "checkpoint-artifact");
    for name in &unshared {
        assert!(
            !remaining.contains(name),
            "leftover candidate object {name}"
        );
    }
}

/// Plain durable store (no branch root, local manifest). Same contract.
#[test]
fn catch_up_refusal_keeps_writes_committed_during_catch_up_on_a_plain_durable_store() {
    let fixture = Fixture::new();
    let mut catalog = Catalog::default();
    let mut store = GraphStore::open(&fixture.0, &mut catalog).unwrap();
    let add = |store: &mut GraphStore, catalog: &mut Catalog, label: &str, id: i64| {
        store
            .create_node(
                catalog,
                label,
                BTreeMap::from([
                    ("id".into(), Value::Int(id)),
                    ("body".into(), Value::String("p".repeat(1024))),
                ]),
            )
            .unwrap();
    };
    for id in 0..256 {
        add(&mut store, &mut catalog, "Denied", id);
    }
    let resources = governor(64 * 1024 * 1024);
    let control = Arc::new(Control::default());
    let (probe, observed, resume) = catch_up_probe();
    let now = Instant::now();
    control.set_frontend_time(now);
    control.lock().unwrap().catch_up_probe = Some(probe);
    control.lock().unwrap().floor_for_test = Some(0);
    let mut owner = Owner::start(
        control.clone(),
        &store,
        &catalog,
        Arc::new(Mutex::new(ReaderPins::default())),
        &DatabaseConfig {
            automatic_checkpoint_max_age: Duration::from_millis(20),
            ..DatabaseConfig::default()
        },
        LocalQosScheduler::new(hawdb_qos::LocalQosPolicy::default()),
        Some(resources.clone()),
    )
    .unwrap()
    .unwrap();
    observed.recv_timeout(Duration::from_secs(30)).unwrap();
    let submit = |store: &GraphStore, catalog: &Catalog| {
        let mut state = control.lock().unwrap();
        let retired = control.submit(&mut state, store, catalog);
        drop(state);
        drop(retired);
    };
    for id in 0..64 {
        add(&mut store, &mut catalog, "Suffix", id);
    }
    submit(&store, &catalog);
    let before = Fixture::new();
    super::manual::copy_project(&fixture.0, &before.0);
    let held = occupy_rest(&resources);
    resume.send(()).unwrap();
    wait_for_denials(&control, 1);
    drop(held);
    assert!(control.lock().unwrap().pending.is_none());
    assert_eq!(resources.snapshot().admitted_memory_bytes, 0);
    let after = Fixture::new();
    super::manual::copy_project(&fixture.0, &after.0);
    owner.stop();
    drop(owner);
    drop(store);
    let check = |root: &std::path::Path| {
        let mut catalog = Catalog::default();
        let mut store = GraphStore::open(root, &mut catalog).unwrap();
        assert_eq!(store.node_count_for_label(None), 320);
        store.checkpoint(&catalog).unwrap();
        drop(store);
        let store = GraphStore::open(root, &mut catalog).unwrap();
        assert_eq!(store.node_count_for_label(None), 320);
        let label = catalog.label_id("Suffix").unwrap();
        assert_eq!(store.node_count_for_label(Some(label)), 64);
    };
    check(&fixture.0);
    check(&after.0);
    check(&before.0);
}

/// The discard's object pass only try-acquires locks: with the catalog
/// metadata lock held elsewhere it returns at once, records retryable object
/// debt and leaves the candidate's objects; the next discard's pass, once
/// the lock is free, reclaims them.
#[test]
fn discard_sweep_never_waits_for_a_held_catalog_metadata_lock() {
    let fixture = Fixture::new();
    let resources = governor(64 * 1024 * 1024);
    let (probe, observed, resume) = catch_up_probe();
    let root = fixture.0.clone();
    let mut published_artifacts = std::collections::BTreeSet::new();
    let mut published_roots = std::collections::BTreeSet::new();
    let (mut db, mut now) = denied_database_with(&fixture, &resources, 256, |state| {
        // Catch-up refusals are charges beyond the up-front floor; without
        // one, occupying the governor refuses them on this small store.
        state.floor_for_test = Some(0);
        published_artifacts = object_names(&root, "checkpoint-artifact");
        published_roots = object_names(&root, "sealed-root");
        state.catch_up_probe = Some(probe.clone());
    });
    let control = db.runtime.checkpoint_control_for_test();
    observed.recv_timeout(Duration::from_secs(30)).unwrap();
    let candidate = candidate_artifacts(&fixture.0, &published_roots);
    let unshared: Vec<_> = candidate
        .difference(&published_artifacts)
        .cloned()
        .collect();
    assert!(!unshared.is_empty());
    let metadata =
        hawdb_storage::branch_catalog::CatalogMetadataLease::acquire(&fixture.0.join("branches"))
            .unwrap();
    // Direct: the pass returns promptly without running.
    let started = Instant::now();
    let held = db
        .runtime
        .get()
        .unwrap()
        .store
        .reclaim_discarded_checkpoint_objects();
    let elapsed = started.elapsed();
    assert!(held.is_none());
    assert!(elapsed < Duration::from_millis(100), "{elapsed:?}");
    // Through the owner: the refused candidate is released, its objects stay.
    add_suffix(&mut db, 0, 16);
    let occupied = occupy_rest(&resources);
    resume.send(()).unwrap();
    wait_for_denials(&control, 1);
    drop(occupied);
    let remaining = object_names(&fixture.0, "checkpoint-artifact");
    assert!(unshared.iter().all(|name| remaining.contains(name)));
    assert!(
        db.storage_pressure_snapshot()
            .unwrap()
            .object_reclamation_retry_required
    );
    drop(metadata);
    // The next refused round's pass reclaims both candidates' objects.
    now += memory_retry_delay(1);
    control.set_frontend_time(now);
    observed.recv_timeout(Duration::from_secs(30)).unwrap();
    add_suffix(&mut db, 16, 16);
    let occupied = occupy_rest(&resources);
    resume.send(()).unwrap();
    wait_for_denials(&control, 2);
    drop(occupied);
    assert_eq!(
        object_names(&fixture.0, "checkpoint-artifact"),
        published_artifacts
    );
    assert!(
        !db.storage_pressure_snapshot()
            .unwrap()
            .object_reclamation_retry_required
    );
    control.lock().unwrap().catch_up_probe = None;
    control.set_frontend_time(now + memory_retry_delay(2));
    wait_for(&db, |report| report.completed_checkpoints >= 1);
}

/// Cost of one discard object pass (#1743 mark/sweep) on a project with many
/// branches and pinned readers: wall time and catalog metadata lock hold.
///
/// `HAWDB_2081_SWEEP_BRANCHES=50 HAWDB_2081_SWEEP_READERS=10 cargo test --locked
///  -p hawdb --lib measure_discard_sweep_cost -- --ignored --nocapture`
#[test]
#[ignore = "#2081 measurement; set HAWDB_2081_SWEEP_BRANCHES / _READERS"]
fn measure_discard_sweep_cost() {
    let env = |name: &str, default: usize| {
        std::env::var(name)
            .ok()
            .and_then(|value| value.parse().ok())
            .unwrap_or(default)
    };
    let branches = env("HAWDB_2081_SWEEP_BRANCHES", 50);
    let readers = env("HAWDB_2081_SWEEP_READERS", 10);
    let fixture = Fixture::new();
    let mut db = Database::open(&fixture.0).unwrap();
    let mut pinned = Vec::new();
    for round in 0..readers.max(1) {
        add_suffix(&mut db, round as i64 * 64, 64);
        db.checkpoint().unwrap();
        if round < readers {
            // Each reader pins the root of a different generation.
            pinned.push(db.begin_read_transaction().unwrap());
        }
    }
    let main = db
        .describe_branch(crate::BranchSelector::Name("main".into()))
        .unwrap();
    for branch in 0..branches {
        let current = db.current_branch().unwrap().unwrap();
        db.create_branch(crate::BranchCreateRequest {
            name: Some(format!("b{branch}")),
            parent: crate::BranchSelector::Id(main.id),
            expected_source_commit_epoch: current.commit_epoch,
            owner: None,
            idempotency_key: format!("measure-{branch}"),
        })
        .unwrap();
    }
    let inventory = objects(&fixture.0);
    let mut samples = Vec::new();
    for _ in 0..5 {
        let started = Instant::now();
        let held = db
            .runtime
            .get()
            .unwrap()
            .store
            .reclaim_discarded_checkpoint_objects();
        samples.push((started.elapsed(), held));
    }
    // Passes that remove a discarded candidate's closure: the durability
    // barrier then synchronizes every branch directory before unlinking.
    let mut removing = Vec::new();
    for round in 0..5 {
        add_suffix(&mut db, 100_000 + round * 64, 64);
        let runtime = db.runtime.get().unwrap();
        let candidate = runtime
            .store
            .checkpoint_source()
            .prepare_checkpoint_candidate(&runtime.catalog)
            .unwrap()
            .unwrap();
        drop(candidate);
        let before = objects(&fixture.0)["checkpoint-artifact"];
        let started = Instant::now();
        let held = runtime.store.reclaim_discarded_checkpoint_objects();
        let wall = started.elapsed();
        let after = objects(&fixture.0)["checkpoint-artifact"];
        removing.push((wall, held, before.0 - after.0));
        drop(runtime);
    }
    println!(
        "#2081 discard sweep: branches={branches} readers={} objects={inventory:?} \
         steady(wall, metadata_lock_held)={samples:?} \
         removing(wall, metadata_lock_held, artifacts_removed)={removing:?}",
        pinned.len()
    );
}
