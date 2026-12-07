// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

//! Manual automatic-checkpoint catch-up benchmark (#2163).
//!
//! Loads a TPC-C `CUSTOMER`-like table (`rows` rows of about `row-bytes`
//! bytes, composite primary key and one secondary index), checkpoints it,
//! then issues single-row `UPDATE` autocommits at the maximum rate one
//! writer reaches for `seconds`, with the default durability
//! (`SyncOnEveryWrite`) and the default automatic checkpoint owner.
//!
//! It reports the writer's commit latency (p50/p99/p999/max), refusals (any
//! commit error, e.g. `automatic checkpoint capacity` busy), and for every
//! completed automatic checkpoint the window from the owner's `preparing`
//! report to its completion: the commits the writer made in it (all of which
//! the candidate catches up on) and the CPU of the owner thread
//! (`hawdb-checkpoint`, which runs catch-up) and of the preparation
//! scheduler threads (`hawdb-scheduler-*`). `catchup_cpu_ms_per_commit` is the
//! owner-thread CPU divided by those commits, and `catchup_capacity_ratio`
//! is the catch-up rate one owner core sustains (1 / CPU per commit) over the
//! writer's mean commit rate. `report` adds the owner's own counters: the
//! commits catch-up replayed over its wall time (the catch-up throughput,
//! also as a ratio to the writer's rate) and the capacity-fence waits,
//! renewals and refusals. Linux only (`/proc/self/task`).
//!
//! ```text
//! cargo run --release --example checkpoint_catchup_bench -- <new-root> \
//!     [rows=30000] [row-bytes=1000] [seconds=120] [max-age=30] [out=<dir>]
//! ```
//!
//! `max-age` (seconds, default 30) is `automatic_checkpoint_max_age`, so a
//! 120 s run passes at least two automatic checkpoints on a fresh store even
//! before the live-overlay pressure trigger.
//!
//! With `out=<dir>` it writes `summary.json`, `timeline.csv` (one line per
//! second), `checkpoints.csv` and `slow_commits.csv`; the summary also goes
//! to stdout.
//!
//! Waits (#2163): every commit is split into the time it spent in local QoS
//! admission on the writer thread (`qos_slot_wait`: the only way a caller
//! waits for a local QoS slot; single-row commits request none), at the
//! automatic checkpoint frontend (`checkpoint_barrier`: the owner's state
//! lock, the capacity fence and headroom drains; `checkpoint_adoption`:
//! adopting a published checkpoint), and the rest, which the writer thread's
//! `/proc/thread-self/schedstat` splits into on-CPU time, run-queue wait
//! (runnable but not scheduled) and the remainder (blocked: WAL sync,
//! other locks). `waits` gives their distributions, and the distribution of
//! how long catch-up unit groups held the local QoS slot. Every commit over
//! 100 ms is a row of `slow_commits` / `slow_commits.csv`.

use hawdb::{AutomaticCheckpointReport, Database, DatabaseConfig, Value};
use serde_json::json;
use std::collections::BTreeMap;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

const DISTRICTS: u64 = 10;
const LOAD_BATCH: u64 = 500;
const CPU_SAMPLE: Duration = Duration::from_millis(100);
const REPORT_SAMPLE: Duration = Duration::from_millis(20);

struct Options {
    root: PathBuf,
    rows: u64,
    row_bytes: usize,
    seconds: u64,
    max_age: Duration,
    out: Option<PathBuf>,
}

fn options() -> Options {
    let mut args = std::env::args().skip(1);
    let root = PathBuf::from(args.next().expect(
        "usage: checkpoint_catchup_bench <new-root> [rows=N] [row-bytes=N] [seconds=N] [max-age=SECS] [out=DIR]",
    ));
    let mut options = Options {
        root,
        rows: 30_000,
        row_bytes: 1_000,
        seconds: 120,
        max_age: Duration::from_secs(30),
        out: None,
    };
    for arg in args {
        let (key, value) = arg
            .split_once('=')
            .unwrap_or_else(|| panic!("unknown option: {arg}"));
        match key {
            "rows" => options.rows = value.parse().expect("rows"),
            "row-bytes" => options.row_bytes = value.parse().expect("row-bytes"),
            "seconds" => options.seconds = value.parse().expect("seconds"),
            "max-age" => {
                options.max_age = Duration::from_secs(value.parse().expect("max-age seconds"))
            }
            "out" => options.out = Some(PathBuf::from(value)),
            _ => panic!("unknown option: {arg}"),
        }
    }
    assert!(options.rows >= DISTRICTS && options.row_bytes >= 64 && options.seconds > 0);
    options
}

/// Thread CPU seconds from `/proc/self/task`, summed per thread-name group.
#[derive(Debug, Clone, Copy, Default)]
struct Cpu {
    owner: f64,
    scheduler: f64,
    process: f64,
}

fn sample_cpu() -> Cpu {
    let ticks = 100.0; // USER_HZ on Linux.
    let mut cpu = Cpu::default();
    let Ok(tasks) = std::fs::read_dir("/proc/self/task") else {
        return cpu;
    };
    for task in tasks.flatten() {
        let path = task.path();
        let (Ok(name), Ok(stat)) = (
            std::fs::read_to_string(path.join("comm")),
            std::fs::read_to_string(path.join("stat")),
        ) else {
            continue;
        };
        let Some((_, fields)) = stat.rsplit_once(')') else {
            continue;
        };
        let fields = fields.split_whitespace().collect::<Vec<_>>();
        let used = (fields[11].parse::<f64>().unwrap_or(0.0)
            + fields[12].parse::<f64>().unwrap_or(0.0))
            / ticks;
        let name = name.trim();
        cpu.process += used;
        // `comm` keeps 15 bytes: "hawdb-checkpoint" reads "hawdb-checkpoin".
        if name.starts_with("hawdb-checkpoin") {
            cpu.owner += used;
        } else if name.starts_with("hawdb-schedule") {
            cpu.scheduler += used;
        }
    }
    cpu
}

#[derive(Debug, Clone, Copy)]
struct ReportSample {
    at: f64,
    commits: u64,
    preparing: bool,
    completed: u64,
}

fn main() {
    let options = options();
    assert!(!options.root.exists(), "fixture path must be new");
    let config = DatabaseConfig {
        automatic_checkpoint_max_age: options.max_age,
        ..DatabaseConfig::default()
    };
    let mut db = Database::open_with_config(&options.root, config).expect("database opens");
    load(&mut db, &options);

    let started = Instant::now();
    let stop = Arc::new(AtomicBool::new(false));
    let cpu_samples = Arc::new(Mutex::new(Vec::<(f64, Cpu)>::new()));
    let sampler = {
        let stop = stop.clone();
        let samples = cpu_samples.clone();
        std::thread::spawn(move || {
            while !stop.load(Ordering::Relaxed) {
                let cpu = sample_cpu();
                samples
                    .lock()
                    .unwrap()
                    .push((started.elapsed().as_secs_f64(), cpu));
                std::thread::sleep(CPU_SAMPLE);
            }
        })
    };

    let mut rng = Xorshift(0x9E37_79B9_7F4A_7C15);
    let mut latencies_us = Vec::<u32>::with_capacity(200_000);
    let mut per_second = BTreeMap::<u64, (u64, u32)>::new();
    let mut refusals = Vec::<serde_json::Value>::new();
    let mut reports = Vec::<ReportSample>::new();
    let mut waits = Vec::<CommitWaits>::with_capacity(200_000);
    let mut slow = Vec::<(f64, CommitWaits)>::new();
    let groups_before = hawdb_storage::background::unstable::checkpoint_unit_group_stats();
    let mut last_report = Instant::now() - REPORT_SAMPLE;
    let initial = db
        .automatic_checkpoint_report()
        .unwrap()
        .expect("automatic checkpoints are enabled");
    let writer_started = Instant::now();
    let deadline = writer_started + Duration::from_secs(options.seconds);
    let mut commits = 0u64;
    while Instant::now() < deadline {
        let now = Instant::now();
        if now.duration_since(last_report) >= REPORT_SAMPLE {
            last_report = now;
            let report = db.automatic_checkpoint_report().unwrap().unwrap();
            reports.push(ReportSample {
                at: started.elapsed().as_secs_f64(),
                commits,
                preparing: report.preparing,
                completed: report.completed_checkpoints,
            });
        }
        let district = rng.next() % DISTRICTS + 1;
        let customer = rng.next() % (options.rows / DISTRICTS) + 1;
        let balance = (rng.next() % 1_000_000) as f64 / 100.0;
        let _ = hawdb_qos::unstable::take_thread_local_qos_admissions();
        let _ = hawdb::unstable::take_automatic_checkpoint_thread_waits();
        let sched_before = schedstat();
        let attempt = Instant::now();
        let result = (|| {
            let mut transaction = db.begin_transaction()?;
            transaction.query_sql_with_params(
                "UPDATE customer SET c_balance = $1 WHERE c_w_id = 1 AND c_d_id = $2 AND c_id = $3",
                &[
                    Value::Float(balance),
                    Value::Int(district as i64),
                    Value::Int(customer as i64),
                ],
            )?;
            transaction.commit()
        })();
        let latency = attempt.elapsed();
        let sched_after = schedstat();
        let qos = hawdb_qos::unstable::take_thread_local_qos_admissions();
        let checkpoint = hawdb::unstable::take_automatic_checkpoint_thread_waits();
        let commit_waits = CommitWaits {
            latency,
            qos_admissions: qos.admissions,
            qos_slot_wait: qos.waited,
            barrier_waits: checkpoint.barrier_waits,
            barrier: checkpoint.barrier,
            barrier_lock: checkpoint.barrier_lock,
            adoptions: checkpoint.adoptions,
            adoption: checkpoint.adoption,
            on_cpu: Duration::from_nanos(sched_after.0.saturating_sub(sched_before.0)),
            run_queue: Duration::from_nanos(sched_after.1.saturating_sub(sched_before.1)),
        };
        waits.push(commit_waits);
        if latency > SLOW_COMMIT {
            slow.push((started.elapsed().as_secs_f64(), commit_waits));
        }
        let second = writer_started.elapsed().as_secs();
        let entry = per_second.entry(second).or_default();
        entry.1 = entry
            .1
            .max(latency.as_micros().min(u32::MAX as u128) as u32);
        match result {
            Ok(_) => {
                commits += 1;
                entry.0 += 1;
                latencies_us.push(latency.as_micros().min(u32::MAX as u128) as u32);
            }
            Err(error) => {
                eprintln!(
                    "REFUSED at={:.3}s waited={:.3}s code={} {}",
                    started.elapsed().as_secs_f64(),
                    latency.as_secs_f64(),
                    error.code(),
                    error
                );
                refusals.push(json!({
                    "at_s": started.elapsed().as_secs_f64(),
                    "waited_s": latency.as_secs_f64(),
                    "code": error.code(),
                    "error": error.to_string(),
                }));
            }
        }
    }
    let writer_seconds = writer_started.elapsed().as_secs_f64();
    let report = db.automatic_checkpoint_report().unwrap().unwrap();
    reports.push(ReportSample {
        at: started.elapsed().as_secs_f64(),
        commits,
        preparing: report.preparing,
        completed: report.completed_checkpoints,
    });
    stop.store(true, Ordering::Relaxed);
    sampler.join().unwrap();
    let cpu_samples = std::mem::take(&mut *cpu_samples.lock().unwrap());

    let checkpoints = checkpoint_windows(&reports, &cpu_samples);
    let writer_rate = commits as f64 / writer_seconds;
    let mut sorted = latencies_us.clone();
    sorted.sort_unstable();
    let percentile = |p: f64| -> f64 {
        if sorted.is_empty() {
            return 0.0;
        }
        let index = ((sorted.len() as f64 * p).ceil() as usize).clamp(1, sorted.len()) - 1;
        sorted[index] as f64 / 1000.0
    };
    let (window_commits, window_owner_cpu) = checkpoints
        .iter()
        .fold((0u64, 0.0f64), |(commits, cpu), window| {
            (commits + window.commits, cpu + window.owner_cpu)
        });
    let cpu_per_commit_ms = if window_commits == 0 {
        None
    } else {
        Some(window_owner_cpu * 1000.0 / window_commits as f64)
    };
    let capacity = cpu_per_commit_ms.map(|ms| 1000.0 / ms);
    let summary = json!({
        "protocol": "hawdb-checkpoint-catchup-bench-v1",
        "rows": options.rows,
        "max_age_s": options.max_age.as_secs(),
        "row_bytes": options.row_bytes,
        "writer_seconds": writer_seconds,
        "commits": commits,
        "refusals": refusals.len(),
        "refusal_samples": refusals.iter().take(10).collect::<Vec<_>>(),
        "writer_commits_per_second": writer_rate,
        "latency_ms": {
            "p50": percentile(0.50),
            "p99": percentile(0.99),
            "p999": percentile(0.999),
            "max": sorted.last().map_or(0.0, |max| *max as f64 / 1000.0),
        },
        "automatic_checkpoints": report.completed_checkpoints - initial.completed_checkpoints,
        "deferred_attempts": report.deferred_attempts - initial.deferred_attempts,
        "failed_attempts": report.failed_attempts - initial.failed_attempts,
        "checkpoint_windows": checkpoints.iter().map(CheckpointWindow::json).collect::<Vec<_>>(),
        "catchup_cpu_ms_per_commit": cpu_per_commit_ms,
        "catchup_commits_per_owner_cpu_second": capacity,
        "catchup_capacity_ratio": capacity.map(|capacity| capacity / writer_rate),
        "process_cpu_seconds": cpu_samples.last().map(|(_, cpu)| cpu.process),
        "report": report_json(&initial, &report, writer_rate),
        "waits": waits_json(&waits, &groups_before),
        "slow_commits": slow.iter().map(|(at, waits)| waits.json(*at)).collect::<Vec<_>>(),
    });
    let text = serde_json::to_string_pretty(&summary).unwrap();
    println!("{text}");
    if let Some(out) = &options.out {
        std::fs::create_dir_all(out).unwrap();
        std::fs::write(out.join("summary.json"), &text).unwrap();
        let mut timeline = String::from("second,commits,max_latency_ms\n");
        for (second, (count, max)) in &per_second {
            timeline.push_str(&format!("{second},{count},{:.3}\n", *max as f64 / 1000.0));
        }
        std::fs::write(out.join("timeline.csv"), timeline).unwrap();
        let mut rows = String::from(
            "start_s,end_s,commits,owner_cpu_s,scheduler_cpu_s,owner_cpu_ms_per_commit\n",
        );
        for window in &checkpoints {
            rows.push_str(&format!(
                "{:.3},{:.3},{},{:.3},{:.3},{}\n",
                window.start,
                window.end,
                window.commits,
                window.owner_cpu,
                window.scheduler_cpu,
                window
                    .cpu_per_commit_ms()
                    .map_or_else(String::new, |ms| format!("{ms:.4}"))
            ));
        }
        std::fs::write(out.join("checkpoints.csv"), rows).unwrap();
        let mut rows = String::from(
            "at_s,latency_ms,qos_slot_wait_ms,qos_admissions,checkpoint_barrier_ms,\
             barrier_waits,checkpoint_barrier_lock_ms,checkpoint_adoption_ms,adoptions,rest_ms,rest_on_cpu_ms,\
             rest_run_queue_ms,rest_blocked_ms\n",
        );
        for (at, waits) in &slow {
            let split = waits.rest_split();
            rows.push_str(&format!(
                "{at:.3},{:.3},{:.3},{},{:.3},{},{:.3},{:.3},{},{:.3},{:.3},{:.3},{:.3}\n",
                ms(waits.latency),
                ms(waits.qos_slot_wait),
                waits.qos_admissions,
                ms(waits.barrier),
                waits.barrier_waits,
                ms(waits.barrier_lock),
                ms(waits.adoption),
                waits.adoptions,
                ms(waits.rest()),
                ms(split.0),
                ms(split.1),
                ms(split.2),
            ));
        }
        std::fs::write(out.join("slow_commits.csv"), rows).unwrap();
    }
    drop(db);
    let _ = std::fs::remove_dir_all(&options.root);
}

/// Commits slower than this are listed with their waits.
const SLOW_COMMIT: Duration = Duration::from_millis(100);

fn ms(duration: Duration) -> f64 {
    duration.as_secs_f64() * 1000.0
}

/// The writer thread's on-CPU and run-queue nanoseconds so far
/// (`/proc/thread-self/schedstat`; zeros where unavailable).
fn schedstat() -> (u64, u64) {
    let Ok(text) = std::fs::read_to_string("/proc/thread-self/schedstat") else {
        return (0, 0);
    };
    let mut fields = text
        .split_whitespace()
        .map(|field| field.parse().unwrap_or(0));
    (fields.next().unwrap_or(0), fields.next().unwrap_or(0))
}

/// Where one commit's time went (#2163).
#[derive(Debug, Clone, Copy)]
struct CommitWaits {
    latency: Duration,
    qos_admissions: u64,
    qos_slot_wait: Duration,
    barrier_waits: u64,
    barrier: Duration,
    barrier_lock: Duration,
    adoptions: u64,
    adoption: Duration,
    on_cpu: Duration,
    run_queue: Duration,
}

impl CommitWaits {
    fn rest(&self) -> Duration {
        self.latency
            .saturating_sub(self.qos_slot_wait)
            .saturating_sub(self.barrier)
            .saturating_sub(self.adoption)
    }

    /// The rest split into on-CPU time, run-queue wait and blocked time.
    /// The thread's CPU and run-queue time over the whole commit is charged
    /// to the rest first: the measured waits block or spin briefly.
    fn rest_split(&self) -> (Duration, Duration, Duration) {
        let rest = self.rest();
        let on_cpu = self.on_cpu.min(rest);
        let run_queue = self.run_queue.min(rest - on_cpu);
        (on_cpu, run_queue, rest - on_cpu - run_queue)
    }

    fn json(&self, at: f64) -> serde_json::Value {
        let split = self.rest_split();
        json!({
            "at_s": at,
            "latency_ms": ms(self.latency),
            "qos_slot_wait_ms": ms(self.qos_slot_wait),
            "qos_admissions": self.qos_admissions,
            "checkpoint_barrier_ms": ms(self.barrier),
            "barrier_waits": self.barrier_waits,
            "checkpoint_barrier_lock_ms": ms(self.barrier_lock),
            "checkpoint_adoption_ms": ms(self.adoption),
            "adoptions": self.adoptions,
            "rest_ms": ms(self.rest()),
            "rest_on_cpu_ms": ms(split.0),
            "rest_run_queue_ms": ms(split.1),
            "rest_blocked_ms": ms(split.2),
        })
    }
}

/// p50/p99/max (ms) of a per-commit duration.
fn distribution(values: impl Iterator<Item = Duration>) -> serde_json::Value {
    let mut values = values.collect::<Vec<_>>();
    values.sort_unstable();
    let at = |p: f64| -> f64 {
        if values.is_empty() {
            return 0.0;
        }
        let index = ((values.len() as f64 * p).ceil() as usize).clamp(1, values.len()) - 1;
        ms(values[index])
    };
    json!({
        "p50_ms": at(0.50),
        "p99_ms": at(0.99),
        "max_ms": values.last().map_or(0.0, |max| ms(*max)),
        "nonzero": values.iter().filter(|value| !value.is_zero()).count(),
    })
}

fn waits_json(
    waits: &[CommitWaits],
    groups_before: &hawdb_storage::background::unstable::CheckpointUnitGroupStats,
) -> serde_json::Value {
    let groups = hawdb_storage::background::unstable::checkpoint_unit_group_stats();
    let buckets = groups
        .hold_buckets
        .iter()
        .zip(groups_before.hold_buckets.iter())
        .map(|(after, before)| after - before)
        .collect::<Vec<_>>();
    let count = buckets.iter().sum::<u64>();
    // Upper bound of the bucket holding the p-th hold: `[2^i, 2^(i+1))` ns.
    let bound = |p: f64| -> Option<f64> {
        let rank = ((count as f64 * p).ceil() as u64).max(1);
        let mut seen = 0;
        buckets.iter().enumerate().find_map(|(index, bucket)| {
            seen += bucket;
            (seen >= rank).then(|| (1u64 << (index + 1)) as f64 / 1e6)
        })
    };
    json!({
        "commits": waits.len(),
        "commits_requesting_qos_slot": waits.iter().filter(|waits| waits.qos_admissions > 0).count(),
        "qos_slot_wait": distribution(waits.iter().map(|waits| waits.qos_slot_wait)),
        "checkpoint_barrier": distribution(waits.iter().map(|waits| waits.barrier)),
        "checkpoint_barrier_lock": distribution(waits.iter().map(|waits| waits.barrier_lock)),
        "checkpoint_adoption": distribution(waits.iter().map(|waits| waits.adoption)),
        "run_queue": distribution(waits.iter().map(|waits| waits.run_queue)),
        "group_hold": {
            "groups": count,
            "capped_groups": groups.capped_groups - groups_before.capped_groups,
            "p50_ms_upper_bound": bound(0.50),
            "p99_ms_upper_bound": bound(0.99),
            "max_ms": groups.max_hold_nanos as f64 / 1e6,
        },
    })
}

/// The owner's own catch-up and capacity-fence counters over the run, and
/// the backlog at its end (#2163).
fn report_json(
    initial: &AutomaticCheckpointReport,
    report: &AutomaticCheckpointReport,
    writer_rate: f64,
) -> serde_json::Value {
    let commits = report.catch_up_commits - initial.catch_up_commits;
    let seconds = (report.catch_up_time - initial.catch_up_time).as_secs_f64();
    let throughput = (seconds > 0.0).then(|| commits as f64 / seconds);
    json!({
        "catch_up_commits": commits,
        "catch_up_seconds": seconds,
        "catch_up_commits_per_second": throughput,
        "catch_up_throughput_ratio": throughput.map(|throughput| throughput / writer_rate),
        "capacity_fence_waits": report.capacity_fence_waits - initial.capacity_fence_waits,
        "capacity_fence_renewals": report.capacity_fence_renewals - initial.capacity_fence_renewals,
        "capacity_fence_refusals": report.capacity_fence_refusals - initial.capacity_fence_refusals,
        "last_capacity_fence": report.last_capacity_fence.map(|fence| format!("{fence:?}")),
        "backlog": report.backlog.map(|backlog| format!("{backlog:?}")),
    })
}

struct CheckpointWindow {
    start: f64,
    end: f64,
    commits: u64,
    owner_cpu: f64,
    scheduler_cpu: f64,
}

impl CheckpointWindow {
    fn cpu_per_commit_ms(&self) -> Option<f64> {
        (self.commits > 0).then(|| self.owner_cpu * 1000.0 / self.commits as f64)
    }

    fn json(&self) -> serde_json::Value {
        json!({
            "start_s": self.start,
            "end_s": self.end,
            "commits": self.commits,
            "owner_cpu_s": self.owner_cpu,
            "scheduler_cpu_s": self.scheduler_cpu,
            "owner_cpu_ms_per_commit": self.cpu_per_commit_ms(),
        })
    }
}

/// One window per completed checkpoint: from the first `preparing` sample
/// after the previous completion to the first sample that counts it.
fn checkpoint_windows(reports: &[ReportSample], cpu: &[(f64, Cpu)]) -> Vec<CheckpointWindow> {
    let cpu_at = |at: f64| -> Cpu {
        let index = cpu.partition_point(|(sampled, _)| *sampled <= at);
        cpu.get(index.saturating_sub(1))
            .map(|(_, cpu)| *cpu)
            .unwrap_or_default()
    };
    let mut windows = Vec::new();
    let mut start: Option<ReportSample> = None;
    let mut completed = reports.first().map_or(0, |report| report.completed);
    for report in reports {
        if report.completed != completed {
            if let Some(begin) = start.take() {
                let (from, to) = (cpu_at(begin.at), cpu_at(report.at));
                windows.push(CheckpointWindow {
                    start: begin.at,
                    end: report.at,
                    commits: report.commits - begin.commits,
                    owner_cpu: to.owner - from.owner,
                    scheduler_cpu: to.scheduler - from.scheduler,
                });
            }
            completed = report.completed;
        }
        if report.preparing && start.is_none() {
            start = Some(*report);
        }
    }
    windows
}

fn load(db: &mut Database, options: &Options) {
    db.query_sql(
        "CREATE TABLE customer (c_w_id BIGINT NOT NULL, c_d_id BIGINT NOT NULL, \
         c_id BIGINT NOT NULL, c_last TEXT NOT NULL, c_balance DOUBLE PRECISION NOT NULL, \
         c_data TEXT NOT NULL, PRIMARY KEY (c_w_id, c_d_id, c_id))",
    )
    .expect("table is created");
    db.query_sql("CREATE INDEX idx_customer_last ON customer (c_w_id, c_d_id, c_last)")
        .expect("index is created");
    let per_district = options.rows / DISTRICTS;
    let pad = "x".repeat(options.row_bytes.saturating_sub(64));
    let mut loaded = 0u64;
    while loaded < per_district * DISTRICTS {
        let mut transaction = db.begin_transaction().unwrap();
        for row in loaded..(loaded + LOAD_BATCH).min(per_district * DISTRICTS) {
            transaction
                .query_sql_with_params(
                    "INSERT INTO customer VALUES (1, $1, $2, $3, 0.0, $4)",
                    &[
                        Value::Int((row / per_district + 1) as i64),
                        Value::Int((row % per_district + 1) as i64),
                        Value::String(format!("LAST{:05}", row % 1000)),
                        Value::String(format!("{row:016}{pad}")),
                    ],
                )
                .unwrap();
        }
        transaction.commit().unwrap();
        loaded = (loaded + LOAD_BATCH).min(per_district * DISTRICTS);
    }
    db.checkpoint().expect("load checkpoint succeeds");
}

struct Xorshift(u64);

impl Xorshift {
    fn next(&mut self) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0
    }
}
