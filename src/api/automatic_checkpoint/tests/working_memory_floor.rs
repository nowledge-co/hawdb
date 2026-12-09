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

//! The derived per-checkpoint working-memory floor, its per-source breakdown
//! and its up-front admission (#2081 follow-up).

use super::*;
use crate::Value;
use hawdb_storage::background::{
    CheckpointChargeLedger, CheckpointChargeScaling, CheckpointChargeSource,
};
use hawdb_storage::canonical::{CanonicalCheckpointWriterFloor, CanonicalSegmentConfig};
use hawdb_storage::property_spill::PropertySpillConfig;
use std::collections::BTreeMap;

/// Headroom above the floor for the sweep governor: the floor admits the
/// round's fixed charges up front; the margin covers what is charged beyond
/// it (row capture and planner growth, permit payloads).
const SWEEP_GOVERNOR_MARGIN_BYTES: u64 = 8 * 1024 * 1024;
const SWEEP_GOVERNOR_BYTES: u64 =
    CHECKPOINT_WORKING_MEMORY_FLOOR_BYTES + SWEEP_GOVERNOR_MARGIN_BYTES;
const NODE_BODY_BYTES: usize = 4 * 1024;
const ROW_BODY_BYTES: usize = 1024;
/// At 1x the canonical node data is as large as the sweep governor.
const NODES_1X: i64 = (SWEEP_GOVERNOR_BYTES / NODE_BODY_BYTES as u64) as i64;
/// Relational rows changed since the last checkpoint at 1x. Their 8x step
/// stays inside the default live overlay envelope, so loading never waits for
/// a checkpoint.
const ROWS_1X: i64 = 2048;

struct Measured {
    ledger: Arc<CheckpointChargeLedger>,
    report: hawdb_qos::RuntimeMaintenanceMemoryReport,
    row_limit_bytes: u64,
    heap: Option<crate::test_heap::HeapPeaks>,
}

impl Measured {
    fn peak(&self, source: CheckpointChargeSource) -> u64 {
        self.ledger.totals(source).peak_bytes
    }

    fn peak_sum(&self, scaling: CheckpointChargeScaling) -> u64 {
        CheckpointChargeSource::ALL
            .into_iter()
            .filter(|source| source.scaling() == scaling)
            .map(|source| self.peak(source))
            .sum()
    }
}

fn load(db: &mut Database, nodes: i64, rows: i64) {
    for chunk in (0..nodes).collect::<Vec<_>>().chunks(512) {
        let mut transaction = db.begin_transaction().unwrap();
        for &id in chunk {
            transaction
                .query_with_params(
                    "CREATE (:Floor {id: $id, body: $body})",
                    &BTreeMap::from([
                        ("id".into(), Value::Int(id)),
                        ("body".into(), Value::String("n".repeat(NODE_BODY_BYTES))),
                    ]),
                )
                .unwrap();
        }
        transaction.commit().unwrap();
    }
    for chunk in (0..rows).collect::<Vec<_>>().chunks(512) {
        let mut transaction = db.begin_transaction().unwrap();
        for &id in chunk {
            transaction
                .query_sql_with_params(
                    "INSERT INTO floor_rows (id, body) VALUES ($1, $2)",
                    &[Value::Int(id), Value::String("r".repeat(ROW_BODY_BYTES))],
                )
                .unwrap();
        }
        transaction.commit().unwrap();
    }
}

/// One automatic checkpoint of `nodes` canonical nodes and `rows` changed
/// relational rows on `resources`, with every charge attributed by source.
fn measure(resources: &RuntimeGovernor, nodes: i64, rows: i64, heap: bool) -> Measured {
    let fixture = Fixture::new();
    let mut db = Database::open_with_config(
        &fixture.0,
        DatabaseConfig {
            automatic_checkpoint_max_age: Duration::from_millis(20),
            ..DatabaseConfig::default()
        },
    )
    .unwrap();
    let suspension = db.runtime.suspend_automatic_checkpoint().unwrap();
    db.query_sql("CREATE TABLE floor_rows (id BIGINT PRIMARY KEY, body TEXT)")
        .unwrap();
    // The rows below are a live delta over this canonical row base, so the
    // checkpoint captures and plans them (#2069).
    db.checkpoint().unwrap();
    load(&mut db, nodes, rows);
    let row_limit_bytes = db
        .runtime
        .get_read()
        .unwrap()
        .store()
        .checkpoint_row_capture_limits()
        .max_bytes
        .get() as u64;
    db.set_runtime_governor(resources.clone());
    let ledger = CheckpointChargeLedger::new();
    let control = db.runtime.checkpoint_control_for_test();
    control.lock().unwrap().charge_ledger = Some(ledger.clone());
    if heap {
        crate::test_heap::start();
    }
    drop(suspension);
    let deadline = Instant::now() + Duration::from_secs(300);
    loop {
        let report = db.automatic_checkpoint_report().unwrap().unwrap();
        // A charge beyond the governor (for example a writer buffer grown
        // across segments) fails here at once instead of at the deadline.
        assert!(
            report.preparation_memory_denial.is_none()
                && report.preparation_admission_denial.is_none(),
            "{report:?}"
        );
        if report.completed_checkpoints >= 1 {
            break;
        }
        // Poll without allocating while the heap is counted.
        assert!(Instant::now() < deadline, "{report:?}");
        std::thread::sleep(Duration::from_millis(5));
    }
    let heap = heap.then(crate::test_heap::finish);
    let report = control.lock().unwrap().completed_memory_report.unwrap();
    let count = db
        .query("MATCH (n:Floor) RETURN count(n) AS count")
        .unwrap()
        .rows[0]["count"]
        .clone();
    assert_eq!(count, Value::Int(nodes));
    drop(control);
    drop(db);
    Measured {
        ledger,
        report,
        row_limit_bytes,
        heap,
    }
}

#[test]
fn floor_covers_derived_terms_and_reserves_64_mib() {
    let writer = CanonicalCheckpointWriterFloor::new(
        CanonicalSegmentConfig::default(),
        PropertySpillConfig::default(),
    );
    assert!(
        CHECKPOINT_WORKING_MEMORY_FLOOR_BYTES
            >= writer.record_buffer
                + writer.key_arrays
                + writer.descriptor_page
                + writer.spill_block
                + OWNER_MEMORY_BYTES
    );
    let target = CanonicalSegmentConfig::default().target_segment_bytes.get();
    assert_eq!(writer.record_buffer, 3 * target);
    // Flush-time terms fit inside the growth-copy moment.
    assert!(2 * target + writer.blooms + writer.descriptor_value <= writer.record_buffer);
    // The documented default value.
    assert_eq!(CHECKPOINT_WORKING_MEMORY_FLOOR_BYTES, 64 * 1024 * 1024);
}

/// Scales canonical nodes and changed relational rows together. The fixed
/// sources' peaks stay within the floor at every step (a writer buffer that
/// grew across segments would break this at 2x), and the row-proportional
/// sources stay within twice the #2065 capture envelope.
#[test]
fn checkpoint_charges_stay_within_the_floor_and_row_envelope_from_1x_to_8x() {
    let resources = governor(SWEEP_GOVERNOR_BYTES);
    let writer_floor = CanonicalCheckpointWriterFloor::DEFAULT.total();
    for scale in [1, 2, 4, 8] {
        let measured = measure(&resources, NODES_1X * scale, ROWS_1X * scale, false);
        let fixed = measured.peak_sum(CheckpointChargeScaling::Fixed);
        let rows = measured.peak_sum(CheckpointChargeScaling::ProportionalToRows);
        let writer = [
            CheckpointChargeSource::WriterRecords,
            CheckpointChargeSource::WriterKeys,
            CheckpointChargeSource::WriterMetadata,
            CheckpointChargeSource::CanonicalWriter,
        ]
        .into_iter()
        .map(|source| measured.peak(source))
        .sum::<u64>();
        let governor_peak =
            measured.report.peak_accounted_bytes + measured.report.upfront_reserved_bytes;
        eprintln!(
            "floor sweep {scale}x: nodes={} rows={} governor_peak={governor_peak} \
             fixed_sum={fixed} writer_sum={writer} rows_sum={rows} row_envelope={}",
            NODES_1X * scale,
            ROWS_1X * scale,
            2 * measured.row_limit_bytes
        );
        for source in CheckpointChargeSource::ALL {
            let totals = measured.ledger.totals(source);
            eprintln!(
                "  {source:?} ({:?}): peak={} reserved={}",
                source.scaling(),
                totals.peak_bytes,
                totals.reserved_bytes
            );
        }
        assert!(writer <= writer_floor, "{scale}x writer {writer}");
        assert!(
            fixed + OWNER_MEMORY_BYTES <= CHECKPOINT_WORKING_MEMORY_FLOOR_BYTES,
            "{scale}x fixed {fixed}"
        );
        assert!(
            measured.peak(CheckpointChargeSource::RowCapture) <= measured.row_limit_bytes
                && measured.peak(CheckpointChargeSource::RowPlanner) <= measured.row_limit_bytes,
            "{scale}x rows {rows}"
        );
        assert!(rows <= 2 * measured.row_limit_bytes);
        // Attribution covers what the governor charged, but for permit payloads.
        assert!(measured.ledger.peak_bytes() <= measured.report.peak_accounted_bytes);
        assert!(governor_peak <= CHECKPOINT_WORKING_MEMORY_FLOOR_BYTES + rows);
    }
}

fn wait_report(db: &Database, predicate: impl Fn(&AutomaticCheckpointReport) -> bool) {
    let deadline = Instant::now() + Duration::from_secs(60);
    loop {
        let report = db.automatic_checkpoint_report().unwrap().unwrap();
        if predicate(&report) {
            return;
        }
        assert!(Instant::now() < deadline, "{report:?}");
        std::thread::sleep(Duration::from_millis(5));
    }
}

fn small_database(fixture: &Fixture, resources: &RuntimeGovernor) -> Database {
    let mut db = Database::open_with_config(
        &fixture.0,
        DatabaseConfig {
            automatic_checkpoint_max_age: Duration::from_millis(20),
            ..DatabaseConfig::default()
        },
    )
    .unwrap();
    let suspension = db.runtime.suspend_automatic_checkpoint().unwrap();
    for id in 0..64 {
        db.query_with_params(
            "CREATE (:Floor {id: $id})",
            &BTreeMap::from([("id".into(), Value::Int(id))]),
        )
        .unwrap();
    }
    db.set_runtime_governor(resources.clone());
    drop(suspension);
    db
}

/// Below the floor no round can ever fit: the owner refuses each one before
/// planning, typed and not retryable, and holds no memory.
#[test]
fn owner_refuses_rounds_before_planning_when_capacity_is_below_the_floor() {
    let fixture = Fixture::new();
    let resources = governor(CHECKPOINT_WORKING_MEMORY_FLOOR_BYTES - 1);
    let db = small_database(&fixture, &resources);
    wait_report(&db, |report| report.preparation_admission_denial.is_some());
    let report = db.automatic_checkpoint_report().unwrap().unwrap();
    let denial = report.preparation_admission_denial.unwrap();
    assert_eq!(denial.code, RuntimeAdmissionCode::MemorySaturated);
    assert_eq!(denial.requested, CHECKPOINT_WORKING_MEMORY_FLOOR_BYTES);
    assert_eq!(denial.available, CHECKPOINT_WORKING_MEMORY_FLOOR_BYTES - 1);
    assert!(!denial.retryable);
    assert!(!HawDBError::from(denial).is_retryable());
    assert_eq!(report.planning_scans, 0, "{report:?}");
    assert_eq!(report.completed_checkpoints, 0);
    assert_eq!(report.operation_failures, 0);
    let stall = db.automatic_checkpoint_stall().unwrap().unwrap();
    assert!(stall.capacity_below_checkpoint_floor);
    assert_eq!(
        stall.last_memory_denial_bytes,
        Some(CHECKPOINT_WORKING_MEMORY_FLOOR_BYTES)
    );
    assert_eq!(resources.snapshot().admitted_memory_bytes, 0);
    assert!(!db
        .runtime
        .checkpoint_control_for_test()
        .can_drain_for_headroom());
}

/// At or above the floor a refused up-front admission is retryable: other
/// work holds the memory. The round completes once it is freed.
#[test]
fn crowded_out_floor_admission_is_retryable_and_completes_once_memory_frees() {
    let fixture = Fixture::new();
    let resources = governor(CHECKPOINT_WORKING_MEMORY_FLOOR_BYTES + 1024 * 1024);
    let competing = resources
        .try_admit(RuntimeWorkRequest::foreground_query(1, 0))
        .unwrap();
    let held = competing.reserve_retained_memory(2 * 1024 * 1024).unwrap();
    drop(competing);
    let db = small_database(&fixture, &resources);
    wait_report(&db, |report| report.preparation_admission_denial.is_some());
    let report = db.automatic_checkpoint_report().unwrap().unwrap();
    let denial = report.preparation_admission_denial.unwrap();
    assert_eq!(denial.code, RuntimeAdmissionCode::MemorySaturated);
    assert!(denial.retryable, "{denial:?}");
    assert!(HawDBError::from(denial).is_retryable());
    assert_eq!(report.completed_checkpoints, 0);
    let stall = db.automatic_checkpoint_stall().unwrap().unwrap();
    assert!(!stall.capacity_below_checkpoint_floor);
    // Nothing but the competing owner holds memory between rounds.
    assert_eq!(resources.snapshot().admitted_memory_bytes, 2 * 1024 * 1024);
    drop(held);
    wait_report(&db, |report| report.completed_checkpoints >= 1);
    let snapshot = resources.snapshot();
    let selected = db
        .runtime
        .checkpoint_control_for_test()
        .lock()
        .unwrap()
        .completed_memory_report
        .unwrap();
    // The unused floor returned when the candidate was published.
    assert!(
        selected.upfront_floor_bytes < CHECKPOINT_WORKING_MEMORY_FLOOR_BYTES - OWNER_MEMORY_BYTES,
        "{selected:?} {snapshot:?}"
    );
}

/// Process heap of one automatic checkpoint against its governor charges,
/// per stage. Ignored by default: it reports only, and only alone in the
/// process is the heap counter meaningful.
///
/// `cargo test -p hawdb --lib uncharged_checkpoint_heap -- --ignored --nocapture --test-threads 1`
#[test]
#[ignore = "#2081 measurement; run alone"]
fn measure_uncharged_checkpoint_heap() {
    let resources = governor(SWEEP_GOVERNOR_BYTES);
    for scale in [1, 8] {
        let measured = measure(&resources, NODES_1X * scale, ROWS_1X * scale, true);
        let heap = measured.heap.unwrap();
        let charged = measured.report.peak_accounted_bytes + measured.report.upfront_reserved_bytes;
        eprintln!(
            "heap {scale}x: process_heap_peak={} governor_charged_peak={charged} \
             max_uncharged={}",
            heap.peak, heap.gap
        );
        for source in CheckpointChargeSource::ALL {
            eprintln!(
                "  {source:?}: heap_peak_during={} max_uncharged_during={} charge_peak={}",
                heap.by_source[source.ordinal()],
                heap.gap_by_source[source.ordinal()],
                measured.peak(source)
            );
        }
    }
}

/// Bytes of the first node's body: with its compact v10 framing, label and
/// property header the encoded record is just under 1/128 of the target
/// segment, so the record buffer's capacity doubles from it to just under the
/// target and the last growth copy holds about 3 x target at once.
const REACHABLE_FIRST_BODY_BYTES: usize = 32_680;
/// Minimal nodes (with fixed padding to stay fast under v10 varint encoding)
/// that fill the rest of that first segment.
const REACHABLE_SMALL_NODES: i64 = 118_000;
const REACHABLE_SMALL_NODE_PAD: &str = "01234567890123456789012345678901";

/// The record-buffer term of the floor is reachable, not only a bound: a
/// workload whose doubled capacity lands just under the target reaches the
/// 3 x target growth copy, and still fits the floor.
#[test]
fn writer_record_term_is_reachable() {
    let body = std::env::var("HAWDB_FLOOR_FIRST_BODY")
        .ok()
        .and_then(|value| value.parse().ok())
        .unwrap_or(REACHABLE_FIRST_BODY_BYTES);
    let fixture = Fixture::new();
    let mut db = Database::open_with_config(
        &fixture.0,
        DatabaseConfig {
            automatic_checkpoint_max_age: Duration::from_millis(20),
            ..DatabaseConfig::default()
        },
    )
    .unwrap();
    let suspension = db.runtime.suspend_automatic_checkpoint().unwrap();
    db.query_with_params(
        "CREATE (:Floor {id: -1, body: $body})",
        &BTreeMap::from([("body".into(), Value::String("f".repeat(body)))]),
    )
    .unwrap();
    for chunk in (0..REACHABLE_SMALL_NODES).collect::<Vec<_>>().chunks(4096) {
        let mut transaction = db.begin_transaction().unwrap();
        for &id in chunk {
            transaction
                .query_with_params(
                    "CREATE (:Floor {id: $id, pad: $pad})",
                    &BTreeMap::from([
                        ("id".into(), Value::Int(id)),
                        ("pad".into(), Value::String(REACHABLE_SMALL_NODE_PAD.into())),
                    ]),
                )
                .unwrap();
        }
        transaction.commit().unwrap();
    }
    let resources = governor(SWEEP_GOVERNOR_BYTES);
    db.set_runtime_governor(resources.clone());
    let ledger = CheckpointChargeLedger::new();
    let control = db.runtime.checkpoint_control_for_test();
    control.lock().unwrap().charge_ledger = Some(ledger.clone());
    drop(suspension);
    wait_report(&db, |report| report.completed_checkpoints >= 1);
    let records = ledger
        .totals(CheckpointChargeSource::WriterRecords)
        .peak_bytes;
    let fixed = CheckpointChargeSource::ALL
        .into_iter()
        .filter(|source| source.scaling() == CheckpointChargeScaling::Fixed)
        .map(|source| ledger.totals(source).peak_bytes)
        .sum::<u64>();
    let target = CanonicalSegmentConfig::default().target_segment_bytes.get();
    eprintln!(
        "reachable: first_body={body} writer_records_peak={records} ({:.3} x target) \
         writer_keys_peak={} fixed_sum={fixed} floor={CHECKPOINT_WORKING_MEMORY_FLOOR_BYTES}",
        records as f64 / target as f64,
        ledger.totals(CheckpointChargeSource::WriterKeys).peak_bytes
    );
    assert!(records * 100 >= 285 * target, "{records}");
    assert!(
        fixed + OWNER_MEMORY_BYTES <= CHECKPOINT_WORKING_MEMORY_FLOOR_BYTES,
        "fixed source peaks: {:?}; governor snapshot: {:?}",
        CheckpointChargeSource::ALL
            .into_iter()
            .filter(|source| source.scaling() == CheckpointChargeScaling::Fixed)
            .map(|source| (source, ledger.totals(source).peak_bytes))
            .collect::<Vec<_>>(),
        resources.snapshot()
    );
}

/// Properties of the oversized node, each just under the spill threshold so
/// they stay inline: a record of about 12 MB, larger than the 4 MiB target
/// segment and within the 16 MiB maximum record. Its payload and buffer need
/// about 24 MB, more than the reduced test floor still covers.
const OVERSIZED_TEST_FLOOR_BYTES: u64 =
    CanonicalCheckpointWriterFloor::DEFAULT.total() + OWNER_MEMORY_BYTES;
const OVERSIZED_PROPERTIES: usize = 200;
const OVERSIZED_VALUE_BYTES: usize = 60_000;

/// A store with one oversized node and a few small ones, its owner on
/// `resources` once this returns.
fn oversized_database(
    fixture: &Fixture,
    resources: &RuntimeGovernor,
    floor_for_test: Option<u64>,
) -> Database {
    let mut db = Database::open_with_config(
        &fixture.0,
        DatabaseConfig {
            automatic_checkpoint_max_age: Duration::from_millis(20),
            ..DatabaseConfig::default()
        },
    )
    .unwrap();
    let suspension = db.runtime.suspend_automatic_checkpoint().unwrap();
    let properties = (0..OVERSIZED_PROPERTIES)
        .map(|index| format!("p{index}: $value"))
        .collect::<Vec<_>>()
        .join(", ");
    db.query_with_params(
        &format!("CREATE (:Oversized {{{properties}}})"),
        &BTreeMap::from([(
            "value".into(),
            Value::String("o".repeat(OVERSIZED_VALUE_BYTES)),
        )]),
    )
    .unwrap();
    for id in 0..16 {
        db.query_with_params(
            "CREATE (:Floor {id: $id})",
            &BTreeMap::from([("id".into(), Value::Int(id))]),
        )
        .unwrap();
    }
    db.runtime
        .checkpoint_control_for_test()
        .lock()
        .unwrap()
        .floor_for_test = floor_for_test;
    db.set_runtime_governor(resources.clone());
    drop(suspension);
    db
}

fn last_oversized(db: &Database) -> hawdb_storage::background::CheckpointOversizedRecord {
    db.automatic_checkpoint_report()
        .unwrap()
        .unwrap()
        .last_oversized_record
        .expect("an oversized record was met")
}

fn assert_names_record(record: &hawdb_storage::background::CheckpointOversizedRecord) {
    let target = CanonicalSegmentConfig::default().target_segment_bytes.get();
    assert_eq!(record.kind, "node");
    assert!(record.record_bytes > target, "{record:?}");
    assert!(record.record_bytes <= CanonicalSegmentConfig::default().max_record_bytes.get());
    assert!(
        record.needed_bytes > OVERSIZED_TEST_FLOOR_BYTES,
        "{record:?}"
    );
    let text = record.to_string();
    assert!(text.contains(&format!("node {}", record.id)), "{text}");
    assert!(text.contains(&record.record_bytes.to_string()), "{text}");
    assert!(text.contains(&record.needed_bytes.to_string()), "{text}");
}

/// (a) The governor fits the floor and the record's extra memory: the
/// record's memory is admitted before it is buffered and the checkpoint
/// completes.
#[test]
fn oversized_record_admits_its_extra_memory_and_completes() {
    let fixture = Fixture::new();
    let resources = governor(OVERSIZED_TEST_FLOOR_BYTES + 16 * 1024 * 1024);
    let mut db = oversized_database(&fixture, &resources, Some(OVERSIZED_TEST_FLOOR_BYTES));
    wait_report(&db, |report| report.completed_checkpoints >= 1);
    let report = db.automatic_checkpoint_report().unwrap().unwrap();
    assert!(report.oversized_records >= 1, "{report:?}");
    let record = last_oversized(&db);
    assert_names_record(&record);
    assert!(record.refusal.is_none(), "{record:?}");
    assert!(record.admitted_bytes > 0, "{record:?}");
    assert!(record.to_string().contains("admitted beyond the floor"));
    let rows = db
        .query("MATCH (n:Oversized) RETURN n.p199 AS p")
        .unwrap()
        .rows;
    assert_eq!(rows.len(), 1);
}

/// With the production floor, the same oversized record fits without an
/// additional up-front reservation.
#[test]
fn oversized_record_fits_the_default_floor() {
    let fixture = Fixture::new();
    let resources = governor(CHECKPOINT_WORKING_MEMORY_FLOOR_BYTES);
    let mut db = oversized_database(&fixture, &resources, None);
    wait_report(&db, |report| report.completed_checkpoints >= 1);
    let record = last_oversized(&db);
    assert_names_record(&record);
    assert!(record.refusal.is_none(), "{record:?}");
    assert_eq!(record.admitted_bytes, 0, "{record:?}");
    assert_eq!(
        db.query("MATCH (n:Oversized) RETURN n.p199 AS p")
            .unwrap()
            .rows
            .len(),
        1
    );
}

/// (b) The governor could fit it, but other work holds the memory: the
/// record's admission is refused retryably, the owner holds nothing between
/// rounds (not even its up-front floor), foreground work is admitted, and the
/// checkpoint completes once the memory frees. A reduced test floor makes the extension path reachable.
#[test]
fn crowded_oversized_record_is_refused_retryably_holds_nothing_and_completes_once_freed() {
    let fixture = Fixture::new();
    let capacity = OVERSIZED_TEST_FLOOR_BYTES + 16 * 1024 * 1024;
    let resources = governor(capacity);
    let competing = resources
        .try_admit(RuntimeWorkRequest::foreground_query(1, 0))
        .unwrap();
    // The floor fits beside it; the record's extra memory does not.
    let held = competing
        .reserve_retained_memory(capacity - OVERSIZED_TEST_FLOOR_BYTES - 1024 * 1024)
        .unwrap();
    drop(competing);
    let baseline = resources.snapshot().admitted_memory_bytes;
    let mut db = oversized_database(&fixture, &resources, Some(OVERSIZED_TEST_FLOOR_BYTES));
    wait_report(&db, |report| report.preparation_memory_denial.is_some());
    let control = db.runtime.checkpoint_control_for_test();
    let deadline = Instant::now() + Duration::from_secs(30);
    while control.lock().unwrap().phase != Phase::Idle {
        assert!(Instant::now() < deadline, "owner did not release");
        std::thread::sleep(Duration::from_millis(5));
    }
    let report = db.automatic_checkpoint_report().unwrap().unwrap();
    assert!(
        matches!(
            report.preparation_memory_denial,
            Some(RuntimeMemoryError::AdmissionDenied {
                retryable: true,
                ..
            })
        ),
        "{report:?}"
    );
    assert_eq!(report.completed_checkpoints, 0);
    assert_eq!(report.operation_failures, 0);
    let record = last_oversized(&db);
    assert_names_record(&record);
    assert!(
        record.to_string().contains("refused (retryable)"),
        "{record}"
    );
    // Nothing held between rounds: no owner charge, no floor, no lease.
    assert_eq!(resources.snapshot().admitted_memory_bytes, baseline);
    assert!(control
        .lock()
        .unwrap()
        .latest
        .as_ref()
        .unwrap()
        .preparing
        .is_none());
    drop(
        resources
            .try_admit(RuntimeWorkRequest::mutation(
                hawdb_qos::RuntimeWorkPriority::Foreground,
                512 * 1024,
            ))
            .unwrap(),
    );
    let stall = db.automatic_checkpoint_stall().unwrap().unwrap();
    assert!(stall.consecutive_memory_denials >= 1);
    assert!(!stall.capacity_below_checkpoint_floor);
    drop(held);
    wait_report(&db, |report| report.completed_checkpoints >= 1);
    assert!(last_oversized(&db).refusal.is_none());
    let stall = db.automatic_checkpoint_stall().unwrap().unwrap();
    assert_eq!(stall.consecutive_memory_denials, 0);
    let rows = db
        .query("MATCH (n:Oversized) RETURN n.p0 AS p")
        .unwrap()
        .rows;
    assert_eq!(rows.len(), 1);
}

/// (c) The floor plus the record's extra memory exceed the capacity: the
/// admission is refused, not retryable, naming the record and the bytes it
/// needs, and the owner holds nothing.
#[test]
fn oversized_record_above_capacity_is_refused_not_retryable_and_holds_nothing() {
    let fixture = Fixture::new();
    let resources = governor(OVERSIZED_TEST_FLOOR_BYTES + 2 * 1024 * 1024);
    let db = oversized_database(&fixture, &resources, Some(OVERSIZED_TEST_FLOOR_BYTES));
    wait_report(&db, |report| report.preparation_memory_denial.is_some());
    let control = db.runtime.checkpoint_control_for_test();
    let deadline = Instant::now() + Duration::from_secs(30);
    while control.lock().unwrap().phase != Phase::Idle {
        assert!(Instant::now() < deadline, "owner did not release");
        std::thread::sleep(Duration::from_millis(5));
    }
    let report = db.automatic_checkpoint_report().unwrap().unwrap();
    let Some(
        denial @ RuntimeMemoryError::AdmissionDenied {
            retryable: false, ..
        },
    ) = report.preparation_memory_denial
    else {
        panic!("{report:?}");
    };
    let record = last_oversized(&db);
    assert_names_record(&record);
    assert_eq!(record.refusal, Some(denial));
    assert!(
        record.to_string().contains("refused (not retryable)"),
        "{record}"
    );
    assert_eq!(resources.snapshot().admitted_memory_bytes, 0);
    assert_eq!(report.completed_checkpoints, 0);
    assert_eq!(report.operation_failures, 0);
}

/// The capacity flag is a configuration fact: `Database` and
/// `ConcurrentDatabase` report it right after a governor is set or replaced,
/// before any checkpoint attempt (#2081).
#[test]
fn capacity_below_floor_is_reported_at_configuration_before_any_attempt() {
    let fixture = Fixture::new();
    let mut db = Database::open_with_config(
        &fixture.0,
        DatabaseConfig {
            automatic_checkpoint_max_age: Duration::from_secs(3600),
            ..DatabaseConfig::default()
        },
    )
    .unwrap();
    // Before the first access the owner has not started (no report at all);
    // after it, it has not attempted anything.
    let no_attempt = |report: Option<AutomaticCheckpointReport>| {
        if let Some(report) = report {
            assert_eq!(report.planning_scans, 0, "{report:?}");
            assert_eq!(report.deferred_attempts, 0, "{report:?}");
        }
    };
    db.set_runtime_governor(governor(CHECKPOINT_WORKING_MEMORY_FLOOR_BYTES - 1));
    let stall = db.automatic_checkpoint_stall().unwrap().unwrap();
    assert!(stall.capacity_below_checkpoint_floor);
    assert!(stall.budget_below_checkpoint_floor);
    no_attempt(db.automatic_checkpoint_report().unwrap());
    db.set_runtime_governor(governor(SWEEP_GOVERNOR_BYTES));
    let stall = db.automatic_checkpoint_stall().unwrap().unwrap();
    assert!(!stall.capacity_below_checkpoint_floor);
    assert!(!stall.budget_below_checkpoint_floor);
    db.set_runtime_governor(governor(CHECKPOINT_WORKING_MEMORY_FLOOR_BYTES - 1));
    let concurrent = db.into_concurrent();
    let stall = concurrent.automatic_checkpoint_stall().unwrap().unwrap();
    assert!(stall.capacity_below_checkpoint_floor);
    no_attempt(concurrent.automatic_checkpoint_report().unwrap());
    // After the first access the started owner reports the same flag.
    concurrent.query("MATCH (n) RETURN count(n) AS c").unwrap();
    let stall = concurrent.automatic_checkpoint_stall().unwrap().unwrap();
    assert!(stall.capacity_below_checkpoint_floor);
    no_attempt(concurrent.automatic_checkpoint_report().unwrap());
}

/// The budget flag follows the governor's current dynamic budget: sensed
/// availability below the floor refuses rounds retryably until the owner
/// stalls; once availability recovers the flag clears and the checkpoint
/// completes, clearing the stall. Capacity never changes.
#[test]
fn budget_below_floor_refuses_retryably_then_recovers() {
    let fixture = Fixture::new();
    let resources = governor(SWEEP_GOVERNOR_BYTES);
    let original = resources.snapshot().resources;
    let mut scarce = original;
    scarce.memory = hawdb_qos::RuntimeMemorySnapshot::from_limits(
        Some(1 << 40),
        Some(1024 * 1024),
        None,
        None,
        None,
    );
    resources.update_resources(scarce);
    let db = small_database(&fixture, &resources);
    let control = db.runtime.checkpoint_control_for_test();
    let mut now = Instant::now();
    control.set_frontend_time(now);
    let stall = db.automatic_checkpoint_stall().unwrap().unwrap();
    assert!(stall.budget_below_checkpoint_floor);
    assert!(!stall.capacity_below_checkpoint_floor);
    for denials in 1..=MEMORY_STALL_DENIALS {
        let deadline = Instant::now() + Duration::from_secs(30);
        loop {
            let state = control.lock().unwrap();
            if state.memory_stall.denials >= denials && state.phase == Phase::Idle {
                break;
            }
            drop(state);
            assert!(Instant::now() < deadline, "denial {denials} not recorded");
            std::thread::sleep(Duration::from_millis(5));
        }
        let denial = db
            .automatic_checkpoint_report()
            .unwrap()
            .unwrap()
            .preparation_admission_denial
            .unwrap();
        assert!(denial.retryable, "{denial:?}");
        assert_eq!(resources.snapshot().admitted_memory_bytes, 0);
        now += memory_retry_delay(denials);
        control.set_frontend_time(now);
    }
    let stall = db.automatic_checkpoint_stall().unwrap().unwrap();
    assert!(stall.stalled, "{stall:?}");
    assert!(stall.budget_below_checkpoint_floor);
    resources.update_resources(original);
    let stall = db.automatic_checkpoint_stall().unwrap().unwrap();
    assert!(!stall.budget_below_checkpoint_floor);
    now += MEMORY_RETRY_MAX_DELAY;
    control.set_frontend_time(now);
    wait_report(&db, |report| report.completed_checkpoints >= 1);
    let stall = db.automatic_checkpoint_stall().unwrap().unwrap();
    assert!(!stall.stalled);
    assert_eq!(stall.consecutive_memory_denials, 0);
}
