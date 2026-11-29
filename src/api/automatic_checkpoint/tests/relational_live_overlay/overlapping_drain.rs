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

//! A checkpoint after an overlapping drain captures that drain's recovery
//! delta together with the live overlay (#2065).
//!
//! A drain folds the overlay it captured into a new base; the commits made
//! while it ran are replayed into a recovery delta under that base. The next
//! checkpoint must capture the delta and the live overlay in one bounded
//! capture. Before #2065, live admission charged only the live overlay, so a
//! drain that was abandoned after its capture (an explicit checkpoint,
//! backup or compaction suspends the owner and discards it) left a debt of
//! up to two envelopes that no single capture could hold: the explicit
//! checkpoint and every automatic retry were refused with the same untyped
//! `Storage` error.
//!
//! Every step below is gated by the owner's seal probe, not by timing: the
//! owner is held after it sealed a drain's captured prefix and before it
//! publishes or abandons it.

use super::*;

/// Ages trigger a drain after the first commit, so a drain starts while the
/// overlay is almost empty and the commits made while it is held become its
/// recovery delta.
fn config() -> DatabaseConfig {
    DatabaseConfig {
        automatic_checkpoint_max_age: Duration::from_millis(1),
        ..DatabaseConfig::default()
    }
}

/// Order-line commits checkpointed before the drains, about 56% of the
/// envelope.
const STAGED_COMMITS: i64 = 15;

/// Bounds only a broken run; no step waits on timing.
const BOUND: Duration = Duration::from_secs(600);

/// Holds the owner each time it seals a drain's captured prefix.
struct SealHold {
    control: Arc<Control>,
    sealed: std::sync::mpsc::Receiver<u64>,
    resume: std::sync::mpsc::Sender<()>,
}

impl SealHold {
    fn install(db: &Database) -> Self {
        let control = db.runtime.checkpoint_control_for_test();
        let (sealed_tx, sealed) = std::sync::mpsc::channel();
        let (resume, resume_rx) = std::sync::mpsc::channel();
        control.lock().unwrap().prefix_seal_probe = Some(Arc::new(PrefixSealProbe {
            sealed: sealed_tx,
            resume: Mutex::new(resume_rx),
        }));
        Self {
            control,
            sealed,
            resume,
        }
    }

    /// The commit epoch of the next sealed prefix; the owner is held there.
    fn next_seal(&self) -> u64 {
        self.sealed
            .recv_timeout(BOUND)
            .expect("the owner must seal a drain")
    }

    fn resume(&self) {
        self.resume.send(()).unwrap();
    }

    /// Lets a held drain publish: every further catch-up seal of the same
    /// drain is resumed until its checkpoint completes.
    fn publish_held_drain(&self, db: &mut Database) {
        let before = completed(db);
        self.resume();
        let started = Instant::now();
        while completed(db) == before {
            assert!(started.elapsed() < BOUND, "the held drain must publish");
            if self.sealed.recv_timeout(Duration::from_millis(10)).is_ok() {
                self.resume();
            }
        }
        // Adopt the selected checkpoint and submit the advanced source.
        drop(db.runtime.get_mut().unwrap());
    }

    /// Abandons the held drain as an explicit checkpoint, backup or
    /// compaction does: the owner is suspended, its task cancelled and its
    /// candidate discarded. The returned suspension keeps it idle.
    fn abandon_held_drain(self) -> Suspension {
        let suspension = self.control.suspend().unwrap();
        self.control.lock().unwrap().prefix_seal_probe = None;
        self.resume();
        suspension.wait_idle().unwrap();
        suspension
    }
}

fn completed(db: &Database) -> u64 {
    db.automatic_checkpoint_report()
        .unwrap()
        .unwrap()
        .completed_checkpoints
}

/// Commits order lines until a writer would wait for the running drain's
/// capacity, so no commit here waits on the held owner.
fn fill_to_capacity(db: &mut Database, commit: &mut i64) {
    for _ in 0..64 {
        if live_overlay_needs_capacity(debt(db).relational_live.admission_pairs()) {
            return;
        }
        insert_order_lines(db, *commit).unwrap();
        *commit += 1;
    }
    panic!("the overlay must reach the capacity boundary");
}

/// The resident-byte share of the row envelope a pair holds.
fn share((retained, limit): (u64, Option<u64>)) -> f64 {
    retained as f64 / limit.unwrap() as f64
}

/// Drain 1 starts after one commit and is held while the overlay fills, so
/// its recovery delta is most of an envelope. Drain 2 then captures that
/// delta and is held while commits continue, and is abandoned. Returns the
/// committed order-line count with the owner suspended and idle.
fn abandon_a_drain_over_an_overlapping_delta(db: &mut Database) -> (i64, Suspension) {
    create_order_line(db);
    // A checkpointed table sizes the drains' memory admission: catching up
    // most of an envelope of suffix commits needs a candidate of this size.
    let mut commit = 0;
    while commit < STAGED_COMMITS {
        insert_order_lines(db, commit).unwrap();
        commit += 1;
    }
    db.checkpoint().unwrap();
    let hold = SealHold::install(db);
    insert_order_lines(db, commit).unwrap();
    commit += 1;
    let first = hold.next_seal();
    fill_to_capacity(db, &mut commit);
    hold.publish_held_drain(db);
    let live = debt(db).relational_live;
    // Drain 1 folded its prefix; the commits made while it was held are its
    // recovery delta, which the next capture must fold with the live rows.
    assert!(
        share((
            live.row_recovery_delta_resident_bytes,
            live.max_row_resident_bytes
        )) > 0.6,
        "{live:?}"
    );
    let second = hold.next_seal();
    assert!(
        second > first,
        "drain 2 starts after drain 1 ({first}, {second})"
    );
    // Drain 2 holds the delta in its capture. Writers keep committing up to
    // its capacity boundary.
    fill_to_capacity(db, &mut commit);
    let live = debt(db).relational_live;
    eprintln!(
        "before abandoning drain 2: commits={commit}, live={live:?}, \
         base-relative row bytes={:.3} of the envelope",
        share(live.pairs()[1])
    );
    (commit * ORDER_LINES_PER_COMMIT, hold.abandon_held_drain())
}

/// Every row pair of the base-relative debt the next capture must fold fits
/// the envelope that capture is admitted against.
fn assert_next_capture_fits(db: &Database) {
    let live = debt(db).relational_live;
    for (retained, limit) in live.pairs() {
        assert!(
            limit.is_none_or(|limit| retained <= limit),
            "the next checkpoint capture exceeds its envelope: {live:?}"
        );
    }
}

/// On main the explicit checkpoint after the abandoned drain failed with
/// `Storage("relational row checkpoint admission failed: checkpoint capture
/// uses ... exceeding limit 67108864")`: the delta plus the live overlay
/// was more than one capture can hold.
#[test]
fn an_explicit_checkpoint_after_an_abandoned_drain_folds_the_delta_and_the_overlay() {
    let fixture = Fixture::new();
    let mut db = Database::open_with_config(&fixture.0, config()).unwrap();
    let (lines, suspension) = abandon_a_drain_over_an_overlapping_delta(&mut db);
    let live = debt(&db).relational_live;
    let result = db.checkpoint();
    assert!(result.is_ok(), "{result:?}; {live:?}");
    assert_next_capture_fits(&db);
    let live = debt(&db).relational_live;
    assert_eq!(
        (live.row_entries, live.row_recovery_delta_entries),
        (0, 0),
        "{live:?}"
    );
    drop(suspension);
    assert!(!db.storage_handle_poisoned().unwrap());
    assert_order_lines(&mut db, lines);
    assert_order_line_totals(&mut db, lines);
    drop(db);
    let mut reopened = Database::open_with_config(&fixture.0, super::config()).unwrap();
    assert_order_lines(&mut reopened, lines);
    assert_order_line_totals(&mut reopened, lines);
}

/// On main the owner's retry of the abandoned drain captured the same delta
/// and overlay and was refused with the same untyped `Storage` error on every
/// attempt, until its operation circuit stopped: no drain could ever make
/// progress again.
#[test]
fn the_owner_retries_an_abandoned_drain_and_publishes_it() {
    let fixture = Fixture::new();
    let mut db = Database::open_with_config(&fixture.0, config()).unwrap();
    let (lines, suspension) = abandon_a_drain_over_an_overlapping_delta(&mut db);
    let control = db.runtime.checkpoint_control_for_test();
    let (errors_tx, errors) = std::sync::mpsc::channel();
    control.lock().unwrap().preparation_error_probe = Some(errors_tx);
    let before = completed(&db);
    let failed_before = db
        .automatic_checkpoint_report()
        .unwrap()
        .unwrap()
        .failed_attempts;
    drop(suspension);
    let started = Instant::now();
    while completed(&db) == before {
        if let Ok(error) = errors.try_recv() {
            panic!(
                "the owner's retry was refused: {error}; {:?}; {:?}",
                debt(&db).relational_live,
                db.automatic_checkpoint_report()
            );
        }
        assert!(
            started.elapsed() < BOUND,
            "the owner must publish the retried drain: {:?}",
            db.automatic_checkpoint_report()
        );
        std::thread::sleep(Duration::from_millis(5));
    }
    control.lock().unwrap().preparation_error_probe = None;
    let report = db.automatic_checkpoint_report().unwrap().unwrap();
    assert_eq!(report.failed_attempts, failed_before, "{report:?}");
    assert!(!report.operation_retry_exhausted, "{report:?}");
    drop(db.runtime.get_mut().unwrap());
    assert_next_capture_fits(&db);
    assert!(!db.storage_handle_poisoned().unwrap());
    assert_order_lines(&mut db, lines);
    drop(db);
    let mut reopened = Database::open_with_config(&fixture.0, super::config()).unwrap();
    assert_order_lines(&mut reopened, lines);
    reopened.checkpoint().unwrap();
    assert_order_line_totals(&mut reopened, lines);
}
