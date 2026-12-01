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

//! A candidate's decoded catch-up tail is governor-charged only while it is
//! private; serving it makes it resident delta bounded by
//! `max_out_of_core_delta_bytes` (#2124).

use super::*;
use hawdb_core::error::OutOfCoreDeltaLimitCause;
use hawdb_qos::{
    IoConcurrencyBudget, RuntimeGovernor, RuntimeGovernorConfig, RuntimeMaintenanceWork,
    RuntimeMemorySnapshot, RuntimeResourceBudget, RuntimeResourceSnapshot,
};

const BASE_ROWS: i64 = 256;
const TAIL_ROWS: i64 = 64;
const BODY_BYTES: usize = 4096;
const OWNER: u64 = 64 * 1024;
const BUDGET: u64 = 64 * 1024 * 1024;
const DELTA_LIMIT: u64 = 64 * 1024 * 1024;

fn row(id: i64) -> BTreeMap<String, Value> {
    BTreeMap::from([
        ("id".into(), Value::Int(id)),
        ("body".into(), Value::String("t".repeat(BODY_BYTES))),
    ])
}

fn write_rows(store: &mut GraphStore, catalog: &mut Catalog, ids: std::ops::Range<i64>) {
    assert!(store.begin_wal_sync_group().unwrap());
    for id in ids {
        store.create_node(catalog, "Memory", row(id)).unwrap();
    }
    store.finish_wal_sync_group().unwrap();
}

struct Tail {
    root: PathBuf,
    store: GraphStore,
    catalog: Catalog,
    governor: RuntimeGovernor,
    admission: RuntimeMaintenanceWork,
    candidate: CheckpointCandidate,
    /// The source the candidate caught up to, as the automatic owner
    /// captures it: publication targets it, then the frontend adopts it.
    captured: GraphStore,
}

/// An out-of-core store whose governed candidate caught up `TAIL_ROWS`
/// written after its preparation, with the decoded tail still charged.
fn caught_up_tail() -> Tail {
    let root = std::env::temp_dir().join(format!(
        "hawdb-decoded-tail-release-{}",
        hawdb_core::generate_uuidv7().unwrap()
    ));
    let mut catalog = Catalog::default();
    let mut store = GraphStore::open_with_durability_and_replay_config(
        &root,
        &mut catalog,
        DurabilityPolicy::default(),
        WalReplayConfig {
            residency_mode: StorageResidencyMode::OutOfCore,
            max_out_of_core_delta_bytes: Some(DELTA_LIMIT),
            ..WalReplayConfig::default()
        },
    )
    .unwrap();
    write_rows(&mut store, &mut catalog, 0..BASE_ROWS);
    store.checkpoint(&catalog).unwrap();
    assert!(store.is_out_of_core());
    write_rows(&mut store, &mut catalog, BASE_ROWS..2 * BASE_ROWS);
    let source = store.checkpoint_source();
    let governor = RuntimeGovernor::new(
        RuntimeGovernorConfig {
            memory_budget_bytes: Some(BUDGET),
            background_task_limit: Some(NonZeroUsize::MIN),
            ..RuntimeGovernorConfig::shared_host()
        },
        RuntimeResourceSnapshot::from_parts(
            RuntimeResourceBudget::from_limits(NonZeroUsize::MIN, None, None),
            RuntimeMemorySnapshot::from_limits(Some(1 << 30), Some(1 << 30), None, None, None),
        ),
        IoConcurrencyBudget::new(2, 1),
    );
    let mut admission = governor
        .try_admit_incremental_maintenance(OWNER, BUDGET, 1, RuntimeTaskContext::default())
        .unwrap();
    let context =
        crate::background::CheckpointWorkContext::new(admission.task_context().unwrap().clone());
    let candidate = source
        .prepare_checkpoint_candidate_with_work_context(&catalog, &context)
        .unwrap()
        .unwrap();
    drop(context);
    drop(source);
    admission.pause();
    assert_eq!(governor.snapshot().admitted_memory_bytes, OWNER);
    // Commits made while the candidate was prepared: its catch-up tail.
    let tail_start = 2 * BASE_ROWS;
    write_rows(&mut store, &mut catalog, tail_start..tail_start + TAIL_ROWS);
    let captured = store.checkpoint_source();
    let mut tail = Tail {
        root,
        store,
        catalog,
        governor,
        admission,
        candidate,
        captured,
    };
    tail.catch_up();
    // The private decoded tail is the owner's working memory.
    assert!(
        tail.governor.snapshot().admitted_memory_bytes
            > OWNER + (TAIL_ROWS as u64) * BODY_BYTES as u64
    );
    tail
}

impl Tail {
    fn catch_up(&mut self) {
        self.admission
            .try_resume(RuntimeTaskContext::default())
            .unwrap();
        self.candidate
            .catch_up_with_task_context(&self.captured, self.admission.task_context().unwrap())
            .unwrap();
        self.candidate.finish_catch_up().unwrap();
        self.admission.pause();
    }

    fn admitted(&self) -> u64 {
        self.governor.snapshot().admitted_memory_bytes
    }

    fn assert_rows(store: &GraphStore, rows: i64) {
        assert_eq!(store.node_count_for_label(None), rows as usize);
        for id in [0, rows - 1] {
            let node = store.node_owned(NodeId(id as u64)).unwrap().unwrap();
            assert_eq!(node.properties, row(id));
        }
    }

    fn finish(self) {
        let Tail {
            root,
            store,
            candidate,
            captured,
            admission,
            governor,
            ..
        } = self;
        drop((store, candidate, captured));
        drop(admission);
        assert_eq!(governor.snapshot().admitted_memory_bytes, 0);
        fs::remove_dir_all(root).unwrap();
    }
}

const ALL_ROWS: i64 = 2 * BASE_ROWS + TAIL_ROWS;

/// Adoption releases the tail's charge in the step that makes the frontend
/// serve it, even while a reader still holds the published store; the
/// reader keeps the values, and its later drop releases nothing twice.
#[test]
fn adoption_releases_the_decoded_tail_charge_despite_a_held_snapshot() {
    let mut tail = caught_up_tail();
    let expected = tail.captured.checkpoint_source_identity().unwrap();
    let mut published = std::mem::take(&mut tail.captured);
    published
        .publish_checkpoint_candidate_deferred_reclamation(&mut tail.candidate, None)
        .unwrap();
    let held = published.snapshot();
    // Published but not adopted: the frontend still serves its own copy of
    // the tail, so the candidate's decoded copy is still the owner's memory.
    assert!(tail.admitted() > OWNER);

    let old = tail
        .store
        .adopt_selected_checkpoint(published, expected)
        .unwrap();
    assert_eq!(tail.admitted(), OWNER);
    Tail::assert_rows(&tail.store, ALL_ROWS);
    Tail::assert_rows(&held, ALL_ROWS);
    drop(held);
    drop(old);
    assert_eq!(tail.admitted(), OWNER);
    // The adopted tail is resident delta, under the delta limit.
    let debt = tail.store.checkpoint_debt_snapshot().unwrap();
    assert!(debt.delta_bytes >= (TAIL_ROWS as u64) * BODY_BYTES as u64);
    assert!(debt.delta_bytes <= DELTA_LIMIT);
    tail.finish();
}

/// A refused adoption releases the tail's charge too, even while a reader
/// holds the refused store, and its later drop releases nothing twice.
#[test]
fn refused_adoption_releases_the_decoded_tail_charge() {
    let mut tail = caught_up_tail();
    let expected = tail.captured.checkpoint_source_identity().unwrap();
    let mut published = std::mem::take(&mut tail.captured);
    published
        .publish_checkpoint_candidate_deferred_reclamation(&mut tail.candidate, None)
        .unwrap();
    let held = published.snapshot();
    // A frontend commit after the capture makes the selection stale.
    let mut catalog = tail.catalog.clone();
    tail.store
        .create_node(&mut catalog, "Memory", row(ALL_ROWS))
        .unwrap();
    assert!(tail.admitted() > OWNER);

    let error = tail
        .store
        .adopt_selected_checkpoint(published, expected)
        .unwrap_err();
    assert!(matches!(error, HawDBError::StorageIntegrity(_)), "{error}");
    assert_eq!(tail.admitted(), OWNER);
    Tail::assert_rows(&held, ALL_ROWS);
    drop(held);
    assert_eq!(tail.admitted(), OWNER);
    tail.finish();
}

/// The direct publication entry serves the candidate at once and releases
/// the tail's charge with it.
#[test]
fn direct_publication_releases_the_decoded_tail_charge() {
    let mut tail = caught_up_tail();
    tail.catalog = tail
        .store
        .publish_checkpoint_candidate(&mut tail.candidate, None, &Default::default())
        .unwrap();
    assert_eq!(tail.admitted(), OWNER);
    Tail::assert_rows(&tail.store, ALL_ROWS);
    tail.finish();
}

/// A caught-up delta over `max_out_of_core_delta_bytes` refuses the direct
/// publication with the typed delta refusal, before anything is published.
/// The source WAL keeps the whole tail; this caller keeps its candidate,
/// catches it up again and publishes once the delta fits. (The automatic
/// owner instead releases the round and retries from scratch after the
/// stall backoff: `delta_limit_refusal` in the owner tests.)
#[test]
fn over_limit_delta_refuses_direct_publication_typed_then_caught_up_candidate_publishes() {
    let mut tail = caught_up_tail();
    let generation_before = tail.store.checkpoint_source_identity().unwrap();
    tail.candidate
        .store
        .as_mut()
        .unwrap()
        .max_out_of_core_delta_bytes = Some(1);

    let error = tail
        .store
        .publish_checkpoint_candidate(&mut tail.candidate, None, &Default::default())
        .unwrap_err();
    let HawDBError::OutOfCoreDeltaLimitExceeded { limit, .. } = &error else {
        panic!("expected the typed delta refusal, got {error:?}");
    };
    assert_eq!(limit.cause, OutOfCoreDeltaLimitCause::OverLimit);
    assert_eq!(limit.limit_bytes, 1);
    assert!(limit.current_bytes >= (TAIL_ROWS as u64) * BODY_BYTES as u64);
    assert!(!limit.fits_after_checkpoint);
    // Nothing was published: the frontend still serves its source, which
    // keeps every committed row, and stays writable.
    assert_eq!(
        tail.store.checkpoint_source_identity().unwrap(),
        generation_before
    );
    assert!(tail.store.ensure_usable().is_ok());
    Tail::assert_rows(&tail.store, ALL_ROWS);
    let mut catalog = tail.catalog.clone();
    tail.store
        .create_node(&mut catalog, "Memory", row(ALL_ROWS))
        .unwrap();
    tail.catalog = catalog;

    // Relieved: the same candidate catches up again and publishes.
    tail.candidate
        .store
        .as_mut()
        .unwrap()
        .max_out_of_core_delta_bytes = Some(DELTA_LIMIT);
    tail.captured = tail.store.checkpoint_source();
    tail.catch_up();
    tail.catalog = tail
        .store
        .publish_checkpoint_candidate(&mut tail.candidate, None, &Default::default())
        .unwrap();
    assert_eq!(tail.admitted(), OWNER);
    Tail::assert_rows(&tail.store, ALL_ROWS + 1);
    tail.finish();
}
