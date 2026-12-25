// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

//! Resident search snapshot admission (#1815, #1852). Every read that pins the
//! resident search projection goes through
//! `SearchIndexReadSnapshot::retain_with_permit`. The published generation is
//! already resident and funded by its publication, so pinning it reserves only
//! the read's own working memory (#1852). A lease held across a new
//! publication charges the superseded generation until it drops. With too
//! little governor memory left for the read itself, the refusal must surface
//! as the typed, retryable `HawDBError::RuntimeAdmissionRefused`, leave the
//! handle usable, and succeed on retry once capacity is free.

use super::*;
use crate::executor::ExecutionMemoryConfig;
use crate::{EmbeddedReadSnapshotBudget, RuntimeAdmissionRefusal};
use hawdb_qos::{
    IoConcurrencyBudget, RuntimeGovernor, RuntimeGovernorConfig, RuntimeMemorySnapshot,
    RuntimePermit, RuntimeResourceBudget, RuntimeResourceSnapshot, RuntimeRetainedMemory,
    RuntimeWorkKind, RuntimeWorkPriority, RuntimeWorkRequest,
};

const MEMORY_BUDGET: u64 = 256 * 1024 * 1024;
const SEED: &str = "CALL text_search($text, topK := 1) YIELD id, score \
                    MATCH (m:Memory) WHERE m.id = 'pinned' RETURN m.id AS id";

fn governor() -> RuntimeGovernor {
    RuntimeGovernor::new(
        RuntimeGovernorConfig {
            memory_budget_bytes: Some(MEMORY_BUDGET),
            result_budget_bytes: 256 * 1024,
            ..RuntimeGovernorConfig::shared_host()
        },
        RuntimeResourceSnapshot::from_parts(
            RuntimeResourceBudget::from_limits(std::num::NonZeroUsize::new(8).unwrap(), None, None),
            RuntimeMemorySnapshot::from_limits(Some(8 << 30), Some(8 << 30), None, None, None),
        ),
        IoConcurrencyBudget::new(8, 2),
    )
}

/// A handle whose resident projection retains a multi-megabyte generation.
fn handle(governor: RuntimeGovernor) -> EmbeddedStoreHandle {
    let mut database = Database::new_with_config(DatabaseConfig {
        max_read_result_rows: Some(16),
        max_read_result_payload_bytes: Some(16 * 1024),
        execution_memory: ExecutionMemoryConfig {
            query_memory_bytes: std::num::NonZeroUsize::new(256 * 1024).unwrap(),
            blocking_operator_bytes: std::num::NonZeroUsize::new(64 * 1024).unwrap(),
            ..ExecutionMemoryConfig::default()
        },
        ..DatabaseConfig::default()
    });
    database
        .query("CREATE (:Memory {id: 'pinned', title: 'Pinned memory'})")
        .unwrap();
    let graph = EmbeddedGraph::from_database_with_runtime_governor(
        database,
        GraphMode::WritableCutover,
        governor,
    );
    let mut index = SearchIndex::in_memory();
    // A small document the reads return, and a bulky one that only makes the
    // retained generation large.
    for (external_id, body) in [
        ("pinned", "resident memory".to_string()),
        ("bulk", "payload ".repeat(512 * 1024)),
    ] {
        index
            .upsert_projection_row(SearchProjectionRow {
                kind: SearchProjectionKind::Memory,
                external_id: external_id.to_string(),
                title: external_id.to_string(),
                body,
                embedding: None,
                source_id: None,
                metadata: BTreeMap::new(),
            })
            .unwrap();
    }
    let projection = SearchProjection::from_index(index);
    EmbeddedStoreHandle::new(EmbeddedStore::new(graph, Some(projection))).unwrap()
}

fn retained_capacity(handle: &EmbeddedStoreHandle) -> u64 {
    let published = handle.lock_published_read().unwrap();
    let Some(crate::embedded_store::PublishedSearchProjection::Resident(resident)) =
        published.as_ref().unwrap().search_projection.as_ref()
    else {
        panic!("expected resident published search projection");
    };
    resident.snapshot().retained_capacity_bytes() as u64
}

#[derive(Clone, Copy, Debug)]
enum PinningRead {
    SearchCandidates,
    SearchDocuments,
    BoundedSnapshot,
    SeededCypher,
}

impl PinningRead {
    const ALL: [Self; 4] = [
        Self::SearchCandidates,
        Self::SearchDocuments,
        Self::BoundedSnapshot,
        Self::SeededCypher,
    ];

    fn run(self, handle: &EmbeddedStoreHandle) -> Result<(), HawDBError> {
        match self {
            Self::SearchCandidates => handle
                .search_candidates_with_report(&SearchCandidateRequest::text("resident", 1))
                .map(drop),
            Self::SearchDocuments => handle
                .search_projection_documents(&["memory:pinned".to_string()], 1)
                .map(drop),
            Self::BoundedSnapshot => handle.with_bounded_read_snapshot(
                EmbeddedReadSnapshotBudget {
                    max_rows: 1,
                    max_payload_bytes: 4096,
                },
                |_| Ok(()),
            ),
            Self::SeededCypher => handle
                .query_with_params_with_report(
                    SEED,
                    &BTreeMap::from([("text".to_string(), Value::String("resident".into()))]),
                )
                .map(drop),
        }
    }
}

/// Another owner holding all but `headroom` bytes of governor memory.
fn hold_all_but(
    governor: &RuntimeGovernor,
    headroom: u64,
) -> (RuntimePermit, RuntimeRetainedMemory) {
    let blocker = governor
        .try_admit(RuntimeWorkRequest::new(
            RuntimeWorkPriority::Foreground,
            RuntimeWorkKind::Control,
        ))
        .unwrap();
    let held = blocker
        .reserve_retained_memory(MEMORY_BUDGET - headroom)
        .unwrap();
    (blocker, held)
}

fn typed_refusal(read: PinningRead, handle: &EmbeddedStoreHandle) -> RuntimeAdmissionRefusal {
    match read.run(handle) {
        Err(HawDBError::RuntimeAdmissionRefused(refusal)) => refusal,
        other => panic!("{read:?}: expected a typed admission refusal, got {other:?}"),
    }
}

#[test]
fn every_pinning_read_of_the_published_generation_fits_a_budget_below_the_generation() {
    let governor = governor();
    let handle = handle(governor.clone());
    let capacity = retained_capacity(&handle);
    for read in PinningRead::ALL {
        // Leave the read's own working memory (learned from its refusals)
        // plus half the generation. Before #1852 every one of these reads was
        // refused with `memory_saturated: requested <generation size>`.
        let mut own = 0;
        for attempt in 0.. {
            assert!(attempt < 4, "{read:?}: read keeps growing its request");
            let headroom = own + capacity / 2;
            let (blocker, held) = hold_all_but(&governor, headroom);
            match read.run(&handle) {
                Ok(()) => {
                    read.run(&handle).unwrap_or_else(|error| {
                        panic!("{read:?}: second pinned read refused: {error}")
                    });
                    assert_eq!(
                        governor.snapshot().admitted_memory_bytes,
                        MEMORY_BUDGET - headroom,
                        "{read:?}"
                    );
                    break;
                }
                Err(HawDBError::RuntimeAdmissionRefused(refusal)) => {
                    // Only the read's own memory may be refused, never a
                    // reservation of the published generation.
                    assert_ne!(refusal.requested, capacity, "{read:?}: {refusal:?}");
                    own += refusal.requested;
                }
                Err(error) => panic!("{read:?}: unexpected error {error}"),
            }
            drop((held, blocker));
        }
    }
    assert_eq!(governor.snapshot().admitted_memory_bytes, 0);
}

#[test]
fn every_pinning_read_reports_a_typed_retryable_refusal_and_recovers() {
    let governor = governor();
    let handle = handle(governor.clone());
    for read in PinningRead::ALL {
        // No memory left even for the read's own request: the refusal is the
        // typed admission error, and nothing stays admitted.
        let (blocker, held) = hold_all_but(&governor, 0);
        let refusal = typed_refusal(read, &handle);
        assert_eq!(refusal.code, "memory_saturated", "{read:?}");
        assert!(refusal.retryable, "{read:?}: {refusal:?}");
        assert!(refusal.requested > 0, "{read:?}: {refusal:?}");
        assert_eq!(refusal.available, 0, "{read:?}: {refusal:?}");
        assert!(
            HawDBError::RuntimeAdmissionRefused(refusal)
                .to_string()
                .starts_with("execution error: runtime admission memory_saturated"),
            "{read:?}"
        );
        assert_eq!(
            governor.snapshot().admitted_memory_bytes,
            MEMORY_BUDGET,
            "{read:?}"
        );

        // Once the other owner releases its memory the same read succeeds.
        drop(held);
        drop(blocker);
        read.run(&handle)
            .unwrap_or_else(|error| panic!("{read:?}: retry failed: {error}"));
        assert_eq!(governor.snapshot().admitted_memory_bytes, 0, "{read:?}");
        // Not poisoned: ordinary reads and writes keep working on the handle.
        let output = handle
            .query_with_report("MATCH (m:Memory {id: 'pinned'}) RETURN m.title AS title")
            .unwrap();
        assert_eq!(output.output.rows.len(), 1, "{read:?}");
        handle
            .query_with_report("MATCH (m:Memory {id: 'pinned'}) SET m.reads = 1")
            .unwrap();
    }
}

#[test]
fn pinned_read_across_a_publication_charges_the_superseded_generation() {
    #[derive(Debug, Default)]
    struct Sink(std::sync::Mutex<Vec<hawdb_qos::RuntimeTelemetryEventKind>>);
    impl hawdb_qos::RuntimeTelemetrySink for Sink {
        fn record_runtime(&self, event: hawdb_qos::RuntimeTelemetryEvent) {
            self.0.lock().unwrap().push(event.kind);
        }
    }
    let governor = governor();
    let sink = std::sync::Arc::new(Sink::default());
    governor.set_telemetry_sink(Some(sink.clone()));
    let handle = handle(governor.clone());
    let capacity = retained_capacity(&handle);
    let budget = EmbeddedReadSnapshotBudget {
        max_rows: 1,
        max_payload_bytes: 4096,
    };
    handle
        .with_bounded_read_snapshot(budget, |_| {
            let pinned = governor.snapshot().admitted_memory_bytes;
            assert!(pinned < capacity, "{pinned} >= {capacity}");
            // A marker write publishes a new resident generation while this
            // read still holds the old one.
            handle
                .mark_search_projection_full_reindex_needed("superseded generation")
                .unwrap();
            assert_ne!(retained_capacity(&handle), 0);
            let snapshot = governor.snapshot();
            assert_eq!(snapshot.admitted_memory_bytes, pinned + capacity);
            assert_eq!(snapshot.superseded_resident_bytes, capacity);
            assert_eq!(snapshot.superseded_resident_generations, 1);
            assert_eq!(snapshot.superseded_resident_charges, 1);
            Ok(())
        })
        .unwrap();
    // The charge is released with the last lease on the old generation.
    let after = governor.snapshot();
    assert_eq!(after.admitted_memory_bytes, 0);
    assert_eq!(after.superseded_resident_bytes, 0);
    assert_eq!(after.superseded_resident_generations, 0);
    assert_eq!(after.superseded_resident_charges, 1);
    assert_eq!(
        sink.0
            .lock()
            .unwrap()
            .iter()
            .filter(|kind| **kind == hawdb_qos::RuntimeTelemetryEventKind::ResidentGenerationCharged)
            .count(),
        1
    );
    // The new published generation is pinned without a reservation again.
    let (blocker, held) = hold_all_but(&governor, capacity / 2);
    handle
        .with_bounded_read_snapshot(budget, |_| Ok(()))
        .unwrap();
    drop((held, blocker));
    assert_eq!(governor.snapshot().admitted_memory_bytes, 0);
}

#[test]
fn publishing_new_resident_generation_refreshes_dynamic_governor_resources() {
    #[derive(Debug, Default)]
    struct Sink(std::sync::Mutex<Vec<hawdb_qos::RuntimeTelemetryEventKind>>);
    impl hawdb_qos::RuntimeTelemetrySink for Sink {
        fn record_runtime(&self, event: hawdb_qos::RuntimeTelemetryEvent) {
            self.0.lock().unwrap().push(event.kind);
        }
    }
    let governor = RuntimeGovernor::detect(
        RuntimeGovernorConfig::shared_host(),
        IoConcurrencyBudget::new(8, 2),
    );
    // Seed a synthetic initial snapshot that differs from live host detection
    // so an immediate `refresh_from_host()` deterministically records an adjustment.
    governor.update_resources(RuntimeResourceSnapshot::from_parts(
        RuntimeResourceBudget::from_limits(std::num::NonZeroUsize::new(1).unwrap(), None, None),
        RuntimeMemorySnapshot::from_limits(Some(1 << 40), Some(1 << 40), None, None, None),
    ));
    let before_adjustments = governor.snapshot().pressure_adjustments;
    let sink = std::sync::Arc::new(Sink::default());
    governor.set_telemetry_sink(Some(sink.clone()));
    let handle = handle(governor.clone());
    handle
        .mark_search_projection_full_reindex_needed("trigger host refresh")
        .unwrap();
    let after = governor.snapshot();
    assert!(
        after.pressure_adjustments > before_adjustments,
        "expected publish to trigger refresh_from_host: before={before_adjustments}, after={}",
        after.pressure_adjustments
    );
    assert!(sink
        .0
        .lock()
        .unwrap()
        .contains(&hawdb_qos::RuntimeTelemetryEventKind::ResourcesAdjusted));
}

#[test]
fn publishing_new_resident_generation_does_not_overwrite_explicit_governor_snapshot() {
    let synthetic = RuntimeResourceSnapshot::from_parts(
        RuntimeResourceBudget::from_limits(std::num::NonZeroUsize::new(8).unwrap(), None, None),
        RuntimeMemorySnapshot::from_limits(Some(8 << 30), Some(8 << 30), None, None, None),
    );
    let governor = RuntimeGovernor::new(
        RuntimeGovernorConfig {
            memory_budget_bytes: Some(MEMORY_BUDGET),
            result_budget_bytes: 256 * 1024,
            ..RuntimeGovernorConfig::shared_host()
        },
        synthetic,
        IoConcurrencyBudget::new(8, 2),
    );
    assert!(!governor.snapshot().resources_pinned);
    let handle = handle(governor.clone());
    handle
        .mark_search_projection_full_reindex_needed("must keep synthetic snapshot")
        .unwrap();
    let after = governor.snapshot();
    assert_eq!(after.resources, synthetic);
    assert_eq!(after.pressure_adjustments, 0);
}
