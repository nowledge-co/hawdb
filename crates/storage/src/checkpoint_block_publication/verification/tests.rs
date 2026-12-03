// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

use super::*;
use hawdb_core::{
    RuntimeIoWaveController, RuntimeIoWaveError, RuntimeIoWavePermit, RuntimeTaskContext,
};
use std::num::{NonZeroU64, NonZeroUsize};
use std::sync::atomic::{AtomicUsize, Ordering};

struct Fixture(PathBuf);
impl Fixture {
    fn new() -> Self {
        Self(std::env::temp_dir().join(format!(
            "hawdb-root-verification-{}",
            hawdb_core::generate_uuidv7().unwrap()
        )))
    }
}
impl Drop for Fixture {
    fn drop(&mut self) {
        std::fs::remove_dir_all(&self.0).unwrap();
    }
}

#[derive(Debug)]
struct Quota {
    remaining: AtomicUsize,
    active: Arc<AtomicUsize>,
}
#[derive(Debug)]
struct Permit(Arc<AtomicUsize>);
impl Drop for Permit {
    fn drop(&mut self) {
        assert_eq!(self.0.fetch_sub(1, Ordering::SeqCst), 1);
    }
}
impl RuntimeIoWaveController for Quota {
    fn acquire(
        &self,
        slots: NonZeroUsize,
        task: &RuntimeTaskContext,
    ) -> std::result::Result<Box<dyn RuntimeIoWavePermit>, RuntimeIoWaveError> {
        task.checkpoint().map_err(RuntimeIoWaveError::Stopped)?;
        assert_eq!(slots.get(), 1);
        self.remaining
            .try_update(Ordering::SeqCst, Ordering::SeqCst, |left| {
                left.checked_sub(1)
            })
            .map_err(|_| RuntimeIoWaveError::ReservationExceeded {
                requested_slots: 1,
                reserved_slots: 0,
            })?;
        assert_eq!(self.active.fetch_add(1, Ordering::SeqCst), 0);
        Ok(Box::new(Permit(Arc::clone(&self.active))))
    }
    fn try_acquire(
        &self,
        slots: NonZeroUsize,
        task: &RuntimeTaskContext,
    ) -> std::result::Result<Option<Box<dyn RuntimeIoWavePermit>>, RuntimeIoWaveError> {
        self.acquire(slots, task).map(Some)
    }
}

fn generation(store: &mut ImmutableObjectStore, count: u64) -> PublishedCheckpointBlockGeneration {
    use crate::checkpoint_block_plan::{plan_blocks, CheckpointBlockPlanConfig};
    let records = (0..count)
        .map(|key| CheckpointBlockRecord::new(key, b"payload"))
        .collect::<Vec<_>>();
    let plan = plan_blocks(
        CheckpointBlockKind::CanonicalNodes,
        records,
        CheckpointBlockPlanConfig {
            bucket_keys: NonZeroU64::new(1).unwrap(),
            ..Default::default()
        },
    )
    .unwrap();
    // The fixture qualifies metadata/import work, not source publication
    // power-loss safety. Install the remaining valid source files directly.
    if let Some(first) = plan.blocks().first() {
        store.publish(first.entry().block, first.encoded()).unwrap();
        for block in &plan.blocks()[1..] {
            std::fs::write(store.object_path(block.entry().block), block.encoded()).unwrap();
        }
    }
    let entries = CheckpointBlockEntries::with_capacity(
        plan.entries().copied().collect(),
        MAX_CHECKPOINT_BLOCK_TABLE_ENTRIES,
    )
    .unwrap();
    publish_checkpoint_block_generation(store, count + 1, count + 2, entries).unwrap()
}

fn complete(
    cursor: &mut GenerationVerification,
    work: &CheckpointWorkContext,
) -> Result<Arc<VerifiedGeneration>> {
    loop {
        if let Some(receipt) = cursor.advance(work)? {
            return Ok(receipt);
        }
    }
}

#[test]
fn metadata_verification_and_cold_import_resume_two_io_waves_at_a_time() {
    for cold in [false, true] {
        let fixture = Fixture::new();
        let target_root = fixture.0.join("target");
        let source_root = if cold {
            fixture.0.join("source")
        } else {
            target_root.clone()
        };
        let mut target = ImmutableObjectStore::open(&target_root).unwrap();
        let old = generation(&mut target, 0);
        let mut source = ImmutableObjectStore::open(&source_root).unwrap();
        let expected = generation(&mut source, if cold { 129 } else { 600 });
        let mut cursor = GenerationVerification::new(
            &target_root,
            Some(source_root.clone()),
            expected.manifest(),
        );
        let active = Arc::new(AtomicUsize::new(0));
        let mut refused = 0;
        let mut partial_table = false;
        let mut receipt = None;
        for _ in 0..10_000 {
            let quota = Arc::new(Quota {
                remaining: AtomicUsize::new(2),
                active: Arc::clone(&active),
            });
            let work = CheckpointWorkContext::new(
                RuntimeTaskContext::default().with_io_wave_controller(quota),
            );
            match complete(&mut cursor, &work) {
                Ok(output) => {
                    receipt = Some(output);
                    break;
                }
                Err(CheckpointBlockPublicationError::Work(CheckpointWorkError::Io(
                    RuntimeIoWaveError::ReservationExceeded { .. },
                ))) => {
                    refused += 1;
                    if let Some(decoder) = &cursor.decoder {
                        let count = decoder.decoded_entries();
                        partial_table |= count > 0 && count < 600;
                    }
                    verify_checkpoint_block_generation(&target, old.manifest()).unwrap();
                }
                Err(error) => panic!("cold={cold}: {error:?}"),
            }
            assert_eq!(active.load(Ordering::SeqCst), 0);
        }
        let receipt =
            receipt.expect("bounded attempts did not complete metadata verification/import");
        assert!(refused > 3);
        assert!(
            cold || partial_table,
            "table did not stop inside an accepted 64 KiB chunk"
        );
        assert_eq!(active.load(Ordering::SeqCst), 0);
        assert_eq!(cursor.from_fallback, cold);
        receipt
            .require_target(
                &target,
                expected.manifest(),
                &CheckpointWorkContext::default(),
            )
            .unwrap();
        verify_checkpoint_block_generation(&target, expected.manifest()).unwrap();
        let source_refs =
            checkpoint_block_generation_references(&source, expected.manifest()).unwrap();
        for reference in source_refs.blocks() {
            assert_eq!(
                source.read(*reference).unwrap(),
                target.read(*reference).unwrap()
            );
        }
        assert!(
            Arc::ptr_eq(
                &receipt,
                &complete(&mut cursor, &CheckpointWorkContext::default()).unwrap()
            ),
            "completed verification did not preserve lost-response identity"
        );
    }
}

#[test]
fn table_allocation_refusal_preserves_verification_and_releases_all_memory() {
    let fixture = Fixture::new();
    let mut store = ImmutableObjectStore::open(&fixture.0).unwrap();
    let expected = generation(&mut store, 600);
    let controller =
        crate::background::checkpoint_charge_tests::BudgetController::new(4 * 1024 * 1024);
    let mut cursor = GenerationVerification::new(&fixture.0, None, expected.manifest());
    while !matches!(cursor.phase, Phase::TableInit) {
        assert!(cursor.advance(&controller.work()).unwrap().is_none());
    }
    let held = controller.live.load(Ordering::SeqCst);
    controller.budget.store(held, Ordering::SeqCst);
    assert!(matches!(
        cursor.advance(&controller.work()),
        Err(CheckpointBlockPublicationError::Work(
            CheckpointWorkError::Memory(hawdb_core::RuntimeMemoryError::AdmissionDenied {
                retryable: true,
                ..
            })
        ))
    ));
    assert!(cursor.decoder.is_none());
    assert!(cursor.table_authentication.is_none());
    assert!(matches!(cursor.phase, Phase::TableInit));
    assert_eq!(controller.live.load(Ordering::SeqCst), held);
    controller.budget.store(4 * 1024 * 1024, Ordering::SeqCst);
    let receipt = complete(&mut cursor, &controller.work()).unwrap();
    assert!(controller.peak.load(Ordering::SeqCst) <= 4 * 1024 * 1024);
    drop(cursor);
    assert!(
        controller.live.load(Ordering::SeqCst) > 0,
        "receipt lost its owned admission"
    );
    drop(receipt);
    assert_eq!(controller.live.load(Ordering::SeqCst), 0);
}

#[test]
fn cold_import_rejects_corrupt_descriptor_without_repair_or_manifest_publication() {
    let fixture = Fixture::new();
    let source_root = fixture.0.join("source");
    let target_root = fixture.0.join("target");
    let mut source = ImmutableObjectStore::open(&source_root).unwrap();
    let target = ImmutableObjectStore::open(&target_root).unwrap();
    let expected = generation(&mut source, 1);
    let descriptor = expected.descriptors()[0].reference();
    let path = source.object_path(descriptor);
    let mut corrupt = std::fs::read(&path).unwrap();
    corrupt[0] ^= 1;
    std::fs::write(&path, &corrupt).unwrap();
    let mut cursor =
        GenerationVerification::new(&target_root, Some(source_root), expected.manifest());
    assert!(complete(&mut cursor, &CheckpointWorkContext::default()).is_err());
    assert!(cursor.result.is_none());
    assert!(!target.object_path(expected.manifest()).exists());
    assert!(!target.object_path(descriptor).exists());
    assert_eq!(std::fs::read(path).unwrap(), corrupt);
}

#[test]
fn verified_receipt_rejects_replacement_of_the_native_object_namespace() {
    let fixture = Fixture::new();
    let mut store = ImmutableObjectStore::open(&fixture.0).unwrap();
    let expected = generation(&mut store, 1);
    let mut cursor = GenerationVerification::new(&fixture.0, None, expected.manifest());
    let receipt = complete(&mut cursor, &CheckpointWorkContext::default()).unwrap();
    std::fs::rename(
        fixture.0.join("objects"),
        fixture.0.join("original-objects"),
    )
    .unwrap();
    std::fs::create_dir(fixture.0.join("objects")).unwrap();
    assert!(matches!(
        receipt.require_target(
            &store,
            expected.manifest(),
            &CheckpointWorkContext::default()
        ),
        Err(CheckpointBlockPublicationError::Corrupt(
            "candidate object namespace changed after verification"
        ))
    ));
}

#[test]
fn native_namespace_capture_descriptor_refusal_keeps_the_owned_verifier() {
    let fixture = Fixture::new();
    std::fs::create_dir_all(&fixture.0).unwrap();
    let descriptors =
        crate::file_descriptors::ProjectFileDescriptors::acquire_existing_with_capacity_limit(
            &fixture.0, 32, true,
        )
        .unwrap();
    let mut store = ImmutableObjectStore::open(&fixture.0).unwrap();
    let expected = generation(&mut store, 1);
    for stage in 0..3 {
        let captured = stage > 0;
        let mut cursor = GenerationVerification::new(&fixture.0, None, expected.manifest());
        assert!(cursor
            .advance(&CheckpointWorkContext::default())
            .unwrap()
            .is_none());
        assert!(matches!(cursor.phase, Phase::Namespace));
        if captured {
            assert!(cursor
                .advance(&CheckpointWorkContext::default())
                .unwrap()
                .is_none());
        }
        if stage == 2 {
            while !matches!(cursor.phase, Phase::Descriptors) {
                assert!(cursor
                    .advance(&CheckpointWorkContext::default())
                    .unwrap()
                    .is_none());
            }
        }
        let identity = cursor
            .namespace
            .as_ref()
            .map(|directory| directory.identity());
        let mut options = crate::file_io::OpenOptions::new();
        options.read(true);
        let mut held = Vec::new();
        while descriptors.metrics().open < 32 {
            held.push(
                descriptors
                    .io_context()
                    .open(&options, &store.object_path(expected.manifest()))
                    .unwrap(),
            );
        }
        assert!(matches!(
            complete(&mut cursor, &CheckpointWorkContext::default()),
            Err(CheckpointBlockPublicationError::Work(
                CheckpointWorkError::FileDescriptors(
                    hawdb_core::error::FileDescriptorError::BudgetExceeded { .. }
                )
            ))
        ));
        assert_eq!(cursor.namespace.is_some(), captured);
        assert_eq!(
            cursor
                .namespace
                .as_ref()
                .map(|directory| directory.identity()),
            identity
        );
        assert!(cursor.result.is_none());
        drop(held);
        let receipt = complete(&mut cursor, &CheckpointWorkContext::default()).unwrap();
        receipt
            .require_target(
                &store,
                expected.manifest(),
                &CheckpointWorkContext::default(),
            )
            .unwrap();
        drop(receipt);
        drop(cursor);
        assert_eq!(descriptors.metrics().open, 0);
    }
}

#[test]
fn generation_publication_descriptor_refusal_retries_the_original_entries() {
    let fixture = Fixture::new();
    std::fs::create_dir_all(&fixture.0).unwrap();
    let descriptors =
        crate::file_descriptors::ProjectFileDescriptors::acquire_existing_with_capacity_limit(
            &fixture.0, 32, true,
        )
        .unwrap();
    let mut store = ImmutableObjectStore::open(&fixture.0).unwrap();
    let old = generation(&mut store, 1);
    let table = checkpoint_block_table::decode(&store.read(old.table()).unwrap()).unwrap();
    let entries = CheckpointBlockEntries::with_capacity(
        table.entries().to_vec(),
        MAX_CHECKPOINT_BLOCK_TABLE_ENTRIES,
    )
    .unwrap();
    let mut cursor = GenerationPreparation::new(17, 19, entries).unwrap();
    let mut options = crate::file_io::OpenOptions::new();
    options.read(true);
    let mut held = Vec::new();
    while descriptors.metrics().open < 32 {
        held.push(
            descriptors
                .io_context()
                .open(&options, &store.object_path(old.manifest()))
                .unwrap(),
        );
    }
    let failure = loop {
        match cursor.advance(&mut store, &CheckpointWorkContext::default()) {
            Ok(None) => {}
            other => break other,
        }
    };
    assert!(matches!(
        failure,
        Err(CheckpointBlockPublicationError::Work(
            CheckpointWorkError::FileDescriptors(
                hawdb_core::error::FileDescriptorError::BudgetExceeded { .. }
            )
        ))
    ));
    drop(held);
    verify_checkpoint_block_generation(&store, old.manifest()).unwrap();
    let output = loop {
        if let Some(output) = cursor
            .advance(&mut store, &CheckpointWorkContext::default())
            .unwrap()
        {
            break output;
        }
    };
    assert_eq!(output.table(), old.table());
    assert_ne!(output.manifest(), old.manifest());
    verify_checkpoint_block_generation(&store, output.manifest()).unwrap();
}

#[test]
fn syntactically_valid_manifest_cannot_omit_the_deterministic_descriptor_set() {
    let fixture = Fixture::new();
    let mut store = ImmutableObjectStore::open(&fixture.0).unwrap();
    let old = generation(&mut store, 1);
    let table = checkpoint_block_table::decode(&store.read(old.table()).unwrap()).unwrap();
    let unchecked = CheckpointBlockManifest::from_table(71, 73, &table).unwrap();
    let bytes = checkpoint_block_manifest::encode(&unchecked).unwrap();
    let reference = ObjectReference::for_bytes(
        ObjectKind::CheckpointBlockManifest,
        BLOCK_MANIFEST_FORMAT_VERSION,
        &bytes,
    );
    store.publish(reference, &bytes).unwrap();
    let mut cursor = GenerationVerification::new(&fixture.0, None, reference);
    assert!(matches!(
        complete(&mut cursor, &CheckpointWorkContext::default()),
        Err(CheckpointBlockPublicationError::Manifest(
            CheckpointBlockManifestError::Corrupt("verified descriptor roots differ from manifest")
        ))
    ));
    assert!(cursor.result.is_none());
    verify_checkpoint_block_generation(&store, old.manifest()).unwrap();
}
