// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

use super::*;
use hawdb_core::{
    RuntimeIoWaveController, RuntimeIoWaveError, RuntimeIoWavePermit, RuntimeTaskContext,
};
use std::num::NonZeroUsize;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;

#[derive(Debug)]
struct Quota {
    remaining: AtomicUsize,
    active: Arc<AtomicUsize>,
    accepted: AtomicUsize,
}

#[derive(Debug)]
struct IoPermit(Arc<AtomicUsize>);
impl Drop for IoPermit {
    fn drop(&mut self) {
        assert_eq!(self.0.fetch_sub(1, Ordering::SeqCst), 1)
    }
}

impl RuntimeIoWaveController for Quota {
    fn acquire(
        &self,
        slots: NonZeroUsize,
        task: &RuntimeTaskContext,
    ) -> Result<Box<dyn RuntimeIoWavePermit>, RuntimeIoWaveError> {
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
        self.accepted.fetch_add(1, Ordering::SeqCst);
        assert_eq!(self.active.fetch_add(1, Ordering::SeqCst), 0);
        Ok(Box::new(IoPermit(Arc::clone(&self.active))))
    }
    fn try_acquire(
        &self,
        slots: NonZeroUsize,
        task: &RuntimeTaskContext,
    ) -> Result<Option<Box<dyn RuntimeIoWavePermit>>, RuntimeIoWaveError> {
        self.acquire(slots, task).map(Some)
    }
}

#[test]
fn many_block_generation_resumes_small_io_reservations_without_restarting() {
    let root = std::env::temp_dir().join(format!(
        "hawdb-governed-generation-{}",
        hawdb_core::generate_uuidv7().unwrap()
    ));
    let mut store = ImmutableObjectStore::open(&root).unwrap();
    let mut entries = Vec::new();
    for index in 0..129u64 {
        let key = index * 1024;
        let node = crate::NodeRecord {
            id: crate::NodeId(key),
            labels: BTreeSet::new(),
            properties: std::collections::BTreeMap::from([(
                "body".into(),
                hawdb_core::Value::Binary(vec![0x37; 128 * 1024]),
            )]),
        };
        let record = crate::canonical::encode_node_payload_for_block(&node).unwrap();
        let payload =
            checkpoint_block_payload::encode(&[CheckpointBlockRecord::new(key, &record)]).unwrap();
        let encoded = checkpoint_block::encode(checkpoint_block::CheckpointBlockSpec {
            kind: CheckpointBlockKind::CanonicalNodes,
            bucket_start: key,
            bucket_end: key + 1023,
            part: 0,
            record_count: 1,
            spill_namespace: None,
            payload: &payload,
        })
        .unwrap();
        let reference = checkpoint_block::decode(&encoded)
            .unwrap()
            .object_reference();
        store.publish(reference, &encoded).unwrap();
        entries.push(CheckpointBlockEntry {
            kind: CheckpointBlockKind::CanonicalNodes,
            bucket_start: key,
            bucket_end: key + 1023,
            first_key: key,
            last_key: key,
            part: 0,
            record_count: 1,
            block: reference,
            spill_namespace: None,
        });
    }
    let old = publish_checkpoint_block_generation(
        &mut store,
        1,
        1,
        CheckpointBlockEntries::from_entries(entries[..1].to_vec()).unwrap(),
    )
    .unwrap();
    let old_manifest = old.manifest();
    let expected_table = CheckpointBlockTable::new(entries.clone()).unwrap();
    let mut preparation =
        GenerationPreparation::new(2, 2, CheckpointBlockEntries::from_entries(entries).unwrap())
            .unwrap();
    let active = Arc::new(AtomicUsize::new(0));
    let mut denied = 0;
    let mut saw_partial_block = false;
    let mut completed = None;
    for _ in 0..2000 {
        let quota = Arc::new(Quota {
            remaining: AtomicUsize::new(2),
            active: Arc::clone(&active),
            accepted: AtomicUsize::new(0),
        });
        let work = CheckpointWorkContext::new(
            RuntimeTaskContext::default().with_io_wave_controller(quota.clone()),
        );
        let result = loop {
            match preparation.advance(&mut store, &work) {
                Ok(None) => {}
                other => break other,
            }
        };
        assert!(quota.accepted.load(Ordering::SeqCst) <= 2);
        assert_eq!(active.load(Ordering::SeqCst), 0);
        match result {
            Ok(Some(generation)) => {
                completed = Some(generation);
                break;
            }
            Err(CheckpointBlockPublicationError::Work(CheckpointWorkError::Io(
                RuntimeIoWaveError::ReservationExceeded { .. },
            ))) => denied += 1,
            other => panic!("unexpected governed publication outcome: {other:?}"),
        }
        if let Some(entry) = &preparation.entry {
            saw_partial_block |= !entry.bytes.is_empty()
                && entry.bytes.len() < entry.entry.block.byte_length as usize;
        }
        // Unselected partial output cannot change the old complete binding.
        let old = checkpoint_block_generation_references(&store, old_manifest).unwrap();
        assert_eq!(old.table_data().len(), 1);
        authenticate_entry(&store, &old.table_data().entries()[0]).unwrap();
    }
    let generation =
        completed.expect("finite IO reservations must eventually complete the generation");
    assert!(
        denied > 129,
        "the full dataset must not bypass IO-wave admission"
    );
    assert!(
        saw_partial_block,
        "at least one read must pause inside a data block"
    );
    let references = checkpoint_block_generation_references(&store, generation.manifest()).unwrap();
    assert_eq!(references.table_data(), &expected_table);
    // The original full verifier recomputes deterministic descriptor roots;
    // agreement proves the incremental page builder preserved its binding.
    let binding =
        checkpoint_block_manifest::decode(&store.read(generation.manifest()).unwrap()).unwrap();
    checkpoint_block_manifest::verify(&binding, &store, &expected_table).unwrap();
    for entry in references.table_data().entries() {
        authenticate_entry(&store, entry).unwrap();
        let bytes = store.read(entry.block).unwrap();
        let block = checkpoint_block::decode(&bytes).unwrap();
        let payload =
            checkpoint_block_payload::CheckpointBlockPayload::decode(block.payload(), 1).unwrap();
        let record = payload.records().next().unwrap();
        let node = crate::canonical::decode_node_payload_from_block(record.key(), record.payload())
            .unwrap();
        assert_eq!(node.id.0, entry.first_key);
        assert_eq!(
            node.properties["body"],
            hawdb_core::Value::Binary(vec![0x37; 128 * 1024])
        );
    }
    drop(preparation);
    drop(store);
    std::fs::remove_dir_all(root).unwrap();
}
