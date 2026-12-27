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

use super::*;

/// Owned filesystem authority for deferred checkpoint-generation cleanup.
/// It retains directory/runtime ownership, but no graph values or MVCC pin.
#[doc(hidden)]
#[derive(Debug)]
pub struct CheckpointReclamationContext {
    durable: Box<DurableStore>,
    job_id: u64,
    generation_files_reclaimed: bool,
    generation_cursor: Option<crate::store::durable::GenerationReclamationCursor>,
    retired_generation_states:
        std::sync::Mutex<Vec<crate::store::durable::GenerationReclamationCursor>>,
    complete: bool,
    _branch_lease: Option<Arc<crate::ownership::DatabaseDirectoryLease>>,
    _runtime_owner: Option<Arc<crate::file_descriptors::AdmittedRuntimeOwner>>,
    _file_context: Option<crate::file_descriptors::FileOpenContext>,
}

impl Drop for CheckpointReclamationContext {
    fn drop(&mut self) {
        if let Some(branch) = &self.durable.branch_runtime {
            branch
                .block_mark_progress
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .clear_job(self.job_id);
        }
        drop(self.take_retired_working_state());
    }
}

impl CheckpointReclamationContext {
    /// Whether the logical job is still discovering/pruning private physical
    /// generations, before immutable-object marking begins.
    #[doc(hidden)]
    pub fn generation_reclamation_pending(&self) -> bool {
        !self.complete && !self.generation_files_reclaimed
    }
    /// Advance urgent discard cleanup directly on its owner. Hosts may bypass
    /// their background queue while retaining cancellation, native GC custody
    /// and complete-closure-before-unlink checks. Yield releases publication
    /// locking without surrendering this job's identity.
    #[doc(hidden)]
    pub fn reclaim_discarded_objects_step(
        &mut self,
        work: &crate::background::CheckpointWorkContext,
        should_yield: &dyn Fn() -> bool,
    ) -> Result<crate::branch_reclamation::ReclamationStep<()>> {
        use crate::branch_reclamation::ReclamationStep;
        if self.complete {
            return Ok(ReclamationStep::Complete(()));
        }
        let result = match self._branch_lease.as_deref() {
            Some(owner) => {
                self.durable
                    .reclaim_object_job_step(self.job_id, owner, work, should_yield, false)
            }
            None => Ok(ReclamationStep::Complete(())),
        };
        if result.is_err() {
            self.durable.defer_generation_reclamation();
        }
        let result = result?;
        if matches!(result, ReclamationStep::Complete(())) {
            self.complete = true;
        }
        Ok(result)
    }

    /// Take large discarded mark/sweep collections in constant time. Drop the
    /// returned owner outside scheduler workers and outside the task-slot lock.
    #[doc(hidden)]
    pub fn take_retired_working_state(&self) -> impl Send + use<> {
        let marks = self.durable.branch_runtime.as_ref().map(|branch| {
            branch
                .block_mark_progress
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .take_discarded()
        });
        let generations = std::mem::take(
            &mut *self
                .retired_generation_states
                .lock()
                .unwrap_or_else(|e| e.into_inner()),
        );
        (marks, generations)
    }
}

impl GraphStore {
    /// Captures cleanup ownership without creating a graph read snapshot.
    #[doc(hidden)]
    pub fn checkpoint_reclamation_context(&self) -> Result<CheckpointReclamationContext> {
        let mut durable = self.durable.clone().ok_or_else(|| {
            HawDBError::Storage("checkpoint reclamation requires a durable runtime".into())
        })?;
        // Cleanup cannot append to the serving WAL or retain its append handle.
        durable.wal_append_file = None;
        static NEXT_JOB: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(1);
        Ok(CheckpointReclamationContext {
            durable: Box::new(durable),
            job_id: NEXT_JOB.fetch_add(1, std::sync::atomic::Ordering::Relaxed),
            generation_files_reclaimed: false,
            generation_cursor: None,
            retired_generation_states: Default::default(),
            complete: false,
            _branch_lease: self.branch_lease.clone(),
            _runtime_owner: self.branch_runtime_owner.clone(),
            _file_context: self.file_descriptor_context(),
        })
    }
}

impl CheckpointCandidate {
    /// Reclaims a previously selected generation through retained filesystem
    /// authority, checking the same store/generation identity as live cleanup.
    #[doc(hidden)]
    pub fn reclaim_published_generations_with_context(
        &self,
        context: &mut CheckpointReclamationContext,
        pinned_reader_generations: &crate::read_view::PhysicalGenerationPins,
    ) -> Result<()> {
        self.reclaim_published_generations_with_context_and_work(
            context,
            pinned_reader_generations,
            &crate::background::CheckpointWorkContext::default(),
        )
    }

    /// The same post-publication cleanup with caller cancellation. Automatic
    /// mark/sweep is concurrency-controlled and has no memory or byte ceiling;
    /// physical failures become debt without changing committed publication.
    #[doc(hidden)]
    pub fn reclaim_published_generations_with_context_and_work(
        &self,
        context: &mut CheckpointReclamationContext,
        pinned_reader_generations: &crate::read_view::PhysicalGenerationPins,
        work: &crate::background::CheckpointWorkContext,
    ) -> Result<()> {
        let (durable, generation, previous) =
            self.reclamation_durable_runtime(&mut context.durable)?;
        durable.reclaim_old_generations(
            generation,
            previous,
            Some(pinned_reader_generations),
            context._branch_lease.as_deref(),
            Some(work),
        );
        Ok(())
    }

    /// Advance one automatic logical reclamation job until a safe scheduler
    /// boundary. The caller retains this context and task identity on Yield.
    /// The job has no byte or mark-memory ceiling; concurrency belongs to the
    /// host's background scheduler. Root-publication locks never cross Yield.
    #[doc(hidden)]
    pub fn reclaim_published_generations_step(
        &self,
        context: &mut CheckpointReclamationContext,
        pins: &crate::read_view::PhysicalGenerationPins,
        work: &crate::background::CheckpointWorkContext,
        should_yield: &dyn Fn() -> bool,
    ) -> Result<crate::branch_reclamation::ReclamationStep<()>> {
        use crate::branch_reclamation::ReclamationStep;
        let (durable, generation, previous) =
            self.reclamation_durable_runtime(&mut context.durable)?;
        if context.complete {
            return Ok(ReclamationStep::Complete(()));
        }
        work.checkpoint().map_err(HawDBError::from_storage_error)?;
        if !context.generation_files_reclaimed {
            if !durable
                .claim_reclamation_job(context.job_id)
                .unwrap_or(false)
            {
                durable.defer_generation_reclamation();
                context.complete = true;
                return Ok(ReclamationStep::Complete(()));
            }
            if context
                .generation_cursor
                .as_ref()
                .is_some_and(|cursor| !cursor.matches_pins(pins))
                && let Some(old) = context.generation_cursor.take()
            {
                context
                    .retired_generation_states
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .push(old);
            }
            if context.generation_cursor.is_none() {
                match crate::store::durable::GenerationReclamationCursor::new(
                    durable, generation, previous, pins,
                ) {
                    Ok(cursor) => context.generation_cursor = Some(cursor),
                    Err(_) => {
                        durable.finish_generation_reclamation_for_job(
                            crate::store::durable::GenerationReclamationDebt {
                                retry_required: true,
                                ..Default::default()
                            },
                        );
                        context.generation_files_reclaimed = true;
                    }
                }
            }
            while let Some(cursor) = context.generation_cursor.as_mut() {
                let result = cursor.advance(durable, work);
                let debt = match result {
                    Ok(ReclamationStep::Yield) => {
                        if should_yield() {
                            return Ok(ReclamationStep::Yield);
                        }
                        continue;
                    }
                    Ok(ReclamationStep::Complete(debt)) => debt,
                    Err(_) => {
                        work.checkpoint().map_err(HawDBError::from_storage_error)?;
                        crate::store::durable::GenerationReclamationDebt {
                            retry_required: true,
                            ..Default::default()
                        }
                    }
                };
                durable.finish_generation_reclamation_for_job(debt);
                let old = context
                    .generation_cursor
                    .take()
                    .expect("completed generation cursor");
                context
                    .retired_generation_states
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .push(old);
                context.generation_files_reclaimed = true;
                if should_yield() {
                    return Ok(ReclamationStep::Yield);
                }
            }
        }
        let result = match context._branch_lease.as_deref() {
            Some(owner) => {
                durable.reclaim_object_job_step(context.job_id, owner, work, should_yield, true)?
            }
            None => ReclamationStep::Complete(()),
        };
        if matches!(result, ReclamationStep::Complete(())) {
            context.complete = true;
        }
        Ok(result)
    }

    /// Cancel a cooperative job without discarding its committed publication.
    #[doc(hidden)]
    pub fn cancel_reclamation_job(&self, context: &mut CheckpointReclamationContext) -> Result<()> {
        let (durable, _, _) = self.reclamation_durable_runtime(&mut context.durable)?;
        if let Some(branch) = &durable.branch_runtime {
            branch
                .block_mark_progress
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .clear_job(context.job_id);
        }
        durable.defer_generation_reclamation();
        context.complete = true;
        Ok(())
    }

    /// Marks cleanup debt on the shared durable receipt without a graph view.
    #[doc(hidden)]
    pub fn defer_published_generation_reclamation_with_context(
        &self,
        context: &mut CheckpointReclamationContext,
    ) -> Result<()> {
        let (durable, _, _) = self.reclamation_durable_runtime(&mut context.durable)?;
        durable.defer_generation_reclamation();
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn cleanup_context_has_no_graph_pin_and_rejects_an_old_generation() {
        let root = std::env::temp_dir().join(format!(
            "hawdb-reclamation-context-{}",
            hawdb_core::generate_uuidv7().unwrap()
        ));
        let mut catalog = Catalog::default();
        let mut store = GraphStore::open(&root, &mut catalog).unwrap();
        store
            .create_node(
                &mut catalog,
                "Memory",
                BTreeMap::from([("body".into(), Value::String("界🙂\0".repeat(8192)))]),
            )
            .unwrap();
        assert_eq!(store.version_snapshot_pins.oldest_epoch(), None);
        let mut stale = store.checkpoint_reclamation_context().unwrap();
        assert_eq!(store.version_snapshot_pins.oldest_epoch(), None);
        assert!(stale.durable.wal_append_file.is_none());
        let pinned = store.checkpoint_source();
        // Capturing a checkpoint source must not pin MVCC conflict history:
        // foreground commits should continue staging from a constant baseline
        // while background checkpoint preparation runs (#2163).
        assert_eq!(store.version_snapshot_pins.oldest_epoch(), None);
        assert_eq!(pinned.version_index.retained_history_bytes(), 0);
        let mut candidate = pinned
            .prepare_checkpoint_candidate(&catalog)
            .unwrap()
            .unwrap();
        candidate.catch_up(&store).unwrap();
        candidate.finish_catch_up().unwrap();
        store
            .publish_checkpoint_candidate(&mut candidate, None, &Default::default())
            .unwrap();
        assert!(candidate
            .defer_published_generation_reclamation_with_context(&mut stale)
            .is_err());
        let mut selected = store.checkpoint_reclamation_context().unwrap();
        candidate
            .defer_published_generation_reclamation_with_context(&mut selected)
            .unwrap();
        candidate
            .reclaim_published_generations_with_context(&mut selected, &Default::default())
            .unwrap();
        drop(selected);
        drop(stale);
        drop(candidate);
        drop(pinned);
        drop(store);
        fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn checkpoint_source_does_not_pin_mvcc_history_or_break_conflicts() {
        let root = std::env::temp_dir().join(format!(
            "hawdb-checkpoint-source-mvcc-{}",
            hawdb_core::generate_uuidv7().unwrap()
        ));
        let mut catalog = Catalog::default();
        let mut store = GraphStore::open(&root, &mut catalog).unwrap();
        let first_id = store
            .create_node(
                &mut catalog,
                "Memory",
                BTreeMap::from([("id".into(), Value::Int(0)), ("v".into(), Value::Int(0))]),
            )
            .unwrap();
        let second_id = store
            .create_node(
                &mut catalog,
                "Memory",
                BTreeMap::from([("id".into(), Value::Int(1)), ("v".into(), Value::Int(0))]),
            )
            .unwrap();
        assert_eq!(store.version_snapshot_pins.oldest_epoch(), None);

        let pinned = store.checkpoint_source();
        assert_eq!(store.version_snapshot_pins.oldest_epoch(), None);
        assert_eq!(pinned.version_index.retained_history_bytes(), 0);

        // Foreground mutations while the checkpoint source is alive must stage
        // from the constant baseline instead of accumulating prior node stamps.
        for v in 1..=8 {
            store
                .commit_mutations(
                    &mut catalog,
                    vec![GraphMutation::SetNodeProperty {
                        label: "Memory".into(),
                        filter: Some(PropertyFilter::IdEq {
                            value: Value::Int(v % 2),
                        }),
                        property: "v".into(),
                        value: Value::Int(v),
                    }],
                )
                .unwrap();
            assert_eq!(store.version_snapshot_pins.oldest_epoch(), None);
            assert!(
                store.version_index.len() <= 2,
                "expected baseline staging while checkpoint_source is alive, got {} stamps",
                store.version_index.len()
            );
        }

        // Concurrent writable transactions must still detect MVCC conflicts
        // while the checkpoint source remains alive.
        let mut tx1 = store.begin_mutation_transaction(&catalog);
        let mut tx2 = store.begin_mutation_transaction(&catalog);
        tx1.stage_mutation_with_limits(
            GraphMutation::SetNodeProperty {
                label: "Memory".into(),
                filter: Some(PropertyFilter::IdEq {
                    value: Value::Int(0),
                }),
                property: "v".into(),
                value: Value::Int(100),
            },
            MutationLimits::default(),
        )
        .unwrap();
        tx2.stage_mutation_with_limits(
            GraphMutation::SetNodeProperty {
                label: "Memory".into(),
                filter: Some(PropertyFilter::IdEq {
                    value: Value::Int(0),
                }),
                property: "v".into(),
                value: Value::Int(200),
            },
            MutationLimits::default(),
        )
        .unwrap();
        store
            .commit_mutation_transaction_and_relational(
                &mut catalog,
                tx1,
                RelationalTransaction::default(),
                MutationLimits::default(),
            )
            .unwrap();
        let err = store
            .commit_mutation_transaction_and_relational(
                &mut catalog,
                tx2,
                RelationalTransaction::default(),
                MutationLimits::default(),
            )
            .unwrap_err();
        assert!(err.is_retryable_transaction_conflict(), "{err:?}");
        assert_eq!(
            store.node(first_id).unwrap().properties["v"],
            Value::Int(100)
        );
        assert_eq!(
            store.node(second_id).unwrap().properties["v"],
            Value::Int(7)
        );
        assert_eq!(store.version_snapshot_pins.oldest_epoch(), None);

        drop(pinned);
        drop(store);
        fs::remove_dir_all(root).unwrap();
    }
}
