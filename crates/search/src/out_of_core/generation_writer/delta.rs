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

use super::{
    publication::ActiveManifestUpdate, SearchOutOfCoreGenerationBuildOptions,
    SearchOutOfCoreGenerationWriter, SearchOutOfCorePreparedGeneration,
};
use crate::build_control::checkpoint;
use crate::build_memory::BuildMemory;
use crate::error::{HawDBError, Result};
use crate::{
    SearchDocument, SearchOutOfCoreGenerationBuildReport, SearchOutOfCoreMetrics,
    SearchOutOfCoreReader, SearchProjectionDelta, SearchProjectionDeltaReport,
};
use hawdb_core::RuntimeTaskContext;
use hawdb_executor::QueryMemoryLease;

mod input;
pub(super) mod mutation;

pub(super) mod hydration;

#[derive(Debug)]
pub struct SearchOutOfCoreGenerationUpdate {
    writer: SearchOutOfCoreGenerationWriter,
    delta_report: SearchProjectionDeltaReport,
    source_read_metrics: SearchOutOfCoreMetrics,
    // The owned public report is handed to its caller only after finish returns.
    _report_memory: QueryMemoryLease,
}

impl SearchOutOfCoreGenerationUpdate {
    pub(in crate::out_of_core) fn prepare(
        reader: &SearchOutOfCoreReader,
        delta: SearchProjectionDelta,
        options: SearchOutOfCoreGenerationBuildOptions,
        task: RuntimeTaskContext,
    ) -> Result<Self> {
        let memory = BuildMemory::new(&task)?;
        Self::prepare_with_memory(reader, delta, options, task, memory)
    }

    pub(super) fn prepare_with_memory(
        reader: &SearchOutOfCoreReader,
        delta: SearchProjectionDelta,
        options: SearchOutOfCoreGenerationBuildOptions,
        task: RuntimeTaskContext,
        memory: BuildMemory,
    ) -> Result<Self> {
        checkpoint(&task)?;
        let operation_count = delta.operation_count();
        if let Some(limit) = delta.max_operations
            && operation_count > limit
        {
            // A per-batch budget refusal, not storage damage (#1924).
            return Err(HawDBError::SearchProjectionBatchBudgetExceeded {
                budget: hawdb_core::SearchProjectionBatchBudget::ProjectionDelta,
                commit_epoch: None,
                required_operations: operation_count,
                limit,
            });
        }
        if operation_count > options.max_delta_operations.get() {
            return Err(crate::build_control::ConfiguredBudgetRefusal {
                resource: hawdb_core::ResourceBudgetKind::WorkUnits,
                scope: hawdb_core::ResourceBudgetScope::Operator,
                owner: "incremental projection update",
                requested: operation_count as u64,
                used: 0,
                budget: options.max_delta_operations.get() as u64,
                budget_option: hawdb_core::ResourceBudgetOption::SearchOutOfCoreGenerationBuildOptionsMaxDeltaOperations,
                message: format!(
                    "incremental projection update operation count {operation_count} exceeded the generation admission {}",
                    options.max_delta_operations
                ),
            }
            .into_error());
        }
        let delta_working_bytes = delta_working_bytes(&delta, &task)?;
        if delta_working_bytes > options.max_delta_working_bytes.get() {
            return Err(crate::build_control::ConfiguredBudgetRefusal {
                resource: hawdb_core::ResourceBudgetKind::MemoryBytes,
                scope: hawdb_core::ResourceBudgetScope::Operator,
                owner: "incremental projection update",
                requested: delta_working_bytes,
                used: 0,
                budget: options.max_delta_working_bytes.get(),
                budget_option: hawdb_core::ResourceBudgetOption::SearchOutOfCoreGenerationBuildOptionsMaxDeltaWorkingBytes,
                message: format!(
                    "incremental projection update requires {delta_working_bytes} bytes, exceeding the generation admission {}",
                    options.max_delta_working_bytes
                ),
            }
            .into_error());
        }

        let source_graph_commit_epoch_before = reader.source_graph_commit_epoch();
        crate::validate_delta_source_epoch(
            source_graph_commit_epoch_before,
            delta.source_graph_commit_epoch,
        )?;
        let source_graph_commit_epoch_after = delta
            .source_graph_commit_epoch
            .or(source_graph_commit_epoch_before);
        let epoch_updated = delta.source_graph_commit_epoch.is_some();
        // Admit the retained input before any identity clone or conversion.
        let input = input::Pending::new(delta, &memory, &task)?;
        let mut options = super::context_memory::Options::new(options, &memory, &task)?;
        options.bind_delta_identity(reader, source_graph_commit_epoch_after)?;
        let mut input = input.convert(&task)?;
        validate_delta_ids(
            input.upserts.make_contiguous(),
            input.deletes.make_contiguous(),
            &task,
        )?;
        let before_document_count = reader.document_count();
        let upserted_documents = input.upserts.len();
        // Preserve the reader's identity, limits and policy snapshot for finish.
        let mut writer = SearchOutOfCoreGenerationWriter::create_with_memory(
            &reader.root,
            options,
            task.clone(),
            memory.clone(),
        )?;
        writer.set_lexical_term_policy(reader.lexical_term_policy());
        writer.set_lexical_source_policy(reader.lexical_source_policy());
        writer.set_max_lexical_manifest_bytes(reader.config().max_lexical_manifest_bytes)?;
        // Keep dimension-only identity even when this batch has no vectors.
        writer.embedding_dimension = reader.manifest.embedding_dimension;
        writer.expected_active_generation = Some(reader.generation());

        // Creation releases its wave. Admit target probes and owned input as a
        // separate phase, lending its single slot to nested mutation work.
        let phase = super::io_phase::Scope::acquire(&task, &memory)?;
        let original_task = task;
        let task = phase.task();
        phase.install(&mut writer);

        // Only globally ordered new IDs use the append fast path. An arbitrary
        // new ID (including a UUID between existing IDs) publishes independent
        // content through the same target-bound mutation boundary as an edit.
        // Skip target segment probes when append is already ruled out (non-empty
        // visibility, deletes present, or empty upserts), avoiding a duplicate
        // `segment_for_document` scan before `mutation::Prepared::prepare`.
        let can_append = if reader.visibility.is_empty()
            && input.deletes.is_empty()
            && reader.can_append_after(
                input.upserts.front().map_or("", |upsert| &upsert.id),
                &memory,
                &task,
            )? {
            let targets_existing_document = input
                .upserts
                .iter()
                .map(|document| document.id.as_str())
                .try_fold(false, |found, id| {
                    reader
                        .resolve_mutation_segment(id)
                        .map(|segment| found || segment.is_some())
                })?;
            !targets_existing_document
        } else {
            false
        };
        if !can_append || !input.deletes.is_empty() {
            writer
                .stage
                .reserve_additional_disk(mutation::Prepared::disk_reservation(reader)?)?;
            let report_memory = memory
                .retained
                .reserve("search_projection".len() * 2 + "incremental_mutation_publish".len())?;
            let (mutations, deleted_documents, source_read_metrics) =
                mutation::Prepared::prepare(reader, &input, &writer.stage.path, &memory, &task)?;
            let after_document_count = before_document_count
                .checked_sub(mutations.entries.len())
                .and_then(|count| count.checked_add(upserted_documents))
                .ok_or_else(|| HawDBError::Storage("mutation logical count overflows".into()))?;
            while !input.upserts.is_empty() {
                writer.push_inner(input.pop_upsert())?;
            }
            writer.mutations = Some(mutations);
            writer.active_manifest_update = Some(ActiveManifestUpdate::Mutate {
                expected_generation: reader.generation(),
            });
            writer.set_io_task(original_task);
            return Ok(Self {
                delta_report: SearchProjectionDeltaReport {
                    artifact_type: "search_projection".into(),
                    name: "search_projection".into(),
                    action: "incremental_mutation_publish".into(),
                    before_document_count,
                    after_document_count,
                    upserted_documents,
                    deleted_documents,
                    operation_count,
                    source_graph_commit_epoch_before,
                    source_graph_commit_epoch_after,
                    source_graph_commit_epoch_updated: epoch_updated,
                    projection_cleanup: None,
                },
                writer,
                source_read_metrics,
                _report_memory: report_memory,
            });
        }
        let report_memory = memory
            .retained
            .reserve("search_projection".len() * 2 + "incremental_segment_append".len())?;
        let after_document_count = before_document_count
            .checked_add(upserted_documents)
            .ok_or_else(|| HawDBError::Storage("search document count overflow".into()))?;
        while !input.upserts.is_empty() {
            writer.push_inner(input.pop_upsert())?;
        }
        writer.active_manifest_update = Some(ActiveManifestUpdate::Append {
            expected_generation: reader.generation(),
        });
        writer.set_io_task(original_task);
        Ok(Self {
            delta_report: SearchProjectionDeltaReport {
                artifact_type: "search_projection".to_string(),
                name: "search_projection".to_string(),
                action: "incremental_segment_append".to_string(),
                before_document_count,
                after_document_count,
                upserted_documents,
                deleted_documents: 0,
                operation_count,
                source_graph_commit_epoch_before,
                source_graph_commit_epoch_after,
                source_graph_commit_epoch_updated: epoch_updated,
                projection_cleanup: None,
            },
            writer,
            source_read_metrics: SearchOutOfCoreMetrics::default(),
            _report_memory: report_memory,
        })
    }

    pub fn delta_report(&self) -> &SearchProjectionDeltaReport {
        &self.delta_report
    }

    /// Metrics for base artifacts consumed while preparing this update.
    ///
    /// A strictly appended delta does not read base payloads, so all source
    /// read counters are zero for that path.
    pub fn source_read_metrics(&self) -> &SearchOutOfCoreMetrics {
        &self.source_read_metrics
    }

    pub fn finish(
        self,
    ) -> Result<(
        SearchProjectionDeltaReport,
        SearchOutOfCoreGenerationBuildReport,
        SearchOutOfCoreMetrics,
    )> {
        self.prepare_publication()?.publish()
    }

    /// Builds the complete update without retaining target publication exclusion.
    /// The candidate keeps the report, source metrics and all resource ownership.
    pub fn prepare_publication(self) -> Result<SearchOutOfCorePreparedUpdate> {
        Ok(SearchOutOfCorePreparedUpdate {
            candidate: self.writer.prepare_publication()?,
            delta_report: self.delta_report,
            source_read_metrics: self.source_read_metrics,
            _report_memory: self._report_memory,
        })
    }
}

/// A fully built invisible incremental candidate with its original delta report.
#[derive(Debug)]
#[must_use = "publish the update or drop it to release its private resources"]
pub struct SearchOutOfCorePreparedUpdate {
    candidate: SearchOutOfCorePreparedGeneration,
    delta_report: SearchProjectionDeltaReport,
    source_read_metrics: SearchOutOfCoreMetrics,
    _report_memory: QueryMemoryLease,
}

impl SearchOutOfCorePreparedUpdate {
    pub(super) fn from_streamed(
        candidate: SearchOutOfCorePreparedGeneration,
        delta_report: SearchProjectionDeltaReport,
        source_read_metrics: SearchOutOfCoreMetrics,
        memory: QueryMemoryLease,
    ) -> Self {
        Self {
            candidate,
            delta_report,
            source_read_metrics,
            _report_memory: memory,
        }
    }

    pub fn expected_active_generation(&self) -> Option<u64> {
        self.candidate.expected_active_generation()
    }

    pub fn source_graph_commit_epoch(&self) -> Option<u64> {
        self.candidate.source_graph_commit_epoch()
    }

    pub(super) fn source_watermark_floor(&self) -> Result<Option<u64>> {
        self.candidate.source_watermark_floor()
    }

    /// Activates against the original Search base. Graph/host dependency checks
    /// must remain fenced by the caller through this complete operation.
    pub fn publish(
        self,
    ) -> Result<(
        SearchProjectionDeltaReport,
        SearchOutOfCoreGenerationBuildReport,
        SearchOutOfCoreMetrics,
    )> {
        let build_report = self.candidate.publish()?;
        let mut delta_report = self.delta_report;
        delta_report.projection_cleanup = Some(build_report.cleanup_outcome());
        Ok((delta_report, build_report, self.source_read_metrics))
    }
}

pub(in crate::out_of_core) fn validate_delta_ids(
    upserts: &[SearchDocument],
    deletes: &[String],
    task: &RuntimeTaskContext,
) -> Result<()> {
    validate_sorted_delta_ids(
        upserts.len(),
        |index| upserts[index].id.as_str(),
        deletes.len(),
        |index| deletes[index].as_str(),
        task,
    )
}

pub(in crate::out_of_core) fn validate_delta_id_slices(
    upserts: &[&str],
    deletes: &[&str],
    task: &RuntimeTaskContext,
) -> Result<()> {
    validate_sorted_delta_ids(
        upserts.len(),
        |index| upserts[index],
        deletes.len(),
        |index| deletes[index],
        task,
    )
}

fn validate_sorted_delta_ids<'a, U, D>(
    upsert_len: usize,
    upsert_id: U,
    delete_len: usize,
    delete_id: D,
    task: &RuntimeTaskContext,
) -> Result<()>
where
    U: Fn(usize) -> &'a str,
    D: Fn(usize) -> &'a str,
{
    checkpoint(task)?;
    for index in 0..upsert_len {
        checkpoint(task)?;
        if upsert_id(index).is_empty() {
            return Err(HawDBError::Storage(
                "search generation delta document ids must not be empty".into(),
            ));
        }
    }
    for index in 0..delete_len {
        checkpoint(task)?;
        if delete_id(index).is_empty() {
            return Err(HawDBError::Storage(
                "search generation delta document ids must not be empty".into(),
            ));
        }
    }
    for index in 1..upsert_len {
        checkpoint(task)?;
        if upsert_id(index - 1) == upsert_id(index) {
            return Err(HawDBError::Storage(
                "search generation delta contains duplicate upsert ids".into(),
            ));
        }
    }
    for index in 1..delete_len {
        checkpoint(task)?;
        if delete_id(index - 1) == delete_id(index) {
            return Err(HawDBError::Storage(
                "search generation delta contains duplicate delete ids".into(),
            ));
        }
    }
    let mut upsert_index = 0usize;
    let mut delete_index = 0usize;
    while upsert_index < upsert_len && delete_index < delete_len {
        checkpoint(task)?;
        let left = upsert_id(upsert_index);
        let right = delete_id(delete_index);
        match left.cmp(right) {
            std::cmp::Ordering::Less => upsert_index = upsert_index.saturating_add(1),
            std::cmp::Ordering::Greater => delete_index = delete_index.saturating_add(1),
            std::cmp::Ordering::Equal => {
                return Err(HawDBError::Storage(format!(
                    "search generation delta contains both upsert and delete for {right}"
                )));
            }
        }
    }
    Ok(())
}

fn delta_working_bytes(delta: &SearchProjectionDelta, task: &RuntimeTaskContext) -> Result<u64> {
    let mut total = 0u64;
    for row in &delta.upserts {
        checkpoint(task)?;
        let embedding_bytes = row.embedding.as_ref().map_or(0u64, |embedding| {
            (embedding.len() as u64).saturating_mul(std::mem::size_of::<f32>() as u64)
        });
        let mut metadata_bytes = 0u64;
        for (name, value) in &row.metadata {
            checkpoint(task)?;
            metadata_bytes = metadata_bytes
                .saturating_add(name.len() as u64)
                .saturating_add(value.len() as u64);
        }
        total = total
            .saturating_add(std::mem::size_of::<crate::SearchProjectionRow>() as u64)
            .saturating_add(row.external_id.len() as u64)
            .saturating_add(row.title.len() as u64)
            .saturating_add(row.body.len() as u64)
            .saturating_add(row.source_id.as_ref().map_or(0, |value| value.len() as u64))
            .saturating_add(embedding_bytes)
            .saturating_add(metadata_bytes);
    }
    for id in &delta.deletes {
        checkpoint(task)?;
        total = total
            .saturating_add(std::mem::size_of::<String>() as u64)
            .saturating_add(id.len() as u64);
    }
    Ok(total)
}

#[cfg(test)]
mod tests;
