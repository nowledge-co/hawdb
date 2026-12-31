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

//! Internal graph algorithm execution over storage-neutral reads.

use crate::binding::Binding;
use crate::expression::property_filter_from_predicate;
use crate::kernel::{push_bounded_operator_binding, OperatorMemoryTracker};
use crate::observer::QueryExecutionObserver;
use crate::pipeline::{emit_owned_binding_batches, runtime_checkpoint, BatchControl, BindingBatch};
use crate::predicate::node_matches_property_filter;
use crate::store::{GraphExecutionRead, ScanControl};
use crate::{ExecutionLimit, ExecutionMemoryConfig, QueryMemoryClass, QueryMemoryLedger};
use hawdb_analytics::{
    LouvainProcedureOptions, PageRankProcedureOptions, ProjectedGraph, ProjectionLayout,
    ProjectionMemoryBudget,
};
use hawdb_core::{
    Catalog, HawDBError, ResourceBudgetError, ResourceBudgetKind, ResourceBudgetScope, Result,
    RuntimeTaskContext, Value,
};
use hawdb_plan_cypher::{GraphAlgorithmIdentity, GraphAlgorithmKind, Predicate};
use hawdb_storage_contracts::{NodeId, NodeRecord, RelRecord};
use std::collections::{BTreeMap, BTreeSet};

mod streaming;

/// Borrows the existing query/store seams without owning admission or catalog mutation.
#[derive(Clone, Copy)]
pub struct GraphAlgorithmContext<'a> {
    pub catalog: &'a Catalog,
    pub store: &'a dyn GraphExecutionRead,
    pub memory: &'a ExecutionMemoryConfig,
    pub memory_ledger: &'a QueryMemoryLedger,
    pub task_context: Option<&'a RuntimeTaskContext>,
    pub observer: &'a QueryExecutionObserver,
}

#[derive(Clone, Copy)]
pub struct GraphAlgorithmSpec<'a> {
    pub algorithm: &'a GraphAlgorithmKind,
    pub graph_name: &'a str,
    pub options: &'a hawdb_plan_cypher::GraphAlgorithmOptions,
    pub score_column: &'a str,
    pub return_node_identity: bool,
    pub node_visibility_predicate: &'a Option<Predicate>,
}

pub struct ProjectedGraphFilters<'a> {
    pub node_labels: &'a [String],
    pub rel_types: &'a [String],
    pub relationship_predicates:
        &'a BTreeMap<String, hawdb_storage_contracts::projection::ProjectedRelationshipPredicate>,
}

impl GraphAlgorithmSpec<'_> {
    fn page_rank_options(self) -> Result<PageRankProcedureOptions> {
        let defaults = PageRankProcedureOptions::default();
        let options = PageRankProcedureOptions {
            iterations: self.options.max_iterations.unwrap_or(defaults.iterations),
            damping: self.options.damping.unwrap_or(defaults.damping),
            tolerance: self.options.tolerance.unwrap_or(defaults.tolerance),
            normalize_initial: self
                .options
                .normalize_initial
                .unwrap_or(defaults.normalize_initial),
        };
        options.validate()?;
        Ok(options)
    }

    fn louvain_options(self) -> Result<LouvainProcedureOptions> {
        let defaults = LouvainProcedureOptions::default();
        let options = LouvainProcedureOptions {
            max_iterations: self
                .options
                .max_iterations
                .unwrap_or(defaults.max_iterations),
            max_levels: self
                .options
                .max_levels
                .or(self.options.max_phases)
                .unwrap_or(defaults.max_levels),
            hierarchy: self.options.max_levels.is_some(),
            resolution: self.options.resolution.unwrap_or(defaults.resolution),
        };
        options.validate()?;
        Ok(options)
    }

    fn validate_options(self) -> Result<()> {
        match self.algorithm {
            GraphAlgorithmKind::PageRank => {
                self.page_rank_options()?;
            }
            GraphAlgorithmKind::Louvain => {
                self.louvain_options()?;
            }
        }
        Ok(())
    }

    pub fn stream(
        self,
        context: GraphAlgorithmContext<'_>,
        execution_limit: ExecutionLimit,
        emit: &mut dyn FnMut(BindingBatch) -> Result<BatchControl>,
    ) -> Result<BatchControl> {
        self.stream_with_identity(
            context,
            execution_limit,
            GraphAlgorithmIdentity::legacy(self.return_node_identity),
            emit,
        )
    }

    pub(crate) fn stream_with_identity(
        self,
        context: GraphAlgorithmContext<'_>,
        execution_limit: ExecutionLimit,
        identity: GraphAlgorithmIdentity,
        emit: &mut dyn FnMut(BindingBatch) -> Result<BatchControl>,
    ) -> Result<BatchControl> {
        let Self {
            algorithm,
            graph_name,
            options: _,
            score_column,
            return_node_identity: _,
            node_visibility_predicate,
        } = self;
        let Some(definition) = context.store.projected_graph_definition(graph_name) else {
            return Err(HawDBError::Execution(format!(
                "projected graph '{graph_name}' does not exist"
            )));
        };
        self.validate_options()?;
        let node_visibility_filter = node_visibility_predicate
            .as_ref()
            .map(property_filter_from_predicate)
            .transpose()?;
        let layout = match algorithm {
            GraphAlgorithmKind::PageRank => ProjectionLayout::Outgoing,
            GraphAlgorithmKind::Louvain => ProjectionLayout::Undirected,
        };
        let budget = ProjectionMemoryBudget::new(context.memory.blocking_operator_bytes);
        let required_properties = node_visibility_filter
            .as_ref()
            .map(crate::traversal::property_filter_required_properties)
            .unwrap_or_default();
        let required_rel_properties =
            collect_projected_relationship_properties(&definition.relationship_predicates);
        let retained_account = context.memory_ledger.account(
            QueryMemoryClass::BlockingState,
            "GraphAlgorithm",
            context.memory.blocking_operator_bytes,
        );
        let source_account = context.memory_ledger.source_account_retaining(
            "GraphAlgorithm source",
            context.memory.query_memory_bytes,
            retained_account.clone(),
        );
        let mut source = GraphExecutionProjectionSource(
            context.store,
            context.task_context,
            Some(&required_properties),
            Some(&required_rel_properties),
            source_account.clone(),
            Some(std::cell::RefCell::new(
                OperatorMemoryTracker::with_account(
                    context.memory.blocking_operator_bytes,
                    retained_account,
                ),
            )),
        );
        let admitted = if let Some(filter) = node_visibility_filter.as_ref() {
            try_projected_graph_with_filters_admitted(
                context.catalog,
                &source,
                ProjectedGraphFilters {
                    node_labels: &definition.node_labels,
                    rel_types: &definition.rel_types,
                    relationship_predicates: &definition.relationship_predicates,
                },
                |node| node_matches_property_filter(node, filter),
                layout,
                budget,
            )
        } else {
            try_projected_graph_with_filters_admitted(
                context.catalog,
                &source,
                ProjectedGraphFilters {
                    node_labels: &definition.node_labels,
                    rel_types: &definition.rel_types,
                    relationship_predicates: &definition.relationship_predicates,
                },
                |_| true,
                layout,
                budget,
            )
        };
        let graph = match admitted {
            Ok(graph) => {
                let estimate = match algorithm {
                    GraphAlgorithmKind::PageRank => graph.page_rank_memory_estimate(),
                    GraphAlgorithmKind::Louvain => {
                        graph.louvain_procedure_memory_estimate(self.louvain_options()?)
                    }
                };
                if estimate.total_peak_bytes > context.memory.blocking_operator_bytes.get() {
                    drop(graph);
                    drop(source);
                    return self.stream_external_with_identity(
                        context,
                        execution_limit,
                        identity,
                        emit,
                    );
                }
                graph
            }
            Err(error) if error.storage_error.is_none() => {
                drop(source);
                return self.stream_external_with_identity(
                    context,
                    execution_limit,
                    identity,
                    emit,
                );
            }
            Err(error) => {
                // ProjectionSource transports scan errors as strings. Preserve
                // the runtime's typed cancellation/deadline outcome when the
                // checkpoint inside that scan stopped the projection build.
                runtime_checkpoint(context.task_context)?;
                return Err(HawDBError::Execution(error.to_string()));
            }
        };
        runtime_checkpoint(context.task_context)?;
        let mut tracker = source
            .5
            .take()
            .expect("query projection owns its retained reservation")
            .into_inner();
        let input_rows = graph.node_count();
        let output_limit = execution_limit.output_rows.unwrap_or(usize::MAX);
        let mut output_tracker = OperatorMemoryTracker::with_account(
            context.memory.query_memory_bytes,
            context.memory_ledger.account(
                QueryMemoryClass::ResultMaterialization,
                "GraphAlgorithm results",
                context.memory.query_memory_bytes,
            ),
        );
        let execution_result: Result<Vec<Binding>> = (|| match algorithm {
            GraphAlgorithmKind::PageRank => {
                let options = self.page_rank_options()?;
                let estimate = graph.page_rank_memory_estimate();
                charge_graph_algorithm_memory(
                    "PageRank",
                    "scratch and result state",
                    &mut tracker,
                    estimate.algorithm_peak_bytes,
                )?;
                let scores =
                    graph.page_rank_procedure_with_context(options, context.task_context)?;
                tracker.release(estimate.algorithm_peak_bytes);
                let result_bytes =
                    estimated_vec_memory_bytes::<hawdb_analytics::PageRankScore>(scores.len());
                charge_graph_algorithm_memory(
                    "PageRank",
                    "materialized result",
                    &mut tracker,
                    result_bytes,
                )?;
                let mut bindings = Vec::with_capacity(scores.len().min(output_limit));
                let mut hydrator = (!identity.is_empty() && output_limit > 0 && !scores.is_empty())
                    .then(|| {
                        NodeIdentityHydrator::new(
                            context.catalog,
                            &definition.node_labels,
                            identity,
                            &source_account,
                            context.task_context,
                        )
                    })
                    .transpose()?;
                for score in scores.into_iter().take(output_limit) {
                    let mut values = BTreeMap::from([
                        ("node".to_string(), Value::Int(score.node.0 as i64)),
                        (score_column.to_owned(), Value::Float(score.score)),
                    ]);
                    let hydration = if let Some(hydrator) = hydrator.as_mut() {
                        Some(hydrator.append(&mut values, context, score.node, &source_account)?)
                    } else {
                        None
                    };
                    let push_result = push_bounded_operator_binding(
                        "GraphAlgorithm",
                        &mut bindings,
                        Binding {
                            values,
                            nodes: BTreeMap::new().into(),
                            relationships: BTreeMap::new().into(),
                        },
                        &mut output_tracker,
                    );
                    drop(hydration);
                    push_result?;
                }
                drop(hydrator);
                tracker.release(result_bytes);
                Ok(bindings)
            }
            GraphAlgorithmKind::Louvain => {
                let options = self.louvain_options()?;
                let estimate = graph.louvain_procedure_memory_estimate(options);
                charge_graph_algorithm_memory(
                    "Louvain",
                    "scratch and result state",
                    &mut tracker,
                    estimate.algorithm_peak_bytes,
                )?;
                let assignments =
                    graph.louvain_procedure_with_context(options, context.task_context)?;
                tracker.release(estimate.algorithm_peak_bytes);
                let result_bytes = estimated_vec_memory_bytes::<
                    hawdb_analytics::HierarchicalCommunityAssignment,
                >(assignments.len());
                charge_graph_algorithm_memory(
                    "Louvain",
                    "materialized result",
                    &mut tracker,
                    result_bytes,
                )?;
                let mut bindings = Vec::with_capacity(assignments.len().min(output_limit));
                let mut hydrator =
                    (!identity.is_empty() && output_limit > 0 && !assignments.is_empty())
                        .then(|| {
                            NodeIdentityHydrator::new(
                                context.catalog,
                                &definition.node_labels,
                                identity,
                                &source_account,
                                context.task_context,
                            )
                        })
                        .transpose()?;
                for assignment in assignments.into_iter().take(output_limit) {
                    let mut values = BTreeMap::from([
                        ("node".to_string(), Value::Int(assignment.node.0 as i64)),
                        ("level".to_string(), Value::Int(assignment.level as i64)),
                        (
                            "louvain_id".to_string(),
                            Value::Int(assignment.community.0 as i64),
                        ),
                    ]);
                    let hydration = if let Some(hydrator) = hydrator.as_mut() {
                        Some(hydrator.append(
                            &mut values,
                            context,
                            assignment.node,
                            &source_account,
                        )?)
                    } else {
                        None
                    };
                    let push_result = push_bounded_operator_binding(
                        "GraphAlgorithm",
                        &mut bindings,
                        Binding {
                            values,
                            nodes: BTreeMap::new().into(),
                            relationships: BTreeMap::new().into(),
                        },
                        &mut output_tracker,
                    );
                    drop(hydration);
                    push_result?;
                }
                drop(hydrator);
                tracker.release(result_bytes);
                Ok(bindings)
            }
        })();
        context
            .observer
            .record_blocking_memory_report(graph_algorithm_memory_report(
                &tracker,
                input_rows,
                context.memory,
            ));
        let bindings = execution_result?;
        if !identity.is_empty() {
            for binding in &bindings {
                runtime_checkpoint(context.task_context)?;
                check_algorithm_row_payload(
                    crate::binding::binding_memory_bytes(binding),
                    context.memory.batch_payload_bytes.get(),
                )?;
            }
        }
        emit_owned_binding_batches(bindings, context.memory.batch_rows.get(), emit)
    }
}

fn check_algorithm_row_payload(bytes: usize, budget: usize) -> Result<()> {
    if bytes > budget {
        return Err(ResourceBudgetError {
            resource: ResourceBudgetKind::MemoryBytes,
            scope: ResourceBudgetScope::Operator,
            owner: "GraphAlgorithm output".into(),
            memory_class: Some(hawdb_core::MemoryClass::ResultMaterialization),
            requested: bytes as u64,
            used: 0,
            budget: budget as u64,
            budget_option: hawdb_core::ResourceBudgetOption::ExecutionMemoryConfigBatchPayloadBytes,
            message: format!(
                "graph algorithm result row uses {bytes} bytes, exceeding the per-row batch_payload_bytes ceiling {budget}; releasing buffered rows cannot make this row fit"
            ),
            retryable: false,
        }.into());
    }
    Ok(())
}

struct NodeIdentityHydrator<'a> {
    catalog: &'a Catalog,
    identity: GraphAlgorithmIdentity,
    map_bytes: usize,
    id_properties: BTreeSet<String>,
    preferred_labels: Vec<(hawdb_core::LabelId, &'a str)>,
    label_names: Vec<&'a str>,
    label_names_charged_bytes: usize,
    cache_lease: Option<crate::QueryMemoryLease>,
}

impl<'a> NodeIdentityHydrator<'a> {
    fn new(
        catalog: &'a Catalog,
        preferred_labels: &'a [String],
        identity: GraphAlgorithmIdentity,
        source_account: &crate::QueryMemoryAccount,
        task_context: Option<&RuntimeTaskContext>,
    ) -> Result<Self> {
        runtime_checkpoint(task_context)?;
        let map_bytes = identity.columns().fold(0usize, |bytes, column| {
            bytes
                .saturating_add(std::mem::size_of::<(String, Value)>().saturating_mul(3))
                .saturating_add(column.len())
        });
        let preferred_count = if identity.node_label {
            preferred_labels
                .iter()
                .filter(|label| catalog.label_id(label).is_some())
                .count()
        } else {
            0
        };
        let id_bytes = if identity.node_id {
            std::mem::size_of::<BTreeSet<String>>()
                .saturating_add(std::mem::size_of::<String>())
                .saturating_add("id".len())
        } else {
            0
        };
        let preferred_bytes =
            preferred_count.saturating_mul(std::mem::size_of::<(hawdb_core::LabelId, &str)>());
        let cache_bytes = id_bytes.saturating_add(preferred_bytes);
        let cache_lease = if cache_bytes > 0 {
            Some(source_account.reserve(cache_bytes)?)
        } else {
            None
        };
        let id_properties = if identity.node_id {
            BTreeSet::from(["id".to_string()])
        } else {
            BTreeSet::new()
        };
        let mut resolved_preferred = Vec::with_capacity(preferred_count);
        if identity.node_label {
            for label in preferred_labels {
                if let Some(id) = catalog.label_id(label) {
                    resolved_preferred.push((id, label.as_str()));
                }
            }
        }
        Ok(Self {
            catalog,
            identity,
            map_bytes,
            id_properties,
            preferred_labels: resolved_preferred,
            label_names: Vec::new(),
            label_names_charged_bytes: 0,
            cache_lease,
        })
    }

    fn append(
        &mut self,
        values: &mut BTreeMap<String, Value>,
        context: GraphAlgorithmContext<'_>,
        node_id: NodeId,
        source_account: &crate::QueryMemoryAccount,
    ) -> Result<crate::QueryMemoryLease> {
        runtime_checkpoint(context.task_context)?;
        let mut hydration = source_account.reserve(self.map_bytes)?;
        let mut node = context
            .store
            .projected_node_owned_admitted(node_id, None, &self.id_properties, &mut |bytes| {
                runtime_checkpoint(context.task_context)?;
                hydration.grow(bytes)?;
                Ok(())
            })?
            .ok_or_else(|| {
                HawDBError::Execution(format!(
                    "graph algorithm result references missing node {}",
                    node_id.0
                ))
            })?;
        if self.identity.node_id {
            values.insert(
                "node_id".to_string(),
                node.properties.remove("id").unwrap_or(Value::Null),
            );
        }
        if self.identity.node_label {
            let label = self
                .preferred_labels
                .iter()
                .find_map(|&(label_id, name)| node.labels.contains(&label_id).then_some(name))
                .or_else(|| {
                    node.labels
                        .iter()
                        .find_map(|label_id| self.catalog.label_name(*label_id))
                });
            let label_bytes = label
                .map_or(0, str::len)
                .saturating_add(std::mem::size_of::<Value>());
            hydration.grow(label_bytes)?;
            let label = label
                .map(|label| Value::String(label.to_string()))
                .unwrap_or(Value::Null);
            values.insert("node_label".to_string(), label);
        }
        if self.identity.node_labels {
            self.label_names.clear();
            let needed = node.labels.len();
            if self.label_names.capacity() < needed {
                let target_bytes = needed.saturating_mul(std::mem::size_of::<&str>());
                let grow_bytes = target_bytes.saturating_sub(self.label_names_charged_bytes);
                if grow_bytes > 0 {
                    if let Some(cache_lease) = self.cache_lease.as_mut() {
                        cache_lease.grow(grow_bytes)?;
                    } else {
                        self.cache_lease = Some(source_account.reserve(grow_bytes)?);
                    }
                    self.label_names_charged_bytes = target_bytes;
                }
                self.label_names.reserve_exact(needed);
            }
            let mut bytes = std::mem::size_of::<Value>().saturating_mul(needed);
            for label in &node.labels {
                let name = self.catalog.label_name(*label).ok_or_else(|| {
                    HawDBError::StorageIntegrity(
                        "graph algorithm node references an unknown label".into(),
                    )
                })?;
                bytes = bytes.saturating_add(name.len());
                self.label_names.push(name);
            }
            hydration.grow(bytes)?;
            if self.label_names.len() > 1 {
                self.label_names.sort_unstable();
            }
            let mut labels = Vec::with_capacity(self.label_names.len());
            for name in &self.label_names {
                runtime_checkpoint(context.task_context)?;
                labels.push(Value::String((*name).to_string()));
            }
            values.insert("node_labels".to_string(), Value::List(labels));
        }
        Ok(hydration)
    }
}

fn append_node_identity(
    values: &mut BTreeMap<String, Value>,
    context: GraphAlgorithmContext<'_>,
    node_id: NodeId,
    preferred_labels: &[String],
    identity: GraphAlgorithmIdentity,
    source_account: &crate::QueryMemoryAccount,
) -> Result<crate::QueryMemoryLease> {
    let mut hydrator = NodeIdentityHydrator::new(
        context.catalog,
        preferred_labels,
        identity,
        source_account,
        context.task_context,
    )?;
    hydrator.append(values, context, node_id, source_account)
}

fn charge_graph_algorithm_memory(
    algorithm: &'static str,
    phase: &'static str,
    tracker: &mut OperatorMemoryTracker,
    bytes: usize,
) -> Result<()> {
    if tracker.would_exceed(bytes) {
        return Err(HawDBError::Execution(format!(
            "GraphAlgorithm {algorithm} {phase} requires {} tracked bytes, exceeding blocking_operator_bytes {}",
            tracker.used_bytes.saturating_add(bytes),
            tracker.budget_bytes,
        )));
    }
    tracker.try_charge(bytes).map_err(|error| match error {
        HawDBError::Execution(message) => HawDBError::Execution(format!(
            "GraphAlgorithm {algorithm} {phase} memory admission failed: {message}"
        )),
        HawDBError::ResourceBudgetExceeded(mut cause) => {
            cause.message = format!(
                "GraphAlgorithm {algorithm} {phase} memory admission failed: {}",
                cause.message
            );
            HawDBError::ResourceBudgetExceeded(cause)
        }
        error => error,
    })?;
    Ok(())
}

fn estimated_vec_memory_bytes<T>(item_count: usize) -> usize {
    item_count
        .saturating_mul(std::mem::size_of::<T>())
        .saturating_mul(2)
}

fn graph_algorithm_memory_report(
    tracker: &OperatorMemoryTracker,
    input_rows: usize,
    memory: &ExecutionMemoryConfig,
) -> crate::BlockingOperatorMemoryReport {
    crate::BlockingOperatorMemoryReport {
        operator: "GraphAlgorithm".to_string(),
        budget_bytes: tracker.budget_bytes,
        peak_tracked_bytes: tracker.peak_bytes,
        input_rows,
        candidate_rows: 0,
        replay_rows: 0,
        repartitions: 0,
        max_spill_bytes: memory.max_spill_bytes.get(),
        max_spill_runs: memory.max_spill_runs.get(),
        spilled_bytes: 0,
        spill_run_count: 0,
        spilled_rows: 0,
    }
}

pub fn try_projected_graph_with_node_filter(
    catalog: &Catalog,
    store: &dyn GraphExecutionRead,
    node_labels: &[String],
    rel_types: &[String],
    include_node: impl Fn(&NodeRecord) -> bool,
    layout: ProjectionLayout,
    budget: ProjectionMemoryBudget,
) -> Result<ProjectedGraph> {
    try_projected_graph_with_filters(
        catalog,
        store,
        ProjectedGraphFilters {
            node_labels,
            rel_types,
            relationship_predicates: &BTreeMap::new(),
        },
        include_node,
        layout,
        budget,
    )
}

pub fn try_projected_graph_with_filters(
    catalog: &Catalog,
    store: &dyn GraphExecutionRead,
    filters: ProjectedGraphFilters<'_>,
    include_node: impl Fn(&NodeRecord) -> bool,
    layout: ProjectionLayout,
    budget: ProjectionMemoryBudget,
) -> Result<ProjectedGraph> {
    // This standalone API bounds projection output; query execution instead
    // provides a bounded shared root account for source and retained graph.
    let required_rel_properties =
        collect_projected_relationship_properties(filters.relationship_predicates);
    try_projected_graph_with_filters_admitted(
        catalog,
        &GraphExecutionProjectionSource(
            store,
            None,
            None,
            Some(&required_rel_properties),
            QueryMemoryLedger::new(std::num::NonZeroUsize::new(usize::MAX).unwrap()).account(
                QueryMemoryClass::BlockingState,
                "GraphAlgorithm standalone source",
                std::num::NonZeroUsize::new(usize::MAX).unwrap(),
            ),
            None,
        ),
        filters,
        include_node,
        layout,
        budget,
    )
    .map_err(HawDBError::from_execution_error)
}

fn try_projected_graph_with_filters_admitted(
    catalog: &Catalog,
    source: &GraphExecutionProjectionSource<'_>,
    filters: ProjectedGraphFilters<'_>,
    include_node: impl Fn(&NodeRecord) -> bool,
    layout: ProjectionLayout,
    budget: ProjectionMemoryBudget,
) -> std::result::Result<ProjectedGraph, hawdb_analytics::ProjectionMemoryAdmissionError> {
    let ProjectedGraphFilters {
        node_labels,
        rel_types,
        relationship_predicates,
    } = filters;
    if node_labels.is_empty() && rel_types.is_empty() && relationship_predicates.is_empty() {
        return ProjectedGraph::try_from_store_with_node_filter_and_layout(
            source,
            None,
            include_node,
            layout,
            budget,
        );
    }
    let label_ids = node_labels
        .iter()
        .filter_map(|label| catalog.label_id(label))
        .collect::<Vec<_>>();
    if !node_labels.is_empty() && label_ids.is_empty() {
        return ProjectedGraph::try_from_store_labels_without_edges_with_node_filter_and_layout(
            source,
            &[],
            include_node,
            layout,
            budget,
        );
    }
    let rel_type_ids = rel_types
        .iter()
        .filter_map(|rel_type| catalog.rel_type_id(rel_type))
        .collect::<Vec<_>>();
    let relationship_filters = relationship_predicates
        .iter()
        .filter_map(|(rel_type, predicate)| {
            catalog
                .rel_type_id(rel_type)
                .map(|rel_type_id| (rel_type_id, predicate))
        })
        .collect::<BTreeMap<_, _>>();
    if !rel_types.is_empty() && rel_type_ids.is_empty() {
        if label_ids.is_empty() {
            return ProjectedGraph::try_from_store_without_edges_with_node_filter_and_layout(
                source,
                include_node,
                layout,
                budget,
            );
        }
        return ProjectedGraph::try_from_store_labels_without_edges_with_node_filter_and_layout(
            source,
            &label_ids,
            include_node,
            layout,
            budget,
        );
    }
    ProjectedGraph::try_from_store_labels_and_rel_types_with_filters_and_layout(
        source,
        &label_ids,
        &rel_type_ids,
        include_node,
        |relationship| {
            relationship_filters
                .get(&relationship.rel_type)
                .is_none_or(|predicate| predicate.matches(&relationship.properties))
        },
        layout,
        budget,
    )
}

pub fn bind_projected_relationship_predicates(
    predicates: &BTreeMap<String, Predicate>,
) -> Result<BTreeMap<String, hawdb_storage_contracts::projection::ProjectedRelationshipPredicate>> {
    predicates
        .iter()
        .map(|(rel_type, predicate)| {
            bind_projected_relationship_predicate(predicate)
                .map(|predicate| (rel_type.clone(), predicate))
        })
        .collect()
}

fn bind_projected_relationship_predicate(
    predicate: &Predicate,
) -> Result<hawdb_storage_contracts::projection::ProjectedRelationshipPredicate> {
    use hawdb_plan_cypher::ComparisonOp;
    use hawdb_storage_contracts::projection::ProjectedRelationshipPredicate;

    match predicate {
        Predicate::And(predicates) if !predicates.is_empty() => predicates
            .iter()
            .map(bind_projected_relationship_predicate)
            .collect::<Result<Vec<_>>>()
            .map(ProjectedRelationshipPredicate::And),
        Predicate::Or(predicates) if !predicates.is_empty() => predicates
            .iter()
            .map(bind_projected_relationship_predicate)
            .collect::<Result<Vec<_>>>()
            .map(ProjectedRelationshipPredicate::Or),
        Predicate::PropertyEq {
            variable,
            property,
            value,
        } if variable == "r" => Ok(ProjectedRelationshipPredicate::Eq {
            property: property.clone(),
            value: value.clone(),
        }),
        Predicate::PropertyNotEq {
            variable,
            property,
            value,
        } if variable == "r" => Ok(ProjectedRelationshipPredicate::Ne {
            property: property.clone(),
            value: value.clone(),
        }),
        Predicate::PropertyCompare {
            variable,
            property,
            op,
            value,
        } if variable == "r" => Ok(match op {
            ComparisonOp::Lt => ProjectedRelationshipPredicate::Lt {
                property: property.clone(),
                value: value.clone(),
            },
            ComparisonOp::Lte => ProjectedRelationshipPredicate::Lte {
                property: property.clone(),
                value: value.clone(),
            },
            ComparisonOp::Gt => ProjectedRelationshipPredicate::Gt {
                property: property.clone(),
                value: value.clone(),
            },
            ComparisonOp::Gte => ProjectedRelationshipPredicate::Gte {
                property: property.clone(),
                value: value.clone(),
            },
        }),
        Predicate::PropertyIsNull { variable, property } if variable == "r" => {
            Ok(ProjectedRelationshipPredicate::IsNull {
                property: property.clone(),
            })
        }
        Predicate::PropertyIsNotNull { variable, property } if variable == "r" => {
            Ok(ProjectedRelationshipPredicate::IsNotNull {
                property: property.clone(),
            })
        }
        _ => Err(HawDBError::Semantic(
            "projected relationship predicates support only literal r.property comparisons, IS [NOT] NULL, and open-end (IS NULL OR > / >=) disjunctions joined by AND"
                .to_string(),
        )),
    }
}

fn collect_predicate_properties(
    predicate: &hawdb_storage_contracts::projection::ProjectedRelationshipPredicate,
    out: &mut BTreeSet<String>,
) {
    use hawdb_storage_contracts::projection::ProjectedRelationshipPredicate as P;
    match predicate {
        P::And(predicates) | P::Or(predicates) => {
            for child in predicates {
                collect_predicate_properties(child, out);
            }
        }
        P::Eq { property, .. }
        | P::Ne { property, .. }
        | P::Lt { property, .. }
        | P::Lte { property, .. }
        | P::Gt { property, .. }
        | P::Gte { property, .. }
        | P::IsNull { property }
        | P::IsNotNull { property } => {
            out.insert(property.clone());
        }
    }
}

fn collect_projected_relationship_properties(
    predicates: &BTreeMap<
        String,
        hawdb_storage_contracts::projection::ProjectedRelationshipPredicate,
    >,
) -> BTreeSet<String> {
    let mut properties = BTreeSet::new();
    for predicate in predicates.values() {
        collect_predicate_properties(predicate, &mut properties);
    }
    properties
}

struct GraphExecutionProjectionSource<'a>(
    &'a dyn GraphExecutionRead,
    Option<&'a RuntimeTaskContext>,
    Option<&'a BTreeSet<String>>,
    Option<&'a BTreeSet<String>>,
    crate::QueryMemoryAccount,
    Option<std::cell::RefCell<OperatorMemoryTracker>>,
);

impl hawdb_analytics::ProjectionSource for GraphExecutionProjectionSource<'_> {
    fn admit_projection_memory(&self, total_bytes: usize) -> std::result::Result<(), String> {
        runtime_checkpoint(self.1).map_err(|error| error.to_string())?;
        if let Some(tracker) = &self.5 {
            let mut tracker = tracker.borrow_mut();
            let additional = total_bytes.saturating_sub(tracker.used_bytes);
            tracker
                .try_charge(additional)
                .map_err(|error| error.to_string())?;
        }
        Ok(())
    }

    fn visit_projection_nodes(
        &self,
        visitor: &mut dyn FnMut(NodeRecord) -> hawdb_analytics::ProjectionScanControl,
    ) -> std::result::Result<hawdb_analytics::ProjectionScanControl, String> {
        let mut ordinal = 0usize;
        let mut consume = |node| {
            if ordinal.is_multiple_of(1024) {
                runtime_checkpoint(self.1)?;
            }
            ordinal = ordinal.saturating_add(1);
            Ok(match visitor(node) {
                hawdb_analytics::ProjectionScanControl::Continue => ScanControl::Continue,
                hawdb_analytics::ProjectionScanControl::Stop => ScanControl::Stop,
            })
        };
        let control = match self.2 {
            Some(properties) => {
                let mut admit_lease =
                    |bytes| crate::store::admit_graph_read_lease(&self.4, self.1, bytes).map(Some);
                self.0.visit_projected_nodes_with_lease(
                    None,
                    properties,
                    self.1,
                    &mut admit_lease,
                    &mut |node| {
                        consume(NodeRecord {
                            id: node.id,
                            labels: node.labels,
                            properties: node.properties,
                        })
                    },
                )
            }
            None => {
                let mut admit =
                    |bytes| crate::store::admit_graph_read(&self.4, self.1, bytes).map(Some);
                self.0.visit_nodes_with_allocation(
                    None,
                    &mut hawdb_storage_contracts::read_view::ControlledGraphReadAllocator::new(
                        &mut admit, self.1,
                    ),
                    &mut |input| {
                        let (node, _allocation) = input.into_parts();
                        consume(node)
                    },
                )
            }
        };
        control
            .map(|control| match control {
                ScanControl::Continue => hawdb_analytics::ProjectionScanControl::Continue,
                ScanControl::Stop => hawdb_analytics::ProjectionScanControl::Stop,
            })
            .map_err(|error| error.to_string())
    }

    fn visit_projection_relationships(
        &self,
        visitor: &mut dyn FnMut(RelRecord) -> hawdb_analytics::ProjectionScanControl,
    ) -> std::result::Result<hawdb_analytics::ProjectionScanControl, String> {
        let mut ordinal = 0usize;
        let mut consume = |relationship| {
            if ordinal.is_multiple_of(1024) {
                runtime_checkpoint(self.1)?;
            }
            ordinal = ordinal.saturating_add(1);
            Ok(match visitor(relationship) {
                hawdb_analytics::ProjectionScanControl::Continue => ScanControl::Continue,
                hawdb_analytics::ProjectionScanControl::Stop => ScanControl::Stop,
            })
        };
        let control = match self.3 {
            Some(properties) => {
                let mut admit_lease =
                    |bytes| crate::store::admit_graph_read_lease(&self.4, self.1, bytes).map(Some);
                self.0.visit_projected_relationships_with_lease(
                    None,
                    properties,
                    self.1,
                    &mut admit_lease,
                    &mut consume,
                )
            }
            None => {
                let mut admit =
                    |bytes| crate::store::admit_graph_read(&self.4, self.1, bytes).map(Some);
                self.0.visit_relationships_with_allocation(
                    None,
                    &mut hawdb_storage_contracts::read_view::ControlledGraphReadAllocator::new(
                        &mut admit, self.1,
                    ),
                    &mut |input| {
                        let (relationship, _allocation) = input.into_parts();
                        consume(relationship)
                    },
                )
            }
        };
        control
            .map(|control| match control {
                ScanControl::Continue => hawdb_analytics::ProjectionScanControl::Continue,
                ScanControl::Stop => hawdb_analytics::ProjectionScanControl::Stop,
            })
            .map_err(|error| error.to_string())
    }
}

#[cfg(test)]
mod tests;
