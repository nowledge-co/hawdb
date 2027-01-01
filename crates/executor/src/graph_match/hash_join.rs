// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

//! `GraphMatchExec` as a hash join at the meeting node (#1485).
//!
//! A program whose only import is a node `key` can run its steps once, with
//! `key` unbound, instead of once per input row. Every complete match of
//! that build run is hashed on `key`'s node id in the shared admitted hash
//! join, which charges the build to the blocking-operator budget and spills
//! it when the budget is exceeded. Each input row then probes with its
//! `key` and is extended by the build matches of that node. The program's
//! relationships are all bound by the build run, so relationship uniqueness
//! is enforced there, as in the per-row program.
//!
//! The build evaluates only the plan's `build_conjuncts`, a text-order prefix
//! of conjuncts that cannot fail. The other conjuncts run in order on each
//! joined row, so a build match that joins no input row raises no error. An
//! optional program pads an input row that no joined row satisfies, and a
//! NULL `key` matches nothing.

use super::*;
use crate::blocking::{
    AdmittedHashJoin, AdmittedHashJoinAdapter, AdmittedHashJoinCandidate, AdmittedHashJoinControl,
    AdmittedHashJoinRecord, AdmittedHashJoinSide,
};
use hawdb_plan_cypher::{predicate_cannot_fail, GraphMatchHashJoin};
use std::collections::hash_map::RandomState;
use std::collections::HashSet;
use std::hash::BuildHasher;

const OPERATOR: &str = "GraphMatchExec hash join";

/// Bytes one build key id occupies in its set, including hash-table overhead.
const KEY_BYTES: usize = 32;

/// Whether the snapshot holds node `id`, reading only its labels.
fn node_exists(
    store: &dyn GraphExecutionRead,
    runtime: &MatchRuntime<'_>,
    id: NodeId,
) -> Result<bool> {
    let task_context = runtime.context.task_context;
    Ok(projected_node_with_lease(
        store,
        id,
        None,
        &BTreeSet::new(),
        &mut |bytes| admit_graph_read_lease(runtime.source_account, task_context, bytes).map(Some),
        task_context,
    )?
    .is_some())
}

/// The per-row program split into its build run and the conjuncts left for
/// each joined row.
#[derive(Debug)]
struct SplitProgram<'a> {
    build: GraphMatchProgram,
    /// Every conjunct in text order, for a deferred evaluation.
    all: &'a [Predicate],
    /// The other conjuncts in the per-row program's evaluation order.
    residual: Vec<&'a Predicate>,
    residual_placed: usize,
    probe_conjuncts: usize,
}

fn invalid(detail: &str) -> HawDBError {
    HawDBError::Execution(format!("invalid GraphMatchExec hash join: {detail}"))
}

fn split<'a>(
    program: &'a GraphMatchProgram,
    join: &GraphMatchHashJoin,
) -> Result<SplitProgram<'a>> {
    let [import] = program.imports.as_slice() else {
        return Err(invalid("the program must import only its key"));
    };
    if import.variable != join.key
        || import.kind != GraphEntityKind::Node
        || program.introduced.contains(&join.key)
    {
        return Err(invalid("the key must be the imported node"));
    }
    let conjuncts = program.predicate_conjuncts();
    let prefix = join.build_conjuncts.len();
    if join
        .build_conjuncts
        .iter()
        .enumerate()
        .any(|(position, index)| position != *index)
        || prefix > conjuncts.len()
        || join
            .build_conjuncts
            .iter()
            .any(|index| !predicate_cannot_fail(&conjuncts[*index]))
    {
        return Err(invalid("build conjuncts must be a prefix that cannot fail"));
    }
    let residual_len = conjuncts.len() - prefix;
    let residual_valid = join.residual_order.len() == residual_len
        && (join
            .residual_order
            .iter()
            .enumerate()
            .all(|(pos, index)| *index == prefix + pos)
            || {
                let mut order = join.residual_order.clone();
                order.sort_unstable();
                order
                    .into_iter()
                    .enumerate()
                    .all(|(pos, index)| index == prefix + pos)
            });
    if !residual_valid
        || join.residual_placed > join.residual_order.len()
        || join.probe_conjuncts > join.residual_placed
    {
        return Err(invalid("residual conjuncts must follow the per-row order"));
    }
    // The planner keeps every build conjunct to the pattern's own variables,
    // which the build binds; anything else would read an unbound name.
    debug_assert!(
        conjuncts[..prefix].iter().all(|conjunct| {
            hawdb_plan_cypher::predicate_variables(conjunct)
                .iter()
                .all(|name| name == &join.key || program.introduced.contains(name))
        }),
        "a hash join build conjunct reads a variable outside its pattern"
    );
    let mut introduced = Vec::with_capacity(program.introduced.len() + 1);
    introduced.extend(program.introduced.iter().cloned());
    if !introduced.contains(&join.key) {
        introduced.push(join.key.clone());
    }
    let build_predicate = match prefix {
        0 => None,
        1 => Some(conjuncts[0].clone()),
        _ => Some(Predicate::And(conjuncts[..prefix].to_vec())),
    };
    let (predicate_steps, edge_predicates) =
        if build_predicate.is_none() || program.predicate_steps.is_empty() {
            (Vec::new(), Vec::new())
        } else {
            let steps = join
                .build_conjuncts
                .iter()
                .map(|index| program.predicate_steps[*index])
                .collect();
            let edges = program
                .edge_predicates
                .iter()
                .copied()
                .filter(|index| *index < prefix)
                .collect();
            (steps, edges)
        };
    let build = GraphMatchProgram {
        imports: Vec::new(),
        introduced,
        projected_nodes: program.projected_nodes.clone(),
        projected_relationships: program.projected_relationships.clone(),
        steps: program.steps.clone(),
        predicate: build_predicate,
        predicate_steps,
        edge_predicates,
        optional: false,
        hash_join: None,
        id_set_conjuncts: Vec::new(),
        seeded_union: Vec::new(),
    };
    let residual = if residual_len == 0 {
        Vec::new()
    } else {
        join.residual_order
            .iter()
            .map(|index| &conjuncts[*index])
            .collect()
    };
    Ok(SplitProgram {
        build,
        all: conjuncts,
        residual,
        residual_placed: join.residual_placed,
        probe_conjuncts: join.probe_conjuncts,
    })
}

/// The id of `key` in a probe row, and whether it came from an imported
/// column (which may name a node the snapshot lacks) rather than a node an
/// earlier operator bound under the same name.
fn probe_key(row: &Binding, import: &GraphBindingImport) -> Result<Option<(u64, bool)>> {
    match row.values.get(&import.column) {
        Some(Value::Null) => Ok(None),
        Some(value) => entity_id(imported_entity(value, import)?, "_id").map(|id| Some((id, true))),
        None => match row.nodes.get(&import.column) {
            Some(node) => Ok(Some((node.id.0, false))),
            None => Err(HawDBError::Execution(format!(
                "missing graph column '{}' during MATCH",
                import.column
            ))),
        },
    }
}

struct JoinAdapter<'r, 'm, 'o> {
    runtime: &'r MatchRuntime<'m>,
    prepared_join_predicate: Option<crate::expression::PreparedPredicate<'r>>,
    key: &'r str,
    import: &'r GraphBindingImport,
    all: &'r [Predicate],
    residual: &'r [&'r Predicate],
    residual_placed: usize,
    probe_conjuncts: usize,
    introduced: &'r [String],
    optional: bool,
    drop_import_column: bool,
    hash_state: RandomState,
    output: &'o mut AccountedBindingBatch,
    emit: &'o mut dyn FnMut(BindingBatch) -> Result<BatchControl>,
    emitted: usize,
    limit: ExecutionLimit,
}

impl JoinAdapter<'_, '_, '_> {
    fn hash(&self, id: u64) -> u64 {
        self.hash_state.hash_one(id)
    }

    fn append_owned(&mut self, row: Binding) -> Result<AdmittedHashJoinControl> {
        if self.output.push(row, self.emit)? == BatchControl::Stop {
            return Ok(AdmittedHashJoinControl::Stop);
        }
        self.emitted += 1;
        if self.output.is_full() && self.output.emit(self.emit)? == BatchControl::Stop {
            return Ok(AdmittedHashJoinControl::Stop);
        }
        Ok(if self.limit.is_reached(self.emitted) {
            AdmittedHashJoinControl::Stop
        } else {
            AdmittedHashJoinControl::Continue
        })
    }

    fn predicate_context(&self) -> crate::expression::PredicateEvaluationContext<'_> {
        crate::expression::PredicateEvaluationContext {
            catalog: self.runtime.context.catalog,
            store: self.runtime.store,
            observer: self.runtime.context.observer,
            adjacency_memory: self.runtime.adjacency_memory(),
            task_context: self.runtime.context.task_context,
            prepared: self.prepared_join_predicate.as_ref(),
        }
    }

    fn holds(&self, conjunct: &Predicate, row: &Binding) -> Result<bool> {
        let context = self.predicate_context();
        crate::expression::evaluate_predicate_with_prepared_context(conjunct, row, &context)
    }

    fn conjunction_holds(&self, conjuncts: &[&Predicate], row: &Binding) -> Result<bool> {
        let context = self.predicate_context();
        crate::expression::evaluate_conjunction_with_prepared_context(conjuncts, row, &context)
    }

    /// Whether the conjuncts left for joined rows accept `row`, evaluated as
    /// the per-row program does: those it places before its last step one
    /// at a time, each false or NULL rejecting, and an error deferring to
    /// the whole predicate in text order on this complete match; then those
    /// after its last step as one conjunction.
    fn joined_holds(&self, row: &Binding) -> Result<bool> {
        for (position, conjunct) in self.residual.iter().enumerate() {
            if position >= self.residual_placed {
                return self.conjunction_holds(&self.residual[position..], row);
            }
            match self.holds(conjunct, row) {
                Ok(true) => {}
                Ok(false) => return Ok(false),
                Err(HawDBError::Execution(_)) => {
                    // Cancellation is sticky; report it rather than defer.
                    runtime_checkpoint(self.runtime.context.task_context)?;
                    let all_refs: Vec<&Predicate> = self.all.iter().collect();
                    return self.conjunction_holds(&all_refs, row);
                }
                Err(error) => return Err(error),
            }
        }
        Ok(true)
    }

    /// Whether the conjuncts the per-row program runs first, on the input
    /// row alone, reject `probe`. An error decides nothing here: the joined
    /// rows evaluate them again and defer as the per-row program would.
    fn probe_rejected(&self, probe: &Binding) -> Result<bool> {
        for conjunct in &self.residual[..self.probe_conjuncts] {
            match self.holds(conjunct, probe) {
                Ok(true) => {}
                Ok(false) => return Ok(true),
                Err(HawDBError::Execution(_)) => {
                    runtime_checkpoint(self.runtime.context.task_context)?;
                    return Ok(false);
                }
                Err(error) => return Err(error),
            }
        }
        Ok(false)
    }

    /// Like [`AdmittedHashJoinAdapter::visit_candidate`] for fused resident
    /// node-scan probes where `probe` binds only `self.key` and `build` is
    /// right-wins on `self.key`, so no probe `Binding` or `NodeRecord` needs
    /// to be allocated (#2341).
    fn visit_candidate_key_only(
        &mut self,
        probe_id: u64,
        build: &Binding,
    ) -> Result<AdmittedHashJoinCandidate> {
        runtime_checkpoint(self.runtime.context.task_context)?;
        let build_id = build.nodes.get(self.key).map(|node| node.id.0);
        if build_id != Some(probe_id) {
            return Ok(AdmittedHashJoinCandidate::rejected());
        }
        if !self.residual.is_empty() && !self.joined_holds(build)? {
            return Ok(AdmittedHashJoinCandidate::rejected());
        }
        let _lease = self.runtime.account.reserve(binding_memory_bytes(build))?;
        let row = build.clone();
        let control = self.append_owned(row)?;
        Ok(AdmittedHashJoinCandidate::matched(control))
    }

    /// The input row with this program's variables NULL.
    fn pad(&mut self, probe: &Binding) -> Result<AdmittedHashJoinControl> {
        let _lease = self.runtime.account.reserve(
            binding_memory_bytes(probe).saturating_add(
                self.introduced
                    .iter()
                    .map(|name| name.len() + 64)
                    .sum::<usize>(),
            ),
        )?;
        let mut row = probe.clone();
        for name in self.introduced {
            row.nodes.discard(name);
            row.relationships.discard(name);
            row.values.insert(name.clone(), Value::Null);
        }
        self.append_owned(row)
    }
}

impl AdmittedHashJoinAdapter for JoinAdapter<'_, '_, '_> {
    fn validate_spill_record(
        &mut self,
        side: AdmittedHashJoinSide,
        hash: u64,
        binding: &Binding,
    ) -> Result<()> {
        let id = match side {
            AdmittedHashJoinSide::Build => binding.nodes.get(self.key).map(|node| node.id.0),
            AdmittedHashJoinSide::Probe => probe_key(binding, self.import)?.map(|(id, _)| id),
        };
        if id.map(|id| self.hash(id)) != Some(hash) {
            return Err(HawDBError::StorageIntegrity(
                "GraphMatchExec hash join spill key does not match its recorded hash".into(),
            ));
        }
        Ok(())
    }

    fn visit_candidate(
        &mut self,
        probe: &Binding,
        build: &Binding,
    ) -> Result<AdmittedHashJoinCandidate> {
        runtime_checkpoint(self.runtime.context.task_context)?;
        let build_id = build.nodes.get(self.key).map(|node| node.id.0);
        if build_id.is_none() || probe_key(probe, self.import)?.map(|(id, _)| id) != build_id {
            return Ok(AdmittedHashJoinCandidate::rejected());
        }
        let skip_import_col =
            self.drop_import_column && probe.values.contains_key(&self.import.column);
        let probe_bytes = if skip_import_col {
            binding_memory_bytes_without_value_key(probe, &self.import.column)
        } else {
            binding_memory_bytes(probe)
        };
        let _lease = self
            .runtime
            .account
            .reserve(probe_bytes.saturating_add(binding_memory_bytes(build)))?;
        let mut row = if skip_import_col {
            clone_binding_without_value_key(probe, &self.import.column)
        } else {
            probe.clone()
        };
        row.nodes.extend_shared(&build.nodes);
        row.relationships.extend_shared(&build.relationships);
        for (name, value) in &build.values {
            row.values.insert(name.clone(), value.clone());
        }
        if !self.residual.is_empty() && !self.joined_holds(&row)? {
            return Ok(AdmittedHashJoinCandidate::rejected());
        }
        let control = self.append_owned(row)?;
        Ok(AdmittedHashJoinCandidate::matched(control))
    }

    fn visit_unmatched(&mut self, probe: &Binding) -> Result<AdmittedHashJoinControl> {
        if self.optional {
            self.pad(probe)
        } else {
            Ok(AdmittedHashJoinControl::Continue)
        }
    }

    fn requires_complete_probe_match(&self) -> bool {
        self.optional
    }
}

pub(super) struct GraphMatchHashJoinSpec<'a> {
    pub(super) program: &'a GraphMatchProgram,
    pub(super) join: &'a GraphMatchHashJoin,
    pub(super) input: &'a PhysicalPlan,
    pub(super) drop_import_column: bool,
}

/// Runs `spec.program` as a hash join on `spec.join.key` over `spec.input`.
pub(super) fn stream_graph_match_hash_join(
    spec: GraphMatchHashJoinSpec<'_>,
    source: &mut dyn BindingBatchSource,
    store: &dyn GraphExecutionRead,
    context: BatchExecutionContext<'_>,
    limit: ExecutionLimit,
    emit: &mut dyn FnMut(BindingBatch) -> Result<BatchControl>,
) -> Result<BatchControl> {
    let GraphMatchHashJoinSpec {
        program,
        join,
        input,
        drop_import_column,
    } = spec;
    let SplitProgram {
        build,
        all,
        residual,
        residual_placed,
        probe_conjuncts,
    } = split(program, join)?;
    validate_program(&build)?;
    let placed = PlacedPredicate::new(&build)?;
    let account = context.operator_account("GraphMatchExec state");
    let source_account = context.source_account_retaining("GraphMatchExec source", account.clone());
    let output_account = context.memory_ledger.account(
        QueryMemoryClass::PipelineBatch,
        "GraphMatchExec output",
        context.memory.batch_payload_bytes,
    );
    let mut output = AccountedBindingBatch::with_account(
        "GraphMatchExec",
        context.memory.batch_rows.get(),
        context.memory.batch_payload_bytes,
        output_account,
    );
    let build_prepared_predicate = build.predicate.as_ref().map(|predicate| {
        crate::expression::PreparedPredicate::with_memory_account(
            predicate,
            context.catalog,
            Some(&account),
        )
    });
    let runtime = MatchRuntime {
        endpoint_keys: None,
        program: &build,
        placed,
        prepared_predicate: build_prepared_predicate,
        resolved_labels: super::precompute_match_labels(context.catalog, &build, &account),
        variable_keys: RefCell::new(Vec::new()),
        deferred: Cell::new(false),
        store,
        context: context.into(),
        account: &account,
        source_account: &source_account,
        indexed: indexed_node::IndexedNodeStats::default(),
        scoring: false,
        candidate: None,
        memberships: membership::MembershipSets::default(),
    };
    let mut table = AdmittedHashJoin::new(
        OPERATOR,
        context.memory,
        context.memory_ledger,
        context.task_context,
    );
    let mut join_predicates = all.iter().chain(residual.iter().copied());
    let prepared_join_predicate = join_predicates.next().map(|first| {
        let mut prepared = crate::expression::PreparedPredicate::with_memory_account(
            first,
            context.catalog,
            Some(&account),
        );
        prepared.extend_predicates(join_predicates, context.catalog, Some(&account));
        prepared
    });
    let mut adapter = JoinAdapter {
        runtime: &runtime,
        prepared_join_predicate,
        key: &join.key,
        import: &program.imports[0],
        all,
        residual: &residual,
        residual_placed,
        probe_conjuncts,
        introduced: &program.introduced,
        optional: program.optional,
        drop_import_column,
        hash_state: RandomState::new(),
        output: &mut output,
        emit,
        emitted: 0,
        limit,
    };
    let mut empty = Binding::values(BTreeMap::new());
    let mut build_error = None;
    // The build's key ids: a probe key outside it matches nothing, and is
    // checked against the snapshot instead (see below). Bounded so a large
    // spilling build never retains an unspillable key set in memory (#2341).
    let max_key_set_bytes = (context.memory.blocking_operator_bytes.get() / 8).max(4096);
    let mut keys: Option<HashSet<u64>> = Some(HashSet::new());
    let mut keys_lease = account.reserve(0)?;
    runtime.visit(0, &mut empty, &mut BTreeSet::new(), &mut |row| {
        let Some(node) = row.nodes.get(&join.key) else {
            build_error = Some(invalid("a build match does not bind its key"));
            return Ok(ScanControl::Stop);
        };
        if let Some(key_set) = keys.as_mut() {
            let next_bytes = keys_lease.bytes().saturating_add(KEY_BYTES);
            if next_bytes > max_key_set_bytes
                || (key_set.insert(node.id.0) && keys_lease.grow(KEY_BYTES).is_err())
            {
                keys = None;
                keys_lease.reset();
            }
        }
        let hash = adapter.hash(node.id.0);
        table.push_build(AdmittedHashJoinRecord {
            hash,
            binding: row.clone(),
        })?;
        Ok(ScanControl::Continue)
    })?;
    if let Some(error) = build_error {
        return Err(error);
    }
    table.finish_build()?;
    // An in-memory build already indexes every build key by hash; drop the
    // duplicate `HashSet<u64>` and release its lease before probing (#2341).
    if !table.is_spilled() {
        keys = None;
        keys_lease.reset();
    }
    let fused_target = if !table.is_spilled()
        && !table.should_spill_in_memory()
        && !program.optional
        && probe_conjuncts == 0
        && program.imports[0].column == join.key
        && source.allows_fused_resident_node_scan()
        && !store.is_out_of_core()
        && store.supports_projected_node_scans()
        && !context
            .task_context
            .is_some_and(hawdb_core::RuntimeTaskContext::has_work_limit)
        && context.observer.seed_graph_scoring_input().is_none()
    {
        fused_hash_join_probe_target(
            input,
            &join.key,
            drop_import_column,
            context.catalog,
            store,
            context.memory.query_memory_bytes.get(),
        )
    } else {
        None
    };
    let source_control = if let Some((scan_plan, label_id)) = fused_target {
        if !std::ptr::eq(scan_plan, input) {
            context.observer.record_operator_start(input);
        }
        context.observer.record_operator_start(scan_plan);
        let scan_account = context
            .memory_ledger
            .account_static_with_budget_option(
                QueryMemoryClass::ExternalRead,
                "NodeProjectionScanExec",
                context.memory.query_memory_bytes,
                hawdb_core::ResourceBudgetOption::ExecutionMemoryConfigQueryMemoryBytes,
            )
            .with_retained_state(account.clone());
        let scan = store.scan_nodes_with_filter_pruning_admitted(
            context.catalog,
            label_id,
            None,
            &mut |bytes| admit_graph_read(&scan_account, context.task_context, bytes),
        )?;
        context.observer.record_scan_pruning_report(scan.report);
        let mut scanned_rows = 0usize;
        let mut control = BatchControl::Continue;
        for node in scan.nodes {
            runtime_checkpoint(context.task_context)?;
            scanned_rows = scanned_rows.saturating_add(1);
            let probe_id = node.as_ref().id.0;
            let hash = adapter.hash(probe_id);
            let probe_control = table.probe_in_memory_matches(hash, |build| {
                adapter.visit_candidate_key_only(probe_id, build)
            })?;
            if probe_control == AdmittedHashJoinControl::Stop {
                control = BatchControl::Stop;
                break;
            }
        }
        context
            .observer
            .record_borrowed_node_projection_rows(scanned_rows);
        context
            .observer
            .record_operator_output(scan_plan, scanned_rows);
        if !std::ptr::eq(scan_plan, input) {
            context.observer.record_operator_output(input, scanned_rows);
        }
        control
    } else {
        source.execute(input, ExecutionLimit::unlimited(), &mut |batch| {
            for mut probe in batch {
                runtime_checkpoint(context.task_context)?;
                for name in &program.introduced {
                    probe.nodes.discard(name);
                    probe.relationships.discard(name);
                    probe.values.remove(name);
                }
                let has_build_key = |id: u64| {
                    if let Some(set) = keys.as_ref() {
                        set.contains(&id)
                    } else if !table.is_spilled() {
                        table.contains_in_memory_match(adapter.hash(id), |build| {
                            build
                                .nodes
                                .get(&join.key)
                                .is_some_and(|node| node.id.0 == id)
                        })
                    } else {
                        false
                    }
                };
                let control = match probe_key(&probe, adapter.import)? {
                    Some((id, _)) if has_build_key(id) => {
                        if adapter.probe_rejected(&probe)? {
                            adapter.visit_unmatched(&probe)?
                        } else {
                            table.push_probe(
                                AdmittedHashJoinRecord {
                                    hash: adapter.hash(id),
                                    binding: probe,
                                },
                                &mut adapter,
                            )?
                        }
                    }
                    Some((id, from_column)) if keys.is_none() && table.is_spilled() => {
                        if from_column && !node_exists(store, &runtime, NodeId(id))? {
                            return Err(HawDBError::Execution(
                                "bound node disappeared during MATCH".to_string(),
                            ));
                        }
                        if adapter.probe_rejected(&probe)? {
                            adapter.visit_unmatched(&probe)?
                        } else {
                            table.push_probe(
                                AdmittedHashJoinRecord {
                                    hash: adapter.hash(id),
                                    binding: probe,
                                },
                                &mut adapter,
                            )?
                        }
                    }
                    Some((id, from_column)) => {
                        // The per-row program reads every imported node first and
                        // fails when the snapshot lacks it; the build read every
                        // node it holds, so only a key outside it needs the check.
                        if from_column && !node_exists(store, &runtime, NodeId(id))? {
                            return Err(HawDBError::Execution(
                                "bound node disappeared during MATCH".to_string(),
                            ));
                        }
                        adapter.visit_unmatched(&probe)?
                    }
                    None => adapter.visit_unmatched(&probe)?,
                };
                if control == AdmittedHashJoinControl::Stop {
                    return Ok(BatchControl::Stop);
                }
            }
            Ok(BatchControl::Continue)
        })?
    };
    let control = if source_control == BatchControl::Stop {
        BatchControl::Stop
    } else {
        match table.finish(&mut adapter)? {
            AdmittedHashJoinControl::Continue => BatchControl::Continue,
            AdmittedHashJoinControl::Stop => BatchControl::Stop,
        }
    };
    context
        .observer
        .record_blocking_memory_report(table.report());
    if adapter.output.emit(adapter.emit)? == BatchControl::Stop {
        return Ok(BatchControl::Stop);
    }
    Ok(control)
}

fn fused_hash_join_probe_target<'a>(
    input: &'a PhysicalPlan,
    key: &str,
    drop_import_column: bool,
    catalog: &hawdb_core::Catalog,
    store: &dyn GraphExecutionRead,
    scan_budget_bytes: usize,
) -> Option<(&'a PhysicalPlan, Option<hawdb_core::LabelId>)> {
    // Cypher `MATCH (f:Person) WITH f MATCH (f)-...` wraps the scan in a
    // single pass-through `ProjectExec { items: [f -> Variable("f")] }`.
    // Only unwrap it when `drop_import_column` is true; otherwise the unfused
    // path keeps the projected value column `values[key]` on every output row.
    let scan_plan = match input {
        PhysicalPlan::ProjectExec {
            items,
            input: inner,
        } if drop_import_column
            && items.len() == 1
            && items[0].name == key
            && matches!(
                &items[0].expression,
                hawdb_plan_cypher::ProjectionExpression::Variable { variable } if variable == key
            ) =>
        {
            inner.as_ref()
        }
        other => other,
    };
    let (variable, label) = match scan_plan {
        PhysicalPlan::SeqNodeScan { variable, label } => (variable.as_str(), label.as_str()),
        PhysicalPlan::NodeProjectionScanExec {
            variable,
            label,
            access: hawdb_plan_cypher::NodeProjectionAccess::LabelScan,
            predicate: None,
            items,
            ..
        } if items.is_empty() => (variable.as_str(), label.as_str()),
        _ => return None,
    };
    if variable != key {
        return None;
    }
    let label_id = crate::scan::exact_scan_label_id(catalog, label)?;
    if store
        .node_count_for_label(label_id)
        .saturating_mul(std::mem::size_of::<&NodeRecord>())
        > scan_budget_bytes
    {
        return None;
    }
    Some((scan_plan, label_id))
}

fn binding_memory_bytes_without_value_key(binding: &Binding, skip: &str) -> usize {
    crate::binding::binding_memory_bytes_with_parts(
        binding
            .values
            .iter()
            .filter_map(|(name, value)| (name.as_str() != skip).then_some((name.as_str(), value))),
        binding.nodes.iter(),
        binding.relationships.iter(),
    )
}

fn clone_binding_without_value_key(binding: &Binding, skip: &str) -> Binding {
    let values = if binding.values.len() == 1 {
        BTreeMap::new()
    } else {
        binding
            .values
            .iter()
            .filter(|(name, _)| name.as_str() != skip)
            .map(|(name, value)| (name.clone(), value.clone()))
            .collect()
    };
    Binding {
        values,
        nodes: binding.nodes.clone(),
        relationships: binding.relationships.clone(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sample_program(predicate: Option<Predicate>) -> GraphMatchProgram {
        GraphMatchProgram {
            imports: vec![GraphBindingImport {
                variable: "f".to_string(),
                column: "f".to_string(),
                kind: GraphEntityKind::Node,
            }],
            introduced: vec!["c".to_string()],
            projected_nodes: BTreeMap::new(),
            projected_relationships: BTreeMap::new(),
            steps: Vec::new(),
            predicate,
            predicate_steps: Vec::new(),
            edge_predicates: Vec::new(),
            id_set_conjuncts: Vec::new(),
            hash_join: None,
            optional: false,
            seeded_union: Vec::new(),
        }
    }

    #[test]
    fn split_borrows_predicates_and_preserves_residual_order_and_validation() {
        let p0 = Predicate::ConstantBool(true);
        let p1 = Predicate::ConstantBool(false);
        let p2 = Predicate::ConstantBool(true);
        let program = sample_program(Some(Predicate::And(vec![p0, p1, p2])));

        // Reordered residual conjuncts are borrowed in-place without cloning.
        let join = GraphMatchHashJoin {
            key: "f".to_string(),
            build_conjuncts: vec![0],
            residual_order: vec![2, 1],
            residual_placed: 2,
            probe_conjuncts: 0,
        };
        let split_out = split(&program, &join).expect("valid split");
        let conjuncts = program.predicate_conjuncts();
        assert!(std::ptr::eq(split_out.all, conjuncts));
        assert_eq!(split_out.residual.len(), 2);
        assert!(std::ptr::eq(split_out.residual[0], &conjuncts[2]));
        assert!(std::ptr::eq(split_out.residual[1], &conjuncts[1]));
        assert!(split_out.build.imports.is_empty());
        assert!(split_out.build.hash_join.is_none());
        assert!(split_out.build.id_set_conjuncts.is_empty());
        assert!(split_out.build.seeded_union.is_empty());
        assert!(!split_out.build.optional);
        assert_eq!(split_out.build.introduced, vec!["c", "f"]);
        assert!(matches!(
            split_out.build.predicate,
            Some(Predicate::ConstantBool(true))
        ));

        // Prefix == 2 wraps in `Predicate::And` and filters `predicate_steps`
        // / `edge_predicates` to the build prefix without cloning dropped tail.
        let mut stepped = program.clone();
        stepped.predicate = Some(Predicate::And(vec![
            Predicate::ConstantBool(true),
            Predicate::ConstantBool(true),
            Predicate::ConstantBool(false),
        ]));
        stepped.predicate_steps = vec![1, 2, 3];
        stepped.edge_predicates = vec![0, 2];
        stepped.optional = true;
        stepped.id_set_conjuncts = vec![1];
        let two_join = GraphMatchHashJoin {
            key: "f".to_string(),
            build_conjuncts: vec![0, 1],
            residual_order: vec![2],
            residual_placed: 1,
            probe_conjuncts: 0,
        };
        let two_split = split(&stepped, &two_join).expect("two build conjuncts");
        assert!(matches!(
            two_split.build.predicate,
            Some(Predicate::And(ref list)) if list.len() == 2
        ));
        assert_eq!(two_split.build.predicate_steps, vec![1, 2]);
        assert_eq!(two_split.build.edge_predicates, vec![0]);
        assert!(!two_split.build.optional);
        assert!(two_split.build.id_set_conjuncts.is_empty());

        // Prefix == 0 clears predicate, predicate_steps, and edge_predicates.
        let zero_join = GraphMatchHashJoin {
            key: "f".to_string(),
            build_conjuncts: Vec::new(),
            residual_order: vec![0, 1, 2],
            residual_placed: 3,
            probe_conjuncts: 0,
        };
        let zero_split = split(&stepped, &zero_join).expect("zero build conjuncts");
        assert!(zero_split.build.predicate.is_none());
        assert!(zero_split.build.predicate_steps.is_empty());
        assert!(zero_split.build.edge_predicates.is_empty());

        // Empty residual path (all conjuncts in build, or no predicates at all).
        let empty_program = sample_program(None);
        let empty_join = GraphMatchHashJoin {
            key: "f".to_string(),
            build_conjuncts: Vec::new(),
            residual_order: Vec::new(),
            residual_placed: 0,
            probe_conjuncts: 0,
        };
        let empty_split = split(&empty_program, &empty_join).expect("empty split");
        assert!(empty_split.all.is_empty());
        assert!(empty_split.residual.is_empty());

        // Duplicate index in residual_order must still fail closed.
        let bad_join = GraphMatchHashJoin {
            key: "f".to_string(),
            build_conjuncts: vec![0],
            residual_order: vec![1, 1],
            residual_placed: 2,
            probe_conjuncts: 0,
        };
        let err = split(&program, &bad_join).expect_err("duplicate residual index must fail");
        assert!(err
            .to_string()
            .contains("residual conjuncts must follow the per-row order"));
    }
}
