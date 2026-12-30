// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

//! Full-node scan ownership. Source permits stay with buffered bindings,
//! including the consumer callback; preflight may flush before owning a row.

use super::*;
use crate::store::admit_graph_read;
use crate::QueryMemoryLease;
use hawdb_storage_contracts::read_view::{
    AdmittedVec, ControlledGraphReadAllocator, GraphReadAdmission, GraphReadAllocation,
};
use std::cell::RefCell;

/// Reserve access-key clones before constructing an owned index descriptor.
pub(crate) fn admit_access_copy<'a>(
    account: &QueryMemoryAccount,
    task_context: Option<&RuntimeTaskContext>,
    properties: impl Iterator<Item = &'a str>,
    values: impl Iterator<Item = &'a Value>,
) -> Result<Box<dyn GraphReadAllocation>> {
    let bytes = properties
        .fold(3 * std::mem::size_of::<usize>(), |total, key| {
            total
                .saturating_add(key.len())
                .saturating_add(std::mem::size_of::<String>())
        })
        .saturating_add(values.fold(0usize, |total, value| {
            total.saturating_add(crate::binding::value_memory_bytes(value))
        }));
    admit_graph_read(account, task_context, bytes)
}

// Cover the outer binding map and row slot in addition to storage's node
// allocation. The source reservation survives the output batch's callback.
fn binding_overhead(variable: &str) -> usize {
    1024usize
        .saturating_add(std::mem::size_of::<Binding>().saturating_mul(2))
        .saturating_add(variable.len())
}

pub(super) fn allocation_vector(
    context: NodeScanContext<'_>,
) -> Result<AdmittedVec<Box<dyn GraphReadAllocation>>> {
    let mut allocate =
        |bytes| admit_graph_read(context.memory_account, context.task_context, bytes);
    AdmittedVec::new(&GraphReadAdmission::new(&mut allocate))
}

struct ScanVisit {
    control: ScanControl,
    fallback_label: Option<Option<LabelId>>,
}

fn resident_shared_pruned_scan<'a>(
    spec: NodeScanSpec<'_>,
    context: NodeScanContext<'a>,
) -> Result<Option<crate::store::SharedPrunedNodeScan<'a>>> {
    let exact_label = exact_scan_label_id(context.catalog, spec.label);
    if !context
        .task_context
        .is_some_and(RuntimeTaskContext::has_work_limit)
        && !context.store.is_out_of_core()
        && let Some(label_id) = exact_label
        && context
            .store
            .node_count_for_label(label_id)
            .saturating_mul(std::mem::size_of::<&NodeRecord>())
            <= context.memory_account.budget_bytes().get()
    {
        return context.shared_pruned_scan(label_id, spec.property_filter);
    }
    Ok(None)
}

fn resident_pruned_scan<'a>(
    spec: NodeScanSpec<'_>,
    context: NodeScanContext<'a>,
) -> Result<Option<crate::store::PrunedNodeScan<'a>>> {
    let exact_label = exact_scan_label_id(context.catalog, spec.label);
    if !context
        .task_context
        .is_some_and(RuntimeTaskContext::has_work_limit)
        && !context.store.is_out_of_core()
        && let Some(label_id) = exact_label
        && context
            .store
            .node_count_for_label(label_id)
            .saturating_mul(std::mem::size_of::<&NodeRecord>())
            <= context.memory_account.budget_bytes().get()
    {
        return Ok(Some(context.pruned_scan(label_id, spec.property_filter)?));
    }
    Ok(None)
}

fn visit_full_nodes(
    spec: NodeScanSpec<'_>,
    context: NodeScanContext<'_>,
    observer: &dyn ExecutionObserver,
    admit: &mut ControlledGraphReadAllocator<'_>,
    consume: &mut dyn FnMut(NodeRecord, Box<dyn GraphReadAllocation>) -> Result<ScanControl>,
) -> Result<ScanVisit> {
    if let Some(scan) = resident_pruned_scan(spec, context)? {
        observer.record_scan_pruning_report(scan.report.clone());
        for node in scan.nodes {
            runtime_checkpoint(context.task_context)?;
            let Some(allocation) = admit.reserve(hawdb_core::ids::node_allocation_bytes(&node))?
            else {
                return Ok(ScanVisit {
                    control: ScanControl::Stop,
                    fallback_label: None,
                });
            };
            if consume(node.into_owned(), allocation)? == ScanControl::Stop {
                return Ok(ScanVisit {
                    control: ScanControl::Stop,
                    fallback_label: None,
                });
            }
        }
        return Ok(ScanVisit {
            control: ScanControl::Continue,
            fallback_label: None,
        });
    }
    let label_id = exact_scan_label_id(context.catalog, spec.label).flatten();
    let control = context
        .store
        .visit_nodes_with_allocation(label_id, admit, &mut |input| {
            let (node, allocation) = input.into_parts();
            consume(node, allocation)
        })?;
    Ok(ScanVisit {
        control,
        fallback_label: Some(label_id),
    })
}

fn matches_scan(
    spec: NodeScanSpec<'_>,
    label_ids: Option<&[hawdb_core::LabelId]>,
    node: &NodeRecord,
) -> bool {
    node_matches_label_pattern(node, label_ids)
        && spec
            .property_filter
            .is_none_or(|filter| node_matches_property_filter(node, filter))
}

fn record_fallback(
    visit: &ScanVisit,
    context: NodeScanContext<'_>,
    observer: &dyn ExecutionObserver,
    emitted: usize,
) {
    if let Some(label_id) = visit.fallback_label {
        let candidate_count = context.store.node_count_for_label(label_id);
        observer.record_scan_pruning_report(ScanPruningReport {
            target_kind: ScanPruningTargetKind::Node,
            label_id,
            rel_type_id: None,
            strategy: ScanPruningStrategy::FullLabelScan,
            pruned: false,
            exact_empty: candidate_count == 0,
            candidate_count_before_pruning: candidate_count,
            pruned_candidate_count: 0,
            candidate_count_before_filter: candidate_count,
            output_count: emitted,
            filtered_out_count: candidate_count.saturating_sub(emitted),
        });
    }
}

struct OwnedNodeBatch<'plan, 'context, 'consumer> {
    spec: NodeScanSpec<'plan>,
    variable_key: std::sync::Arc<str>,
    label_ids: Option<Vec<hawdb_core::LabelId>>,
    context: NodeScanContext<'context>,
    predicate: &'consumer mut dyn FnMut(&Binding) -> Result<bool>,
    emit: &'consumer mut dyn FnMut(BindingBatch) -> Result<BatchControl>,
    batch: AccountedBindingBatch,
    // Resident fast path tracks all in-flight rows in one stack-owned lease
    // released only after `flush()` returns from `emit`. Out-of-core and
    // work-limit paths lazily allocate boxed storage permits below.
    batch_lease: Option<QueryMemoryLease>,
    allocations: Option<AdmittedVec<Box<dyn GraphReadAllocation>>>,
    // Source permits of rows not yet released by a flush. They duplicate the
    // batch's own row charge, so both share one batch payload allowance.
    held_permit_bytes: usize,
    emitted: usize,
    stopped: bool,
}

impl OwnedNodeBatch<'_, '_, '_> {
    fn flush(&mut self) -> Result<()> {
        let result = self.batch.emit(self.emit);
        // The consumer has finished using this batch's nodes. Capacity of the
        // fallback permit vector remains owned and admitted after clearing its
        // entries, and the single resident lease is reset back to 0 bytes.
        if let Some(allocations) = self.allocations.as_mut() {
            allocations.clear();
        }
        if let Some(lease) = self.batch_lease.as_mut() {
            lease.reset();
        }
        self.held_permit_bytes = 0;
        self.stopped |= result? == BatchControl::Stop;
        Ok(())
    }

    fn shrink_lease(&mut self, bytes: usize) {
        if bytes == 0 {
            return;
        }
        if let Some(lease) = self.batch_lease.as_mut() {
            lease.shrink(bytes);
        }
    }

    fn admit_lease(&mut self, node_bytes: usize) -> Result<Option<usize>> {
        runtime_checkpoint(self.context.task_context)?;
        if node_bytes == 0 {
            return Ok((!self.stopped).then_some(0));
        }
        let bytes = node_bytes.saturating_add(binding_overhead(self.spec.variable));
        if !self.stopped
            && (!self.context.memory_account.can_reserve(bytes)
                || self
                    .batch
                    .would_exceed_payload(bytes.saturating_add(self.held_permit_bytes)))
        {
            self.flush()?;
        }
        if self.stopped {
            return Ok(None);
        }
        match self.batch_lease.as_mut() {
            Some(lease) => lease.grow(bytes)?,
            None => {
                self.batch_lease = Some(self.context.memory_account.reserve(bytes)?);
            }
        }
        Ok(Some(bytes))
    }

    fn push_leased(&mut self, node: NodeRecord, permit_bytes: usize) -> Result<ScanControl> {
        let binding = node_binding_shared(&self.variable_key, node);
        self.push_leased_binding(binding, permit_bytes)
    }

    fn push_leased_shared(
        &mut self,
        node: hawdb_core::ids::SharedNodeRecord,
        permit_bytes: usize,
    ) -> Result<ScanControl> {
        let binding = node_binding_resident(&self.variable_key, node);
        self.push_leased_binding(binding, permit_bytes)
    }

    fn push_leased_binding(
        &mut self,
        binding: Binding,
        permit_bytes: usize,
    ) -> Result<ScanControl> {
        if let Err(error) = runtime_checkpoint(self.context.task_context) {
            self.shrink_lease(permit_bytes);
            return Err(error);
        }
        let Some(node) = binding.nodes.get(self.spec.variable) else {
            self.shrink_lease(permit_bytes);
            return Ok(ScanControl::Continue);
        };
        if !matches_scan(self.spec, self.label_ids.as_deref(), node) {
            self.shrink_lease(permit_bytes);
            return Ok(ScanControl::Continue);
        }
        match (self.predicate)(&binding) {
            Ok(true) => {}
            Ok(false) => {
                self.shrink_lease(permit_bytes);
                return Ok(ScanControl::Continue);
            }
            Err(error) => {
                self.shrink_lease(permit_bytes);
                return Err(error);
            }
        }
        if let Err(error) = self.batch.check_row_size(binding_memory_bytes(&binding)) {
            self.shrink_lease(permit_bytes);
            return Err(error);
        }
        self.held_permit_bytes = self.held_permit_bytes.saturating_add(permit_bytes);
        match self.batch.push(binding, self.emit) {
            Ok(BatchControl::Stop) => {
                self.stopped = true;
                return Ok(ScanControl::Stop);
            }
            Ok(BatchControl::Continue) => {}
            Err(error) => {
                self.held_permit_bytes =
                    self.batch_lease.as_ref().map_or(0, QueryMemoryLease::bytes);
                return Err(error);
            }
        }
        self.emitted = self.emitted.saturating_add(1);
        if self.batch.is_full() {
            self.flush()?;
        }
        self.stopped |= self.context.execution_limit.is_reached(self.emitted);
        Ok(if self.stopped {
            ScanControl::Stop
        } else {
            ScanControl::Continue
        })
    }

    fn admit(&mut self, node_bytes: usize) -> Result<Option<Box<dyn GraphReadAllocation>>> {
        runtime_checkpoint(self.context.task_context)?;
        if node_bytes == 0 {
            return if self.stopped {
                Ok(None)
            } else {
                admit_graph_read(self.context.memory_account, self.context.task_context, 0)
                    .map(Some)
            };
        }
        let bytes = node_bytes.saturating_add(binding_overhead(self.spec.variable));
        if !self.stopped
            && (!self.context.memory_account.can_reserve(bytes)
                || self
                    .batch
                    .would_exceed_payload(bytes.saturating_add(self.held_permit_bytes)))
        {
            self.flush()?;
        }
        if self.stopped {
            return Ok(None);
        }
        admit_graph_read(
            self.context.memory_account,
            self.context.task_context,
            bytes,
        )
        .map(Some)
    }

    fn push(
        &mut self,
        node: NodeRecord,
        allocation: Box<dyn GraphReadAllocation>,
    ) -> Result<ScanControl> {
        runtime_checkpoint(self.context.task_context)?;
        if !matches_scan(self.spec, self.label_ids.as_deref(), &node) {
            return Ok(ScanControl::Continue);
        }
        let binding = node_binding_shared(&self.variable_key, node);
        if !(self.predicate)(&binding)? {
            return Ok(ScanControl::Continue);
        }
        self.batch.check_row_size(binding_memory_bytes(&binding))?;
        let permit_bytes = allocation.bytes();
        if self.allocations.is_none() {
            self.allocations = Some(allocation_vector(self.context)?);
        }
        self.allocations
            .as_mut()
            .expect("initialized fallback permit vector")
            .try_push(allocation)?;
        self.held_permit_bytes = self.held_permit_bytes.saturating_add(permit_bytes);
        if self.batch.push(binding, self.emit)? == BatchControl::Stop {
            self.stopped = true;
            return Ok(ScanControl::Stop);
        }
        self.emitted = self.emitted.saturating_add(1);
        if self.batch.is_full() {
            self.flush()?;
        }
        self.stopped |= self.context.execution_limit.is_reached(self.emitted);
        Ok(if self.stopped {
            ScanControl::Stop
        } else {
            ScanControl::Continue
        })
    }
}

pub(super) fn stream(
    spec: NodeScanSpec<'_>,
    context: NodeScanContext<'_>,
    predicate: &mut dyn FnMut(&Binding) -> Result<bool>,
    observer: &dyn ExecutionObserver,
    emit: &mut dyn FnMut(BindingBatch) -> Result<BatchControl>,
) -> Result<BatchControl> {
    let source_account = context.source_account();
    let context = NodeScanContext {
        memory_account: &source_account,
        ..context
    };
    let label_ids = label_ids_for_pattern(context.catalog, spec.label);
    if let Some(scan) = resident_shared_pruned_scan(spec, context)? {
        observer.record_scan_pruning_report(scan.report.clone());
        let mut state = OwnedNodeBatch {
            spec,
            variable_key: std::sync::Arc::from(spec.variable),
            label_ids,
            context,
            predicate,
            emit,
            batch: context.output_batch("NodeScanExec"),
            batch_lease: None,
            allocations: None,
            held_permit_bytes: 0,
            emitted: 0,
            stopped: false,
        };
        let mut control = ScanControl::Continue;
        for node in scan.nodes {
            runtime_checkpoint(context.task_context)?;
            let Some(permit_bytes) =
                state.admit_lease(hawdb_core::ids::node_allocation_bytes(node.as_record()))?
            else {
                control = ScanControl::Stop;
                break;
            };
            if state.push_leased_shared(node, permit_bytes)? == ScanControl::Stop {
                control = ScanControl::Stop;
                break;
            }
        }
        state.flush()?;
        return Ok(if state.stopped || control == ScanControl::Stop {
            BatchControl::Stop
        } else {
            BatchControl::Continue
        });
    }
    if let Some(scan) = resident_pruned_scan(spec, context)? {
        observer.record_scan_pruning_report(scan.report.clone());
        let mut state = OwnedNodeBatch {
            spec,
            variable_key: std::sync::Arc::from(spec.variable),
            label_ids,
            context,
            predicate,
            emit,
            batch: context.output_batch("NodeScanExec"),
            batch_lease: None,
            allocations: None,
            held_permit_bytes: 0,
            emitted: 0,
            stopped: false,
        };
        let mut control = ScanControl::Continue;
        for node in scan.nodes {
            runtime_checkpoint(context.task_context)?;
            let Some(permit_bytes) =
                state.admit_lease(hawdb_core::ids::node_allocation_bytes(&node))?
            else {
                control = ScanControl::Stop;
                break;
            };
            if state.push_leased(node.into_owned(), permit_bytes)? == ScanControl::Stop {
                control = ScanControl::Stop;
                break;
            }
        }
        state.flush()?;
        return Ok(if state.stopped || control == ScanControl::Stop {
            BatchControl::Stop
        } else {
            BatchControl::Continue
        });
    }
    let fallback_label = exact_scan_label_id(context.catalog, spec.label).flatten();
    let state = RefCell::new(OwnedNodeBatch {
        spec,
        variable_key: std::sync::Arc::from(spec.variable),
        label_ids,
        context,
        predicate,
        emit,
        batch: context.output_batch("NodeScanExec"),
        batch_lease: None,
        allocations: None,
        held_permit_bytes: 0,
        emitted: 0,
        stopped: false,
    });
    let control = context.store.visit_nodes_with_allocation(
        fallback_label,
        &mut ControlledGraphReadAllocator::new(
            &mut |bytes| state.borrow_mut().admit(bytes),
            context.task_context,
        ),
        &mut |input| {
            let (node, allocation) = input.into_parts();
            state.borrow_mut().push(node, allocation)
        },
    )?;
    let visit = ScanVisit {
        control,
        fallback_label: Some(fallback_label),
    };
    let mut state = state.into_inner();
    record_fallback(&visit, context, observer, state.emitted);
    state.flush()?;
    Ok(if state.stopped || visit.control == ScanControl::Stop {
        BatchControl::Stop
    } else {
        BatchControl::Continue
    })
}

pub(super) fn materialize(
    spec: NodeScanSpec<'_>,
    context: NodeScanContext<'_>,
    predicate: &mut dyn FnMut(&Binding) -> Result<bool>,
    observer: &dyn ExecutionObserver,
) -> Result<Vec<Binding>> {
    let source_account = context.source_account();
    let context = NodeScanContext {
        memory_account: &source_account,
        ..context
    };
    let mut output = Vec::new();
    let mut allocations = allocation_vector(context)?;
    let label_ids = label_ids_for_pattern(context.catalog, spec.label);
    let variable_key: std::sync::Arc<str> = std::sync::Arc::from(spec.variable);
    // The source permits account for the actual retained nodes, binding maps
    // and row slots. The logical operator limit still bounds the returned set.
    let mut tracker = OperatorMemoryTracker::new(context.memory_account.budget_bytes());
    let visit = visit_full_nodes(
        spec,
        context,
        observer,
        &mut ControlledGraphReadAllocator::new(
            &mut |bytes| {
                admit_graph_read(
                    context.memory_account,
                    context.task_context,
                    bytes.saturating_add(binding_overhead(spec.variable)),
                )
                .map(Some)
            },
            context.task_context,
        ),
        &mut |node, allocation| {
            runtime_checkpoint(context.task_context)?;
            if !matches_scan(spec, label_ids.as_deref(), &node) {
                return Ok(ScanControl::Continue);
            }
            let binding = node_binding_shared(&variable_key, node);
            if !predicate(&binding)? {
                return Ok(ScanControl::Continue);
            }
            allocations.try_push(allocation)?;
            push_bounded_operator_binding("NodeScanExec", &mut output, binding, &mut tracker)?;
            Ok(if context.execution_limit.is_reached(output.len()) {
                ScanControl::Stop
            } else {
                ScanControl::Continue
            })
        },
    )?;
    record_fallback(&visit, context, observer, output.len());
    Ok(output)
}

/// Use the same before-ownership batch boundary for every full-node access path.
pub(super) fn stream_visited(
    spec: NodeScanSpec<'_>,
    context: NodeScanContext<'_>,
    predicate: &mut dyn FnMut(&Binding) -> Result<bool>,
    emit: &mut dyn FnMut(BindingBatch) -> Result<BatchControl>,
    visit: impl FnOnce(
        &mut ControlledGraphReadAllocator<'_>,
        &mut dyn FnMut(
            hawdb_storage_contracts::read_view::AdmittedNodeRecord,
        ) -> Result<ScanControl>,
    ) -> Result<ScanControl>,
) -> Result<BatchControl> {
    let source_account = context.source_account();
    let context = NodeScanContext {
        memory_account: &source_account,
        ..context
    };
    let label_ids = label_ids_for_pattern(context.catalog, spec.label);
    let state = RefCell::new(OwnedNodeBatch {
        spec,
        variable_key: std::sync::Arc::from(spec.variable),
        context,
        label_ids,
        predicate,
        emit,
        batch: context.output_batch("IndexNodeScanExec"),
        batch_lease: None,
        allocations: None,
        held_permit_bytes: 0,
        emitted: 0,
        stopped: false,
    });
    let control = visit(
        &mut ControlledGraphReadAllocator::new(
            &mut |bytes| state.borrow_mut().admit(bytes),
            context.task_context,
        ),
        &mut |input| {
            let (node, allocation) = input.into_parts();
            state.borrow_mut().push(node, allocation)
        },
    )?;
    let mut state = state.into_inner();
    state.flush()?;
    Ok(if state.stopped || control == ScanControl::Stop {
        BatchControl::Stop
    } else {
        BatchControl::Continue
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::batch::tests::store::ReadFixture;
    use crate::expression::binding_property;
    use crate::observer::NoopExecutionObserver;
    use crate::{QueryMemoryClass, QueryMemoryLedger};

    fn nz(bytes: usize) -> NonZeroUsize {
        NonZeroUsize::new(bytes).unwrap()
    }

    fn fixture(count: usize, payload_len: usize) -> (Catalog, ReadFixture) {
        let mut catalog = Catalog::default();
        let label = catalog.get_or_create_label("Person");
        let nodes = (0..count)
            .map(|id| NodeRecord {
                id: NodeId(id as u64),
                labels: [label].into_iter().collect(),
                properties: BTreeMap::from([
                    ("id".into(), Value::Int(id as i64)),
                    ("body".into(), Value::String("x".repeat(payload_len))),
                ]),
            })
            .collect();
        (
            catalog,
            ReadFixture {
                nodes,
                ..Default::default()
            },
        )
    }

    #[test]
    fn resident_batch_lease_holds_permits_until_flush_shrinks_filtered_and_falls_back() {
        let (catalog, store) = fixture(6, 64);
        let spec = NodeScanSpec {
            variable: "p",
            label: "Person",
            property_filter: None,
        };
        let row_permit = hawdb_core::ids::node_allocation_bytes(&store.nodes[0])
            .saturating_add(binding_overhead("p"));

        // 1. Alternating predicate shrinks rejected rows immediately, while
        // accepted rows' permits stay held in the single lease across `emit`
        // and return to 0 after `stream` flushes.
        let ledger = QueryMemoryLedger::new(nz(1 << 20));
        let source = ledger.account(QueryMemoryClass::ExternalRead, "scan", nz(1 << 20));
        let batch_acct = ledger.account(QueryMemoryClass::PipelineBatch, "batch", nz(1 << 20));
        let context = NodeScanContext {
            catalog: &catalog,
            store: &store,
            execution_limit: ExecutionLimit::unlimited(),
            memory_budget: nz(1 << 20),
            memory_account: &source,
            batch_memory_budget: nz(1 << 20),
            batch_memory_account: &batch_acct,
            batch_rows: 16,
            task_context: None,
        };
        let mut seen_ids = Vec::new();
        let mut used_in_emit = 0usize;
        let control = stream(
            spec,
            context,
            &mut |binding| {
                let id = match binding_property(binding, "p", "id") {
                    Some(Value::Int(id)) => *id,
                    other => panic!("unexpected id: {other:?}"),
                };
                Ok(id % 2 == 0)
            },
            &NoopExecutionObserver,
            &mut |batch| {
                used_in_emit = ledger.snapshot().used_bytes;
                for binding in batch {
                    if let Some(Value::Int(id)) = binding_property(&binding, "p", "id") {
                        seen_ids.push(*id);
                    }
                }
                Ok(BatchControl::Continue)
            },
        )
        .unwrap();
        assert_eq!(control, BatchControl::Continue);
        assert_eq!(seen_ids, vec![0, 2, 4]);
        // Only the 3 accepted rows remain charged (rejected rows shrunk before emit),
        // and all 3 stay live during `emit`.
        let expected_permits = row_permit * 3;
        assert!(used_in_emit >= expected_permits);
        assert!(used_in_emit < expected_permits + row_permit);
        assert_eq!(ledger.snapshot().used_bytes, 0);

        // 2. Budget smaller than a single row refuses cleanly and leaves ledger at 0.
        let tiny_ledger = QueryMemoryLedger::new(nz(row_permit - 1));
        let tiny_source =
            tiny_ledger.account(QueryMemoryClass::ExternalRead, "scan", nz(row_permit - 1));
        let tiny_batch =
            tiny_ledger.account(QueryMemoryClass::PipelineBatch, "batch", nz(row_permit - 1));
        let tiny_context = NodeScanContext {
            memory_budget: nz(row_permit - 1),
            memory_account: &tiny_source,
            batch_memory_budget: nz(row_permit - 1),
            batch_memory_account: &tiny_batch,
            ..context
        };
        assert!(stream(
            spec,
            tiny_context,
            &mut |_| Ok(true),
            &NoopExecutionObserver,
            &mut |_| Ok(BatchControl::Continue),
        )
        .is_err());
        assert_eq!(tiny_ledger.snapshot().used_bytes, 0);

        // 3. Predicate error shrinks the pending row's lease and leaves ledger at 0.
        let err_ledger = QueryMemoryLedger::new(nz(1 << 20));
        let err_source = err_ledger.account(QueryMemoryClass::ExternalRead, "scan", nz(1 << 20));
        let err_batch = err_ledger.account(QueryMemoryClass::PipelineBatch, "batch", nz(1 << 20));
        let err_context = NodeScanContext {
            memory_budget: nz(1 << 20),
            memory_account: &err_source,
            batch_memory_budget: nz(1 << 20),
            batch_memory_account: &err_batch,
            ..context
        };
        assert!(stream(
            spec,
            err_context,
            &mut |binding| {
                if matches!(binding_property(binding, "p", "id"), Some(Value::Int(2))) {
                    return Err(HawDBError::Execution("predicate boom".into()));
                }
                Ok(true)
            },
            &NoopExecutionObserver,
            &mut |_| Ok(BatchControl::Continue),
        )
        .is_err());
        assert_eq!(err_ledger.snapshot().used_bytes, 0);

        // 4. Work-limit task context exercises the boxed fallback path and releases cleanly.
        let fallback_task = hawdb_core::RuntimeTaskContext::default().with_work_limit(1_000);
        let fb_ledger = QueryMemoryLedger::new(nz(1 << 20));
        let fb_source = fb_ledger.account(QueryMemoryClass::ExternalRead, "scan", nz(1 << 20));
        let fb_batch = fb_ledger.account(QueryMemoryClass::PipelineBatch, "batch", nz(1 << 20));
        let fb_context = NodeScanContext {
            memory_budget: nz(1 << 20),
            memory_account: &fb_source,
            batch_memory_budget: nz(1 << 20),
            batch_memory_account: &fb_batch,
            task_context: Some(&fallback_task),
            ..context
        };
        let mut fb_ids = Vec::new();
        stream(
            spec,
            fb_context,
            &mut |_| Ok(true),
            &NoopExecutionObserver,
            &mut |batch| {
                for binding in batch {
                    if let Some(Value::Int(id)) = binding_property(&binding, "p", "id") {
                        fb_ids.push(*id);
                    }
                }
                Ok(BatchControl::Continue)
            },
        )
        .unwrap();
        assert_eq!(fb_ids, vec![0, 1, 2, 3, 4, 5]);
        assert_eq!(fb_ledger.snapshot().used_bytes, 0);

        // 5. Tight budget fitting one row plus batch payload forces flush before grow.
        let tight_cap = row_permit * 3;
        let tight_ledger = QueryMemoryLedger::new(nz(tight_cap));
        let tight_source =
            tight_ledger.account(QueryMemoryClass::ExternalRead, "scan", nz(tight_cap));
        let tight_batch =
            tight_ledger.account(QueryMemoryClass::PipelineBatch, "batch", nz(tight_cap));
        let tight_context = NodeScanContext {
            memory_budget: nz(tight_cap),
            memory_account: &tight_source,
            batch_memory_budget: nz(tight_cap),
            batch_memory_account: &tight_batch,
            batch_rows: 16,
            ..context
        };
        let mut flushes = 0usize;
        let mut tight_ids = Vec::new();
        stream(
            spec,
            tight_context,
            &mut |_| Ok(true),
            &NoopExecutionObserver,
            &mut |batch| {
                flushes += 1;
                for binding in batch {
                    if let Some(Value::Int(id)) = binding_property(&binding, "p", "id") {
                        tight_ids.push(*id);
                    }
                }
                Ok(BatchControl::Continue)
            },
        )
        .unwrap();
        assert_eq!(tight_ids, vec![0, 1, 2, 3, 4, 5]);
        assert!(flushes > 1);
        assert_eq!(tight_ledger.snapshot().used_bytes, 0);
    }
}
