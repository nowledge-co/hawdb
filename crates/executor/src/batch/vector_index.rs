// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

//! Shared eligible-domain collection and canonical hydration for explicit
//! vector modes. Upstream limits remain inside the eligible input boundary.

use super::*;
use crate::expression::{
    evaluate_predicate_with_prepared_context, PredicateEvaluationContext, PreparedPredicate,
};
use crate::{ExternalReadResourceContract, ExternalReadResultBudget, VectorIndexExecutionRequest};
use hawdb_storage_contracts::read_view::{
    AdmittedNodeRead, AdmittedVec, GraphReadAdmission, GraphReadAllocation,
};
use std::sync::Arc;

const HEX_DIGITS: &[u8; 16] = b"0123456789abcdef";

#[inline]
fn format_node_identity(node_id: u64) -> [u8; 18] {
    let mut buf = *b"n:0000000000000000";
    let mut value = node_id;
    let mut i = 17;
    while i >= 2 {
        buf[i] = HEX_DIGITS[(value & 0x0f) as usize];
        value >>= 4;
        i -= 1;
    }
    buf
}

pub(super) fn stream(
    plan: &PhysicalPlan,
    scan: &hawdb_plan_cypher::VectorIndexScan<PhysicalPlan>,
    context: BatchReadContext<'_>,
    execution_limit: ExecutionLimit,
    emit: &mut dyn FnMut(BindingBatch) -> Result<BatchControl>,
) -> Result<BatchControl> {
    runtime_checkpoint(context.task_context)?;
    let Some(Value::Vector(embedding)) = context.parameters.get(&scan.embedding_parameter) else {
        return Err(HawDBError::Semantic(
            "vector index requires a typed vector parameter".into(),
        ));
    };
    let resources = ExternalReadResourceContract {
        priority: 0,
        max_parallelism: NonZeroUsize::MIN,
        max_working_memory_bytes: context.memory.blocking_operator_bytes,
        result: ExternalReadResultBudget {
            max_rows: scan.top_k,
            max_memory_bytes: context.memory.blocking_operator_bytes,
        },
        task_context: context.task_context,
    };
    let eligibility_account = context.memory_ledger.account(
        QueryMemoryClass::BlockingState,
        "VectorIndexScan eligibility",
        context.memory.blocking_operator_bytes,
    );
    let definition_memory;
    let definition = if scan.mode.requires_eligible_domain() {
        definition_memory = Some(
            eligibility_account
                .reserve(hawdb_core::vector_index::MAX_VECTOR_INDEX_DESCRIPTOR_BYTES)?,
        );
        Some(context.external.vector_index_definition(&scan.index)?)
    } else {
        definition_memory = None;
        None
    };
    let scan_var_key: Arc<str> = Arc::from(scan.variable.as_str());
    let mut eligible = definition
        .as_ref()
        .map(|(definition, identity)| {
            crate::vector_eligibility::VectorEligibleDomain::new(
                definition,
                *identity,
                embedding.as_ref(),
                scan.mode,
                scan.max_work,
                &eligibility_account,
                context.task_context,
            )
        })
        .transpose()?;
    if let (Some(domain), Some((definition, _))) = (&mut eligible, &definition) {
        let hawdb_core::VectorIndexTarget::NodeProperty {
            table, property, ..
        } = definition.target()
        else {
            return Err(HawDBError::Semantic(
                "Cypher eligibility requires a node-property index".into(),
            ));
        };
        let label = context.catalog.label_id(table).ok_or_else(|| {
            HawDBError::StorageIntegrity(
                "vector index label is absent from the canonical catalog".into(),
            )
        })?;
        let variable = scan
            .eligible_variable
            .as_ref()
            .ok_or_else(|| HawDBError::Semantic("missing eligible node variable".into()))?;
        let input = scan
            .input
            .as_deref()
            .ok_or_else(|| HawDBError::Semantic("missing vector eligible input plan".into()))?;
        validate_eligible_input(input)?;
        let same_variable = variable == &scan.variable;
        let prepared_eligibility_predicate = scan.node_visibility_predicate.as_ref().map(|pred| {
            PreparedPredicate::with_memory_account(
                pred,
                context.catalog,
                Some(&eligibility_account),
            )
        });
        let eligible_task = domain.task().clone();
        let eligible_context = BatchReadContext {
            task_context: Some(&eligible_task),
            ..context
        };
        let collected = execute_prepared_binding_batches(
            BatchPlanRef::descendant(input),
            eligible_context,
            ExecutionLimit::unlimited(),
            &mut |batch| {
                for mut binding in batch {
                    domain.observe_input()?;
                    // OPTIONAL MATCH nulls contribute input work but no vector identity.
                    let Some(initial) = binding.nodes.get(variable) else {
                        continue;
                    };
                    if !initial.labels.contains(&label) {
                        continue;
                    }
                    if !same_variable {
                        // Move out via `remove` + `insert_inline_shared` instead of
                        // `take_shared_record` + `insert_shared_record`: aliasing a
                        // `OneInline` slot under a different key in `insert_shared_record`
                        // clones the entire `NodeRecord` into a fresh `Arc<T>`.
                        let Some(node) = binding.nodes.remove(variable) else {
                            continue;
                        };
                        binding.nodes.insert_inline_shared(&scan_var_key, node);
                    }
                    if let Some(predicate) = &scan.node_visibility_predicate
                        && !evaluate_predicate_with_prepared_context(
                            predicate,
                            &binding,
                            &PredicateEvaluationContext {
                                catalog: context.catalog,
                                store: context.store,
                                observer: context.observer,
                                adjacency_memory: crate::store::AdjacencyReadMemory {
                                    budget_bytes: context.memory.query_memory_bytes.get(),
                                    account: Some(&eligibility_account),
                                },
                                task_context: Some(&eligible_task),
                                prepared: prepared_eligibility_predicate.as_ref(),
                            },
                        )?
                    {
                        continue;
                    }
                    let node = &binding.nodes[&scan.variable];
                    match node.properties.get(property) {
                        None | Some(Value::Null) => {}
                        Some(Value::Vector(vector)) => {
                            // Cover the temporary formatted identity until insert
                            // has admitted and copied its own retained key.
                            let _identity_memory = eligibility_account.reserve(64)?;
                            let identity_buf = format_node_identity(node.id.0);
                            let identity = std::str::from_utf8(&identity_buf).map_err(|_| {
                                HawDBError::StorageIntegrity(
                                    "formatted vector node identity is not UTF-8".into(),
                                )
                            })?;
                            domain.insert(identity, vector.as_ref())?;
                        }
                        _ => {
                            return Err(HawDBError::StorageIntegrity(
                                "eligible property is not a canonical vector".into(),
                            ))
                        }
                    }
                }
                Ok(BatchControl::Continue)
            },
        );
        drop(prepared_eligibility_predicate);
        eligible_task.check_work_limit()?;
        collected?;
        domain.finish()?;
    }
    let candidates = context
        .external
        .execute_vector_index(VectorIndexExecutionRequest {
            index: &scan.index,
            embedding: embedding.as_ref(),
            candidate_limit: scan.candidate_limit,
            top_k: scan.top_k,
            mode: scan.mode,
            eligible: eligible.as_ref(),
            resources,
        })?;
    drop(eligible);
    drop(definition);
    drop(definition_memory);
    resources.checkpoint()?;
    if candidates.row_count() > scan.top_k {
        return Err(HawDBError::StorageIntegrity(
            "vector index exceeded its declared topK".into(),
        ));
    }
    let account = context
        .kernel_context()
        .source_account("VectorIndexScan canonical nodes");
    let mut allocate =
        |bytes| crate::store::admit_graph_read(&account, context.task_context, bytes);
    let mut allocations =
        AdmittedVec::<Box<dyn GraphReadAllocation>>::new(&GraphReadAdmission::new(&mut allocate))?;
    let mut output = AccountedBindingBatch::with_ledger(
        "VectorIndexScan",
        context.memory.batch_rows.get(),
        context.memory.batch_payload_bytes,
        context.memory_ledger,
    );
    let required_properties = context
        .observer
        .seed_graph_scoring_input()
        .is_none()
        .then(|| crate::plan_analysis::active_node_property_projection(plan))
        .flatten();
    let prepared_candidate_predicate = (candidates.row_count() > 0)
        .then(|| {
            scan.node_visibility_predicate.as_ref().map(|pred| {
                PreparedPredicate::with_memory_account(pred, context.catalog, Some(&account))
            })
        })
        .flatten();
    let mut emitted = 0usize;
    for ordinal in 0..candidates.row_count() {
        resources.checkpoint()?;
        if execution_limit.is_reached(emitted) {
            break;
        }
        let candidate = candidates.row(ordinal)?;
        if !candidate.distance.is_finite() || !(0.0..=2.0).contains(&candidate.distance) {
            return Err(HawDBError::StorageIntegrity(
                "vector index returned an invalid cosine distance".into(),
            ));
        }
        let (node, allocation) = if let Some(required_properties) = required_properties.as_ref() {
            let mut attempt = 0usize;
            loop {
                let mut flush_first = false;
                let mut allocation = None;
                let read = context.store.projected_node_owned_admitted(
                    candidate.node_id,
                    None,
                    required_properties,
                    &mut |bytes| {
                        let bytes = bytes
                            .saturating_add(4096)
                            .saturating_add(scan.variable.len())
                            .saturating_add(scan.distance_column.len());
                        if !output.is_empty()
                            && (!account.can_reserve(bytes) || output.would_exceed_payload(bytes))
                        {
                            flush_first = true;
                            return Err(HawDBError::Execution(
                                "vector index scan batch flush requested".into(),
                            ));
                        }
                        allocation = Some(crate::store::admit_graph_read(
                            &account,
                            context.task_context,
                            bytes,
                        )?);
                        Ok(())
                    },
                );
                if flush_first {
                    attempt += 1;
                    if attempt > 1 {
                        return Err(HawDBError::Execution(
                            "vector index scan could not admit a node after emitting".into(),
                        ));
                    }
                    let control = output.emit(emit)?;
                    allocations.clear();
                    if control == BatchControl::Stop {
                        return Ok(BatchControl::Stop);
                    }
                    continue;
                }
                let Some(projected) = read? else {
                    return Err(HawDBError::StorageIntegrity(
                        "vector index candidate is absent from the bound canonical snapshot".into(),
                    ));
                };
                let Some(allocation) = allocation else {
                    return Err(HawDBError::Execution(
                        "projected node read returned a record without admission".into(),
                    ));
                };
                break (
                    NodeRecord {
                        id: projected.id,
                        labels: projected.labels,
                        properties: projected.properties,
                    },
                    allocation,
                );
            }
        } else {
            let input = context.store.node_with_allocation(
                candidate.node_id,
                None,
                &mut hawdb_storage_contracts::read_view::ControlledGraphReadAllocator::new(
                    &mut |bytes| {
                        let bytes = bytes
                            .saturating_add(4096)
                            .saturating_add(scan.variable.len())
                            .saturating_add(scan.distance_column.len());
                        if !output.is_empty()
                            && (!account.can_reserve(bytes) || output.would_exceed_payload(bytes))
                        {
                            let control = output.emit(emit)?;
                            allocations.clear();
                            if control == BatchControl::Stop {
                                return Ok(None);
                            }
                        }
                        crate::store::admit_graph_read(&account, context.task_context, bytes)
                            .map(Some)
                    },
                    context.task_context,
                ),
            )?;
            let node = match input {
                AdmittedNodeRead::Node(node) => node,
                AdmittedNodeRead::Stopped => return Ok(BatchControl::Stop),
                _ => {
                    return Err(HawDBError::StorageIntegrity(
                        "vector index candidate is absent from the bound canonical snapshot".into(),
                    ))
                }
            };
            node.into_parts()
        };
        let mut nodes = crate::binding::GraphSlots::new();
        nodes.insert_inline_shared(&scan_var_key, node);
        let binding = Binding {
            nodes,
            values: BTreeMap::from([(
                scan.distance_column.clone(),
                Value::Float(candidate.distance),
            )]),
            relationships: crate::binding::GraphSlots::new(),
        };
        if let Some(predicate) = &scan.node_visibility_predicate
            && !evaluate_predicate_with_prepared_context(
                predicate,
                &binding,
                &PredicateEvaluationContext {
                    catalog: context.catalog,
                    store: context.store,
                    observer: context.observer,
                    adjacency_memory: crate::store::AdjacencyReadMemory {
                        budget_bytes: context.memory.query_memory_bytes.get(),
                        account: Some(&account),
                    },
                    task_context: context.task_context,
                    prepared: prepared_candidate_predicate.as_ref(),
                },
            )?
        {
            continue;
        }
        allocations.try_push(allocation)?;
        if output.push(binding, emit)? == BatchControl::Stop {
            return Ok(BatchControl::Stop);
        }
        emitted = emitted.saturating_add(1);
        if output.is_full() {
            let control = output.emit(emit)?;
            allocations.clear();
            if control == BatchControl::Stop {
                return Ok(control);
            }
        }
    }
    drop(prepared_candidate_predicate);
    resources.checkpoint()?;
    output.emit(emit)
}

fn validate_eligible_input(plan: &PhysicalPlan) -> Result<()> {
    if matches!(
        plan,
        PhysicalPlan::GraphAlgorithm { .. }
            | PhysicalPlan::GraphAlgorithmOutput(_)
            | PhysicalPlan::TextSeedScan { .. }
            | PhysicalPlan::VectorSeedScan { .. }
            | PhysicalPlan::GraphSeedScan { .. }
            | PhysicalPlan::VectorIndexScan(_)
    ) {
        return Err(HawDBError::Semantic(
            "vector eligibility requires canonical graph input; algorithm and external seed work is not admitted".into(),
        ));
    }
    match plan.children() {
        PlanChildren::None => Ok(()),
        PlanChildren::Unary(input) => validate_eligible_input(input),
        PlanChildren::Binary(left, right) => {
            validate_eligible_input(left)?;
            validate_eligible_input(right)
        }
    }
}

#[cfg(test)]
mod eligibility_tests {
    use super::*;

    #[test]
    fn eligibility_refuses_unmetered_algorithm_even_below_a_limit() {
        let algorithm = PhysicalPlan::GraphAlgorithm {
            algorithm: hawdb_plan_cypher::GraphAlgorithmKind::PageRank,
            graph_name: "input".into(),
            options: hawdb_plan_cypher::GraphAlgorithmOptions {
                max_iterations: Some(usize::MAX),
                tolerance: Some(0.0),
                ..Default::default()
            },
            score_column: "rank".into(),
            return_node_identity: true,
            node_visibility_predicate: None,
        };
        let plan = PhysicalPlan::LimitExec {
            offset: 0,
            limit: Some(1),
            input: Box::new(algorithm),
        };
        assert!(matches!(
            validate_eligible_input(&plan),
            Err(HawDBError::Semantic(_))
        ));
    }

    #[test]
    fn format_node_identity_matches_hex_string() {
        for id in [
            0u64,
            1,
            0x0f,
            0x10,
            0x0123_4567_89ab_cdef,
            0xdead_beef_cafe_babe,
            u64::MAX,
        ] {
            let buf = format_node_identity(id);
            let got = std::str::from_utf8(&buf).unwrap();
            assert_eq!(got, format!("n:{id:016x}"));
        }
    }

    #[test]
    fn filtered_vector_domain_build_same_and_cross_variable_with_prepared_predicate() {
        use hawdb_core::{
            PropertyId, TableId, Uuid, Vector, VectorDimension, VectorDistance, VectorIndexBackend,
            VectorIndexDescriptor, VectorIndexQueryMode, VectorIndexReadIdentity,
            VectorIndexTarget,
        };
        use hawdb_storage_contracts::NodeId;

        struct MockOutput(Vec<crate::external::VectorIndexExecutionRow>);
        impl crate::external::VectorIndexExecutionOutput for MockOutput {
            fn row_count(&self) -> usize {
                self.0.len()
            }
            fn row(&self, ordinal: usize) -> Result<crate::external::VectorIndexExecutionRow> {
                Ok(self.0[ordinal])
            }
        }
        struct MockExternal {
            descriptor: VectorIndexDescriptor,
            identity: VectorIndexReadIdentity,
            seen_identities: Vec<String>,
            candidates: Vec<crate::external::VectorIndexExecutionRow>,
        }
        impl crate::external::ExternalReadOperator for MockExternal {
            fn vector_index_definition(
                &mut self,
                _index: &str,
            ) -> Result<(VectorIndexDescriptor, VectorIndexReadIdentity)> {
                Ok((self.descriptor.clone(), self.identity))
            }
            fn execute_vector_index(
                &mut self,
                request: VectorIndexExecutionRequest<'_>,
            ) -> Result<Box<dyn crate::external::VectorIndexExecutionOutput>> {
                let domain = request.eligible.expect("filtered_ann requires domain");
                for row in &self.candidates {
                    let key = format!("n:{:016x}", row.node_id.0);
                    if domain.find_identity(&key).is_some() {
                        self.seen_identities.push(key);
                    }
                }
                let out = self
                    .candidates
                    .iter()
                    .copied()
                    .filter(|r| {
                        domain
                            .find_identity(&format!("n:{:016x}", r.node_id.0))
                            .is_some()
                    })
                    .collect();
                Ok(Box::new(MockOutput(out)))
            }
            fn execute_vector_seed(
                &mut self,
                _request: crate::external::VectorSeedExecutionRequest<'_>,
            ) -> Result<crate::external::VectorSeedExecutionOutput> {
                Err(HawDBError::Execution("unexpected vector seed".into()))
            }
        }

        let mut catalog = Catalog::default();
        let doc_label = catalog.get_or_create_label("Doc");
        let other_label = catalog.get_or_create_label("Other");
        let nodes: Vec<NodeRecord> = (0u64..12)
            .map(|id| {
                let mut props = BTreeMap::from([(
                    "tenant".to_string(),
                    Value::String(format!("t{}", id % 10)),
                )]);
                if id != 2 {
                    props.insert(
                        "emb".to_string(),
                        if id == 4 {
                            Value::Null
                        } else {
                            Value::Vector(Vector::new(&[1.0, 0.0]).unwrap())
                        },
                    );
                }
                NodeRecord {
                    id: NodeId(id),
                    labels: [if id == 6 { other_label } else { doc_label }]
                        .into_iter()
                        .collect(),
                    properties: props,
                }
            })
            .collect();
        let store = crate::batch::tests::store::ReadFixture {
            nodes,
            ..Default::default()
        };
        let descriptor = VectorIndexDescriptor::new(
            "docs_vec".into(),
            VectorIndexTarget::NodeProperty {
                table: "Doc".into(),
                property: "emb".into(),
                table_id: TableId(1),
                property_id: PropertyId(1),
            },
            VectorDimension::new(2).unwrap(),
            VectorDistance::Cosine,
            VectorIndexBackend::default(),
            [0u8; 32],
        )
        .unwrap();
        let identity = VectorIndexReadIdentity {
            database: Uuid::nil(),
            branch: Uuid::nil(),
            consumer_id_hash: [0u8; 32],
            target_locator_hash: [0u8; 32],
            registration: Uuid::nil(),
            projection: Uuid::nil(),
            checkpoint: Uuid::nil(),
            target_incarnation: std::num::NonZeroU64::MIN,
            generation: std::num::NonZeroU64::MIN,
            operation: std::num::NonZeroU64::MIN,
            source_epoch: 1,
        };
        // 10 distinct values (> 8) so PreparedPredicate compiles a hash set.
        let ten_tenants: Vec<Value> = [0, 2, 4, 6, 8, 10, 11, 12, 13, 14]
            .into_iter()
            .map(|v| Value::String(format!("t{v}")))
            .collect();
        let candidates: Vec<_> = (0u64..12)
            .map(|id| crate::external::VectorIndexExecutionRow {
                node_id: NodeId(id),
                distance: 0.05 * id as f64,
            })
            .collect();
        let parameters = BTreeMap::from([(
            "q".to_string(),
            Value::Vector(Vector::new(&[1.0, 0.0]).unwrap()),
        )]);
        let memory = ExecutionMemoryConfig {
            query_memory_bytes: NonZeroUsize::new(512 * 1024).unwrap(),
            blocking_operator_bytes: NonZeroUsize::new(128 * 1024).unwrap(),
            batch_rows: NonZeroUsize::new(8).unwrap(),
            batch_payload_bytes: NonZeroUsize::new(64 * 1024).unwrap(),
            ..Default::default()
        };

        for (eligible_var, predicate, expected_ids) in [
            (
                "n",
                Some(Predicate::PropertyIn {
                    variable: "n".into(),
                    property: "tenant".into(),
                    values: ten_tenants.clone(),
                }),
                vec![0u64, 8, 10],
            ),
            (
                "u",
                Some(Predicate::PropertyIn {
                    variable: "n".into(),
                    property: "tenant".into(),
                    values: ten_tenants,
                }),
                vec![0u64, 8, 10],
            ),
            ("n", None, vec![0u64, 1, 3, 5, 7, 8, 9, 10, 11]),
        ] {
            let input_plan = PhysicalPlan::SeqNodeScan {
                variable: eligible_var.into(),
                label: "Doc".into(),
            };
            let scan = hawdb_plan_cypher::VectorIndexScan {
                metric: Some(VectorDistance::Cosine),
                index: "docs_vec".into(),
                embedding_parameter: "q".into(),
                candidate_limit: 12,
                top_k: 12,
                variable: "n".into(),
                distance_column: "distance".into(),
                node_visibility_predicate: predicate,
                mode: VectorIndexQueryMode::FilteredAnn,
                eligible_variable: Some(eligible_var.into()),
                max_work: 1000,
                input: Some(Box::new(input_plan)),
            };
            let plan = PhysicalPlan::VectorIndexScan(Box::new(scan.clone()));
            let mut ext = MockExternal {
                descriptor: descriptor.clone(),
                identity,
                seen_identities: Vec::new(),
                candidates: candidates.clone(),
            };
            let adapter = BatchExternalReadAdapter::new(&mut ext);
            let observer = QueryExecutionObserver::new(&plan);
            let ledger = QueryMemoryLedger::new(memory.query_memory_bytes);
            let mut rows = Vec::new();
            execute_binding_batches(
                &plan,
                BatchReadContext {
                    catalog: &catalog,
                    store: &store,
                    memory: &memory,
                    memory_ledger: &ledger,
                    parameters: &parameters,
                    external: &adapter,
                    observer: &observer,
                    host_scorer: None,
                    task_context: None,
                },
                ExecutionLimit::unlimited(),
                &mut |batch| {
                    rows.extend(batch);
                    Ok(BatchControl::Continue)
                },
            )
            .unwrap();
            let got_ids: Vec<u64> = rows.iter().map(|r| r.nodes["n"].id.0).collect();
            assert_eq!(got_ids, expected_ids, "eligible_var={eligible_var}");
            for (row, id) in rows.iter().zip(&expected_ids) {
                assert_eq!(row.values["distance"], Value::Float(0.05 * *id as f64));
                assert!(row.nodes.get("u").is_none());
            }
            let expected_keys: Vec<String> = expected_ids
                .iter()
                .map(|id| format!("n:{id:016x}"))
                .collect();
            assert_eq!(ext.seen_identities, expected_keys);
            assert_eq!(ledger.snapshot().used_bytes, 0);
        }
    }
}
