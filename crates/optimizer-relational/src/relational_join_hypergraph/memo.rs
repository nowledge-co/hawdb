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

//! Shared semantic memo, admission and dynamic programming for relational joins.

use super::*;
use crate::{
    relational_join_cost::{
        estimate_relational_access_path_cost_with_context, estimate_relational_join_cost,
        estimate_relational_join_cost_with_contexts, RelationalJoinCardinality,
    },
    GroupId, Memo, RelationalAccessCostContext, RelationalInnerJoinEnumeration,
    RelationalJoinCostContexts, RelationalJoinEnumerationError, RelationalJoinGraph,
    RelationalJoinPlan, RelationalJoinPredicate, RelationalJoinRelation,
    RelationalJoinRewriteEnumeration, RelationalJoinRewritePlan, RelationalJoinRewriteStep,
    RelationalJoinStep,
};
use hawdb_cascades::{Distribution, MemoryBudgetClass, ScanPruningSupport, VectorPrecision};
use std::collections::{BTreeMap, BTreeSet};
use std::fmt::Write;
use std::sync::Arc;

static DEFAULT_REQUIRED_PROPERTIES: RequiredProperties = RequiredProperties {
    distribution: Distribution::Any,
    ordering: Vec::new(),
    covering_fields: Vec::new(),
    requires_scan_pruning: false,
    requires_raw_vector_rerank: false,
};

static DEFAULT_PHYSICAL_PROPERTIES: PhysicalProperties = PhysicalProperties {
    distribution: Distribution::Any,
    ordering: Vec::new(),
    covering_fields: Vec::new(),
    scan_pruning: ScanPruningSupport::Unknown,
    vector_precision: VectorPrecision::NotVector,
    memory_budget: MemoryBudgetClass::Unknown,
};

#[derive(Debug, Clone, Copy)]
enum Connectivity<'a> {
    Predicates(&'a [RelationalJoinPredicate]),
    Operators(&'a RelationalJoinConflictAnalysis),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum EnumerationDomain {
    // The domain fixes both legal partitions and the frontend's stable tie key.
    Inner,
    Rewrite,
    CsgCmp,
}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
struct SemanticKey {
    bindings: BindingSet,
    applied_operators: BTreeSet<RelationalJoinOperatorId>,
}

impl SemanticKey {
    fn relation(binding: BindingId) -> Self {
        Self {
            bindings: binding.into(),
            applied_operators: BTreeSet::new(),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum JoinExpression {
    Relation(BindingId),
    Join {
        left: GroupId,
        right: GroupId,
        // Raw predicate graphs have no syntactic operator identity.
        operator_id: Option<RelationalJoinOperatorId>,
        operator_kind: RelationalJoinOperatorKind,
        predicate_ids: Vec<RelationalJoinPredicateId>,
    },
}

struct JoinMemo {
    memo: Memo<JoinExpression>,
    groups: BTreeMap<Arc<SemanticKey>, GroupId>,
    keys: Vec<Arc<SemanticKey>>,
    alternatives: Vec<RelationalCsgCmpAlternative>,
    expression_count: usize,
}

impl JoinMemo {
    fn new() -> Self {
        Self {
            memo: Memo::default(),
            groups: BTreeMap::new(),
            keys: Vec::new(),
            alternatives: Vec::new(),
            expression_count: 0,
        }
    }

    fn key(&self, group: GroupId) -> &SemanticKey {
        &self.keys[group.index()]
    }

    fn add(
        &mut self,
        key: SemanticKey,
        expression: JoinExpression,
        config: RelationalJoinEnumerationConfig,
    ) -> Result<(), RelationalJoinEnumerationError> {
        let required_expressions = self.expression_count.saturating_add(1);
        if required_expressions > config.max_expressions {
            return Err(RelationalJoinEnumerationError::ExpressionBudgetExceeded {
                required_expressions,
                max_expressions: config.max_expressions,
            });
        }
        if let Some(group) = self.groups.get(&key).copied() {
            self.memo
                .group_mut(group)
                .expect("join memo group exists")
                .push(expression);
        } else {
            let required_groups = self.memo.group_count().saturating_add(1);
            if required_groups > config.max_groups {
                return Err(RelationalJoinEnumerationError::GroupBudgetExceeded {
                    required_groups,
                    max_groups: config.max_groups,
                });
            }
            let group = self.memo.insert_group(expression);
            debug_assert_eq!(group.index(), self.keys.len());
            let shared = Arc::new(key);
            self.groups.insert(Arc::clone(&shared), group);
            self.keys.push(shared);
        }
        self.expression_count = required_expressions;
        Ok(())
    }

    fn add_join(
        &mut self,
        left: GroupId,
        right: GroupId,
        operator: Option<&crate::RelationalJoinConflictDescriptor>,
        predicate_ids: Vec<RelationalJoinPredicateId>,
        collect_alternatives: bool,
        config: RelationalJoinEnumerationConfig,
    ) -> Result<(), RelationalJoinEnumerationError> {
        let left_key = self.key(left);
        let right_key = self.key(right);
        let operator_id = operator.map(|descriptor| descriptor.operator_id);
        let operator_kind = operator.map_or(RelationalJoinOperatorKind::Inner, |descriptor| {
            descriptor.effective_kind
        });
        let applied_operators =
            if left_key.applied_operators.is_empty() && right_key.applied_operators.is_empty() {
                match operator_id {
                    Some(id) => BTreeSet::from([id]),
                    None => BTreeSet::new(),
                }
            } else {
                let mut applied_operators = left_key
                    .applied_operators
                    .union(&right_key.applied_operators)
                    .copied()
                    .collect::<BTreeSet<_>>();
                applied_operators.extend(operator_id);
                applied_operators
            };
        let alternative = operator.filter(|_| collect_alternatives).map(|descriptor| {
            RelationalCsgCmpAlternative {
                left_bindings: left_key.bindings.clone(),
                right_bindings: right_key.bindings.clone(),
                operator_id: descriptor.operator_id,
                operator_kind,
            }
        });
        let bindings = binding_union(&left_key.bindings, &right_key.bindings);
        self.add(
            SemanticKey {
                bindings,
                applied_operators,
            },
            JoinExpression::Join {
                left,
                right,
                operator_id,
                operator_kind,
                predicate_ids,
            },
            config,
        )?;
        // Admission failure must not publish any alternative or partial group.
        self.alternatives.extend(alternative);
        Ok(())
    }
}

fn build_join_memo(
    relations: &[RelationalJoinRelation],
    connectivity: Connectivity<'_>,
    domain: EnumerationDomain,
    config: RelationalJoinEnumerationConfig,
) -> Result<JoinMemo, RelationalJoinEnumerationError> {
    let mut memo = JoinMemo::new();
    let mut bindings = relations
        .iter()
        .map(|relation| relation.binding)
        .collect::<Vec<_>>();
    bindings.sort_unstable();
    let mut singleton_groups = BTreeMap::new();
    for binding in bindings {
        let key = SemanticKey::relation(binding);
        let group = memo.groups.get(&key).copied();
        let group = if let Some(group) = group {
            memo.add(key, JoinExpression::Relation(binding), config)?;
            group
        } else {
            memo.add(key, JoinExpression::Relation(binding), config)?;
            GroupId::new(memo.keys.len() - 1)
        };
        singleton_groups.insert(binding, group);
    }
    let mut groups = Vec::new();
    let mut complements: Vec<(BindingId, Vec<RelationalJoinPredicateId>)> = Vec::new();
    let mut pending = Vec::new();
    for target_size in 2..=relations.len() {
        groups.clear();
        groups.extend(
            memo.keys
                .iter()
                .enumerate()
                .filter(|(_, key)| match domain {
                    EnumerationDomain::CsgCmp => key.bindings.len() < target_size,
                    EnumerationDomain::Inner => key.bindings.len() == target_size - 1,
                    EnumerationDomain::Rewrite => {
                        key.bindings.len() == 1 || key.bindings.len() == target_size - 1
                    }
                })
                .map(|(index, _)| GroupId::new(index)),
        );
        for (left_index, &left) in groups.iter().enumerate() {
            if domain != EnumerationDomain::CsgCmp
                && memo.key(left).bindings.len() != target_size - 1
            {
                continue;
            }
            match connectivity {
                Connectivity::Predicates(predicates) => {
                    // Only an edge missing exactly one binding can extend a
                    // connected prefix without introducing a Cartesian step.
                    complements.clear();
                    for predicate in predicates {
                        let left_bindings = &memo.key(left).bindings;
                        let mut missing = predicate
                            .bindings
                            .iter()
                            .filter(|binding| !left_bindings.contains(*binding));
                        if let Some(right) = missing.next()
                            && missing.next().is_none()
                        {
                            if let Some((_, ids)) = complements
                                .iter_mut()
                                .find(|(binding, _)| *binding == right)
                            {
                                ids.push(predicate.id);
                            } else {
                                complements.push((right, vec![predicate.id]));
                            }
                        }
                    }
                    // Preserve ascending BindingId insertion order of BTreeMap.
                    complements.sort_unstable_by_key(|(binding, _)| *binding);
                    for (right, predicate_ids) in complements.drain(..) {
                        memo.add_join(
                            left,
                            singleton_groups[&right],
                            None,
                            predicate_ids,
                            false,
                            config,
                        )?;
                    }
                }
                Connectivity::Operators(analysis) => {
                    let right_groups = if domain == EnumerationDomain::CsgCmp {
                        &groups[left_index + 1..]
                    } else {
                        &groups[..singleton_groups.len()]
                    };
                    for &right in right_groups {
                        let compatible = {
                            let left_key = memo.key(left);
                            let right_key = memo.key(right);
                            left_key.bindings.len() + right_key.bindings.len() == target_size
                                && !left_key.bindings.intersects(&right_key.bindings)
                                && left_key
                                    .applied_operators
                                    .is_disjoint(&right_key.applied_operators)
                        };
                        if !compatible {
                            continue;
                        }
                        pending.clear();
                        {
                            let left_key = memo.key(left);
                            let right_key = memo.key(right);
                            for descriptor in analysis.descriptors.values().filter(|descriptor| {
                                !left_key.applied_operators.contains(&descriptor.operator_id)
                                    && !right_key
                                        .applied_operators
                                        .contains(&descriptor.operator_id)
                            }) {
                                let forward = descriptor
                                    .is_applicable(&left_key.bindings, &right_key.bindings);
                                let reverse = descriptor
                                    .is_applicable(&right_key.bindings, &left_key.bindings);
                                let commutative = descriptor.effective_kind.is_commutative();
                                if domain != EnumerationDomain::CsgCmp {
                                    if forward || (commutative && reverse) {
                                        pending.push((left, right, descriptor, false));
                                    }
                                } else if forward || reverse {
                                    let (first, second) = if forward {
                                        (left, right)
                                    } else {
                                        (right, left)
                                    };
                                    pending.push((first, second, descriptor, true));
                                    if commutative {
                                        pending.push((second, first, descriptor, true));
                                    }
                                }
                            }
                        }
                        for (first, second, descriptor, collect_alternatives) in pending.drain(..) {
                            memo.add_join(
                                first,
                                second,
                                Some(descriptor),
                                descriptor.predicate_ids.clone(),
                                collect_alternatives,
                                config,
                            )?;
                        }
                    }
                }
            }
        }
    }
    Ok(memo)
}

#[derive(Debug, Clone)]
enum SelectedNode {
    Relation {
        binding: BindingId,
        access_path: RelationalJoinAccessPath,
    },
    Join {
        operator_id: Option<RelationalJoinOperatorId>,
        operator_kind: RelationalJoinOperatorKind,
        predicate_ids: Vec<RelationalJoinPredicateId>,
        implementation: Option<Box<RelationalCsgCmpJoinImplementation>>,
        left: Box<Self>,
        right: Box<Self>,
    },
}

impl SelectedNode {
    fn into_csg_cmp(self) -> RelationalCsgCmpPlanNode {
        match self {
            Self::Relation {
                binding,
                access_path,
            } => RelationalCsgCmpPlanNode::Relation {
                binding,
                access_path,
            },
            Self::Join {
                operator_id,
                operator_kind,
                predicate_ids,
                implementation,
                left,
                right,
            } => RelationalCsgCmpPlanNode::Join {
                operator_id: operator_id.expect("csg-cmp operator has an identity"),
                operator_kind,
                predicate_ids,
                implementation,
                left: Box::new(left.into_csg_cmp()),
                right: Box::new(right.into_csg_cmp()),
            },
        }
    }

    fn into_left_deep(
        self,
        steps: &mut Vec<SelectedStep>,
    ) -> (BindingId, RelationalJoinAccessPath) {
        match self {
            Self::Relation {
                binding,
                access_path,
            } => (binding, access_path),
            Self::Join {
                operator_id,
                operator_kind,
                predicate_ids,
                implementation,
                left,
                right,
            } => {
                assert!(
                    implementation.is_none(),
                    "left-deep adapters select probe joins"
                );
                let base = left.into_left_deep(steps);
                let Self::Relation {
                    binding,
                    access_path,
                } = *right
                else {
                    unreachable!("left-deep adapters have singleton right groups");
                };
                steps.push(SelectedStep {
                    binding,
                    access_path,
                    operator_id,
                    operator_kind,
                    predicate_ids,
                });
                base
            }
        }
    }
}

struct SelectedStep {
    binding: BindingId,
    access_path: RelationalJoinAccessPath,
    operator_id: Option<RelationalJoinOperatorId>,
    operator_kind: RelationalJoinOperatorKind,
    predicate_ids: Vec<RelationalJoinPredicateId>,
}

#[derive(Debug, Clone)]
struct SelectedPlan {
    root: SelectedNode,
    cost_breakdown: PlanCostBreakdown,
    properties: PhysicalProperties,
}

pub(crate) fn enumerate_inner_graph(
    graph: &RelationalJoinGraph,
    required_properties: &RequiredProperties,
    config: RelationalJoinEnumerationConfig,
    cost_contexts: &RelationalJoinCostContexts,
) -> Result<RelationalInnerJoinEnumeration, RelationalJoinEnumerationError> {
    let memo = build_join_memo(
        &graph.relations,
        Connectivity::Predicates(&graph.predicates),
        EnumerationDomain::Inner,
        config,
    )?;
    let root_key = SemanticKey {
        bindings: graph
            .relations
            .iter()
            .map(|relation| relation.binding)
            .collect(),
        applied_operators: BTreeSet::new(),
    };
    let root = *memo
        .groups
        .get(&root_key)
        .ok_or(RelationalJoinEnumerationError::Disconnected)?;
    let mut cache = PlanCache::new(memo.memo.group_count(), required_properties);
    let plan = best_plan(
        &graph.relations,
        &memo,
        root,
        true,
        RelationalCsgCmpRightInputPolicy::ProbeOnly,
        &[],
        EnumerationDomain::Inner,
        cost_contexts,
        &mut cache,
    )
    .map(|selected| materialize_plan(selected, &memo, &cache, true))
    .ok_or(RelationalJoinEnumerationError::RequiredPropertiesUnsatisfied)?;
    let mut steps = Vec::new();
    let (base_binding, base_access_path) = plan.root.into_left_deep(&mut steps);
    Ok(RelationalInnerJoinEnumeration {
        plan: RelationalJoinPlan {
            base_binding,
            base_access_path,
            steps: steps
                .into_iter()
                .map(|step| RelationalJoinStep {
                    binding: step.binding,
                    access_path: step.access_path,
                    activated_predicates: step.predicate_ids,
                })
                .collect(),
            cost_breakdown: plan.cost_breakdown,
            properties: plan.properties,
        },
        memo_groups: memo.memo.group_count(),
        memo_expressions: memo.expression_count,
    })
}

pub(crate) fn enumerate_left_deep_rewrites(
    problem: &RelationalJoinRewriteProblem,
    analysis: RelationalJoinConflictAnalysis,
    required_properties: &RequiredProperties,
    config: RelationalJoinEnumerationConfig,
    cost_contexts: &RelationalJoinCostContexts,
) -> Result<RelationalJoinRewriteEnumeration, RelationalJoinRewriteError> {
    let memo = build_join_memo(
        &problem.relations,
        Connectivity::Operators(&analysis),
        EnumerationDomain::Rewrite,
        config,
    )?;
    let root_key = SemanticKey {
        bindings: analysis.root_bindings.clone(),
        applied_operators: analysis.descriptors.keys().copied().collect(),
    };
    let root = *memo
        .groups
        .get(&root_key)
        .ok_or(RelationalJoinRewriteError::NoLegalRewrite)?;
    let mut cache = PlanCache::new(memo.memo.group_count(), required_properties);
    let plan = best_plan(
        &problem.relations,
        &memo,
        root,
        true,
        RelationalCsgCmpRightInputPolicy::ProbeOnly,
        &[],
        EnumerationDomain::Rewrite,
        cost_contexts,
        &mut cache,
    )
    .map(|selected| materialize_plan(selected, &memo, &cache, true))
    .ok_or(RelationalJoinEnumerationError::RequiredPropertiesUnsatisfied)?;
    let mut steps = Vec::new();
    let (base_binding, base_access_path) = plan.root.into_left_deep(&mut steps);
    Ok(RelationalJoinRewriteEnumeration {
        plan: RelationalJoinRewritePlan {
            base_binding,
            base_access_path,
            steps: steps
                .into_iter()
                .map(|step| RelationalJoinRewriteStep {
                    binding: step.binding,
                    access_path: step.access_path,
                    operator_id: step.operator_id.expect("rewrite operator has an identity"),
                    operator_kind: step.operator_kind,
                    predicate_ids: step.predicate_ids,
                })
                .collect(),
            cost_breakdown: plan.cost_breakdown,
            properties: plan.properties,
        },
        conflict_analysis: analysis,
        memo_groups: memo.memo.group_count(),
        memo_expressions: memo.expression_count,
    })
}

pub(super) fn enumerate_csg_cmp(
    problem: &RelationalJoinRewriteProblem,
    analysis: RelationalJoinConflictAnalysis,
    required_properties: &RequiredProperties,
    config: RelationalJoinEnumerationConfig,
    right_input_policy: RelationalCsgCmpRightInputPolicy,
    implementations: &[RelationalCsgCmpJoinImplementation],
    cost_contexts: &RelationalJoinCostContexts,
) -> Result<RelationalCsgCmpEnumeration, RelationalJoinRewriteError> {
    let logical_expression_budget = config
        .max_expressions
        .checked_sub(implementations.len())
        .ok_or(RelationalJoinEnumerationError::ExpressionBudgetExceeded {
            required_expressions: implementations.len(),
            max_expressions: config.max_expressions,
        })?;
    let memo = build_join_memo(
        &problem.relations,
        Connectivity::Operators(&analysis),
        EnumerationDomain::CsgCmp,
        RelationalJoinEnumerationConfig {
            max_expressions: logical_expression_budget,
            ..config
        },
    )
    .map_err(|error| match error {
        RelationalJoinEnumerationError::ExpressionBudgetExceeded {
            required_expressions,
            ..
        } => RelationalJoinEnumerationError::ExpressionBudgetExceeded {
            required_expressions: required_expressions.saturating_add(implementations.len()),
            max_expressions: config.max_expressions,
        },
        other => other,
    })?;
    let root_key = SemanticKey {
        bindings: analysis.root_bindings.clone(),
        applied_operators: analysis.descriptors.keys().copied().collect(),
    };
    let root = *memo
        .groups
        .get(&root_key)
        .ok_or(RelationalJoinRewriteError::NoLegalRewrite)?;
    let root_alternatives = memo
        .memo
        .group(root)
        .expect("root group exists")
        .expressions()
        .len();
    let mut cache = PlanCache::new(memo.memo.group_count(), required_properties);
    let plan = best_plan(
        &problem.relations,
        &memo,
        root,
        true,
        right_input_policy,
        implementations,
        EnumerationDomain::CsgCmp,
        cost_contexts,
        &mut cache,
    )
    .map(|selected| materialize_plan(selected, &memo, &cache, true))
    .ok_or(RelationalJoinEnumerationError::RequiredPropertiesUnsatisfied)?;
    Ok(RelationalCsgCmpEnumeration {
        plan: RelationalCsgCmpPlan {
            root: plan.root.into_csg_cmp(),
            cost_breakdown: plan.cost_breakdown,
            properties: plan.properties,
        },
        conflict_analysis: analysis,
        alternatives: memo.alternatives,
        memo_groups: memo.memo.group_count(),
        memo_expressions: memo.expression_count.saturating_add(implementations.len()),
        root_alternatives,
    })
}

#[derive(Clone, Copy)]
enum PlanChoice<'a> {
    Relation {
        binding: BindingId,
        access: &'a RelationalJoinAccessPath,
    },
    JoinProbe {
        group: GroupId,
        expr_index: usize,
        left_group: GroupId,
        right_binding: BindingId,
        right_access: &'a RelationalJoinAccessPath,
    },
    JoinMaterialized {
        group: GroupId,
        expr_index: usize,
        left_group: GroupId,
        right_group: GroupId,
    },
    JoinImplementation {
        group: GroupId,
        expr_index: usize,
        implementation: &'a RelationalCsgCmpJoinImplementation,
    },
}

#[derive(Clone, Copy)]
struct CachedPlan<'a> {
    choice: PlanChoice<'a>,
    cost_breakdown: PlanCostBreakdown,
    properties: &'a PhysicalProperties,
}

/// Flat DP table indexed by `GroupId` and whether the caller requested the
/// root's `RequiredProperties` (`true`) or `DEFAULT_REQUIRED_PROPERTIES`.
struct PlanCache<'a> {
    slots: Vec<[Option<Option<CachedPlan<'a>>>; 2]>,
    root_required: &'a RequiredProperties,
    root_is_default: bool,
}

impl<'a> PlanCache<'a> {
    fn new(group_count: usize, root_required: &'a RequiredProperties) -> Self {
        Self {
            slots: vec![[None, None]; group_count],
            root_required,
            root_is_default: root_required == &DEFAULT_REQUIRED_PROPERTIES,
        }
    }

    fn slot(&self, is_root_req: bool) -> usize {
        usize::from(is_root_req && !self.root_is_default)
    }

    fn required(&self, is_root_req: bool) -> &'a RequiredProperties {
        if is_root_req && !self.root_is_default {
            self.root_required
        } else {
            &DEFAULT_REQUIRED_PROPERTIES
        }
    }

    fn get(&self, group: GroupId, is_root_req: bool) -> Option<Option<CachedPlan<'a>>> {
        self.slots[group.index()][self.slot(is_root_req)]
    }

    fn insert(&mut self, group: GroupId, is_root_req: bool, plan: Option<CachedPlan<'a>>) {
        let slot = self.slot(is_root_req);
        self.slots[group.index()][slot] = Some(plan);
    }
}

fn materialize_plan(
    selected: CachedPlan<'_>,
    memo: &JoinMemo,
    cache: &PlanCache<'_>,
    is_root_req: bool,
) -> SelectedPlan {
    SelectedPlan {
        root: materialize_choice(selected.choice, memo, cache, is_root_req),
        cost_breakdown: selected.cost_breakdown,
        properties: selected.properties.clone(),
    }
}

fn materialize_choice(
    choice: PlanChoice<'_>,
    memo: &JoinMemo,
    cache: &PlanCache<'_>,
    is_root_req: bool,
) -> SelectedNode {
    match choice {
        PlanChoice::Relation { binding, access } => SelectedNode::Relation {
            binding,
            access_path: access.clone(),
        },
        PlanChoice::JoinProbe {
            group,
            expr_index,
            left_group,
            right_binding,
            right_access,
        } => {
            let JoinExpression::Join {
                operator_id,
                operator_kind,
                predicate_ids,
                ..
            } = &memo
                .memo
                .group(group)
                .expect("join memo group should exist")
                .expressions()[expr_index]
            else {
                unreachable!("JoinProbe references a Join expression");
            };
            let left = cache
                .get(left_group, is_root_req)
                .flatten()
                .expect("left DP state must be cached");
            SelectedNode::Join {
                operator_id: *operator_id,
                operator_kind: *operator_kind,
                predicate_ids: predicate_ids.clone(),
                implementation: None,
                left: Box::new(materialize_choice(left.choice, memo, cache, is_root_req)),
                right: Box::new(SelectedNode::Relation {
                    binding: right_binding,
                    access_path: right_access.clone(),
                }),
            }
        }
        PlanChoice::JoinMaterialized {
            group,
            expr_index,
            left_group,
            right_group,
        } => {
            let JoinExpression::Join {
                operator_id,
                operator_kind,
                predicate_ids,
                ..
            } = &memo
                .memo
                .group(group)
                .expect("join memo group should exist")
                .expressions()[expr_index]
            else {
                unreachable!("JoinMaterialized references a Join expression");
            };
            let left = cache
                .get(left_group, is_root_req)
                .flatten()
                .expect("left DP state must be cached");
            let right = cache
                .get(right_group, false)
                .flatten()
                .expect("right DP state must be cached");
            SelectedNode::Join {
                operator_id: *operator_id,
                operator_kind: *operator_kind,
                predicate_ids: predicate_ids.clone(),
                implementation: None,
                left: Box::new(materialize_choice(left.choice, memo, cache, is_root_req)),
                right: Box::new(materialize_choice(right.choice, memo, cache, false)),
            }
        }
        PlanChoice::JoinImplementation {
            group,
            expr_index,
            implementation,
        } => {
            let JoinExpression::Join {
                operator_id,
                operator_kind,
                predicate_ids,
                ..
            } = &memo
                .memo
                .group(group)
                .expect("join memo group should exist")
                .expressions()[expr_index]
            else {
                unreachable!("JoinImplementation references a Join expression");
            };
            SelectedNode::Join {
                operator_id: *operator_id,
                operator_kind: *operator_kind,
                predicate_ids: predicate_ids.clone(),
                implementation: Some(Box::new(implementation.clone())),
                left: Box::new(SelectedNode::Relation {
                    binding: implementation.left_binding,
                    access_path: implementation.left_access.clone(),
                }),
                right: Box::new(SelectedNode::Relation {
                    binding: implementation.right_binding,
                    access_path: implementation.right_access.clone(),
                }),
            }
        }
    }
}

fn write_choice_stable_key(
    choice: PlanChoice<'_>,
    memo: &JoinMemo,
    cache: &PlanCache<'_>,
    is_root_req: bool,
    domain: EnumerationDomain,
    key: &mut String,
) -> std::fmt::Result {
    match choice {
        PlanChoice::Relation { binding, access } => {
            write!(key, "{}:{}", binding.get(), access.descriptor.name)
        }
        PlanChoice::JoinProbe {
            group,
            expr_index,
            left_group,
            right_binding,
            right_access,
        } => {
            let JoinExpression::Join { operator_id, .. } = &memo
                .memo
                .group(group)
                .expect("join memo group should exist")
                .expressions()[expr_index]
            else {
                unreachable!("JoinProbe references a Join expression");
            };
            if domain == EnumerationDomain::CsgCmp {
                key.push('(');
            }
            let left = cache
                .get(left_group, is_root_req)
                .flatten()
                .expect("left DP state must be cached");
            write_choice_stable_key(left.choice, memo, cache, is_root_req, domain, key)?;
            write_join_separator(*operator_id, None, domain, key)?;
            write!(
                key,
                "{}:{}",
                right_binding.get(),
                right_access.descriptor.name
            )?;
            if domain == EnumerationDomain::CsgCmp {
                key.push(')');
            }
            Ok(())
        }
        PlanChoice::JoinMaterialized {
            group,
            expr_index,
            left_group,
            right_group,
        } => {
            let JoinExpression::Join { operator_id, .. } = &memo
                .memo
                .group(group)
                .expect("join memo group should exist")
                .expressions()[expr_index]
            else {
                unreachable!("JoinMaterialized references a Join expression");
            };
            if domain == EnumerationDomain::CsgCmp {
                key.push('(');
            }
            let left = cache
                .get(left_group, is_root_req)
                .flatten()
                .expect("left DP state must be cached");
            let right = cache
                .get(right_group, false)
                .flatten()
                .expect("right DP state must be cached");
            write_choice_stable_key(left.choice, memo, cache, is_root_req, domain, key)?;
            write_join_separator(*operator_id, None, domain, key)?;
            write_choice_stable_key(right.choice, memo, cache, false, domain, key)?;
            if domain == EnumerationDomain::CsgCmp {
                key.push(')');
            }
            Ok(())
        }
        PlanChoice::JoinImplementation {
            group,
            expr_index,
            implementation,
        } => {
            let JoinExpression::Join { operator_id, .. } = &memo
                .memo
                .group(group)
                .expect("join memo group should exist")
                .expressions()[expr_index]
            else {
                unreachable!("JoinImplementation references a Join expression");
            };
            if domain == EnumerationDomain::CsgCmp {
                key.push('(');
            }
            write!(
                key,
                "{}:{}",
                implementation.left_binding.get(),
                implementation.left_access.descriptor.name
            )?;
            write_join_separator(*operator_id, Some(implementation.algorithm), domain, key)?;
            write!(
                key,
                "{}:{}",
                implementation.right_binding.get(),
                implementation.right_access.descriptor.name
            )?;
            if domain == EnumerationDomain::CsgCmp {
                key.push(')');
            }
            Ok(())
        }
    }
}

fn write_join_separator(
    operator_id: Option<RelationalJoinOperatorId>,
    algorithm: Option<RelationalEquiJoinAlgorithm>,
    domain: EnumerationDomain,
    key: &mut String,
) -> std::fmt::Result {
    match domain {
        EnumerationDomain::Inner => {
            key.push('/');
            Ok(())
        }
        EnumerationDomain::Rewrite => write!(
            key,
            "/{}:",
            operator_id.expect("rewrite operator has an identity").get()
        ),
        EnumerationDomain::CsgCmp => write!(
            key,
            ")/{}:{algorithm:?}:(",
            operator_id.expect("csg-cmp operator has an identity").get(),
        ),
    }
}

#[allow(clippy::too_many_arguments)]
fn best_plan<'a>(
    relations: &'a [RelationalJoinRelation],
    memo: &JoinMemo,
    group: GroupId,
    is_root_req: bool,
    right_input_policy: RelationalCsgCmpRightInputPolicy,
    implementations: &'a [RelationalCsgCmpJoinImplementation],
    domain: EnumerationDomain,
    cost_contexts: &RelationalJoinCostContexts,
    cache: &mut PlanCache<'a>,
) -> Option<CachedPlan<'a>> {
    if let Some(plan) = cache.get(group, is_root_req) {
        return plan;
    }
    let required_properties = cache.required(is_root_req);
    let mut selected: Option<CachedPlan<'a>> = None;
    for (expr_index, expression) in memo
        .memo
        .group(group)
        .expect("csg-cmp memo group should exist")
        .expressions()
        .iter()
        .enumerate()
    {
        let candidate = match expression {
            JoinExpression::Relation(binding) => relations
                .iter()
                .find(|relation| relation.binding == *binding)
                .and_then(|relation| {
                    relation
                        .access_paths
                        .iter()
                        .filter(|access| access.supports_base())
                        .filter(|access| access.properties.satisfies(required_properties))
                        .map(|access| CachedPlan {
                            choice: PlanChoice::Relation {
                                binding: *binding,
                                access,
                            },
                            cost_breakdown: estimate_relational_access_path_cost_with_context(
                                &access.descriptor,
                                cost_contexts.for_relation(*binding),
                            ),
                            properties: &access.properties,
                        })
                        .min_by(|left, right| {
                            compare_plans(left, right, memo, cache, is_root_req, domain)
                        })
                }),
            JoinExpression::Join {
                left,
                right,
                operator_id,
                operator_kind,
                predicate_ids,
            } => {
                let left_group = *left;
                let right_group = *right;
                let left = best_plan(
                    relations,
                    memo,
                    left_group,
                    is_root_req,
                    right_input_policy,
                    implementations,
                    domain,
                    cost_contexts,
                    cache,
                );
                let left_bindings = &memo.key(left_group).bindings;
                let right_key = memo.key(right_group);
                let probe = if right_key.bindings.len() == 1 {
                    let binding = right_key
                        .bindings
                        .iter()
                        .next()
                        .expect("singleton group has one binding");
                    best_probe_relation_plan(
                        relations,
                        binding,
                        left_bindings,
                        domain,
                        cost_contexts.for_relation(binding),
                    )
                } else {
                    None
                };
                let cardinality = match operator_kind {
                    RelationalJoinOperatorKind::Inner => RelationalJoinCardinality::Inner,
                    RelationalJoinOperatorKind::LeftOuter => {
                        RelationalJoinCardinality::PreserveLeft
                    }
                };
                let structural = if let Some((right_binding, right_access, right_cost)) = probe {
                    left.map(|left| CachedPlan {
                        properties: left.properties,
                        cost_breakdown: estimate_relational_join_cost(
                            left.cost_breakdown,
                            right_cost,
                            cardinality,
                            RelationalJoinRightInput::Probe,
                            RelationalJoinSelectivity::Unknown,
                        ),
                        choice: PlanChoice::JoinProbe {
                            group,
                            expr_index,
                            left_group,
                            right_binding,
                            right_access,
                        },
                    })
                } else if matches!(
                    right_input_policy,
                    RelationalCsgCmpRightInputPolicy::AllowMaterialized
                ) {
                    let right = best_plan(
                        relations,
                        memo,
                        right_group,
                        false,
                        right_input_policy,
                        implementations,
                        domain,
                        cost_contexts,
                        cache,
                    );
                    left.zip(right).map(|(left, right)| CachedPlan {
                        properties: left.properties,
                        cost_breakdown: estimate_relational_join_cost(
                            left.cost_breakdown,
                            right.cost_breakdown,
                            cardinality,
                            RelationalJoinRightInput::Materialized,
                            RelationalJoinSelectivity::Unknown,
                        ),
                        choice: PlanChoice::JoinMaterialized {
                            group,
                            expr_index,
                            left_group,
                            right_group,
                        },
                    })
                } else {
                    None
                };
                structural
                    .into_iter()
                    .chain(
                        implementations
                            .iter()
                            .filter(|implementation| {
                                Some(implementation.operator_id) == *operator_id
                                    && implementation.operator_kind == *operator_kind
                                    && implementation.predicate_ids == *predicate_ids
                                    && *left_bindings
                                        == BindingSet::from(implementation.left_binding)
                                    && right_key.bindings
                                        == BindingSet::from(implementation.right_binding)
                                    && implementation.left_access.supports_base()
                                    && implementation.right_access.supports_base()
                            })
                            .filter_map(|implementation| {
                                let properties = match implementation.algorithm {
                                    // Grace partitioning does not preserve input ordering.
                                    RelationalEquiJoinAlgorithm::Hash => {
                                        &DEFAULT_PHYSICAL_PROPERTIES
                                    }
                                    RelationalEquiJoinAlgorithm::Merge => {
                                        &implementation.left_access.properties
                                    }
                                };
                                properties
                                    .satisfies(required_properties)
                                    .then(|| CachedPlan {
                                        properties,
                                        cost_breakdown: estimate_relational_join_cost_with_contexts(
                                            estimate_relational_access_path_cost_with_context(
                                                &implementation.left_access.descriptor,
                                                cost_contexts
                                                    .for_relation(implementation.left_binding),
                                            ),
                                            estimate_relational_access_path_cost_with_context(
                                                &implementation.right_access.descriptor,
                                                cost_contexts
                                                    .for_relation(implementation.right_binding),
                                            ),
                                            cardinality,
                                            implementation.algorithm.right_input(),
                                            implementation.selectivity,
                                            cost_contexts.for_relation(implementation.left_binding),
                                            cost_contexts
                                                .for_relation(implementation.right_binding),
                                        ),
                                        choice: PlanChoice::JoinImplementation {
                                            group,
                                            expr_index,
                                            implementation,
                                        },
                                    })
                            }),
                    )
                    .min_by(|left, right| {
                        compare_plans(left, right, memo, cache, is_root_req, domain)
                    })
            }
        };
        if let Some(candidate) = candidate
            && selected.as_ref().is_none_or(|current| {
                compare_plans(&candidate, current, memo, cache, is_root_req, domain).is_lt()
            })
        {
            selected = Some(candidate);
        }
    }
    cache.insert(group, is_root_req, selected);
    selected
}

fn best_probe_relation_plan<'a>(
    relations: &'a [RelationalJoinRelation],
    binding: BindingId,
    outer_bindings: &BindingSet,
    domain: EnumerationDomain,
    context: RelationalAccessCostContext,
) -> Option<(BindingId, &'a RelationalJoinAccessPath, PlanCostBreakdown)> {
    let access = relations
        .iter()
        .find(|relation| relation.binding == binding)?
        .access_paths
        .iter()
        .filter(|access| {
            access.supports_probe() && access.required_bindings.is_subset(outer_bindings)
        })
        .min_by(|left, right| compare_probe_access_paths(left, right, domain, context))?;
    Some((
        binding,
        access,
        estimate_relational_access_path_cost_with_context(&access.descriptor, context),
    ))
}

fn compare_probe_access_paths(
    left: &RelationalJoinAccessPath,
    right: &RelationalJoinAccessPath,
    domain: EnumerationDomain,
    context: RelationalAccessCostContext,
) -> std::cmp::Ordering {
    let rows = |access: &RelationalJoinAccessPath| {
        // CSG-CMP ranks costed probes; the flat frontends rank raw estimates.
        // Preserve the distinction at the zero/one cardinality boundary.
        if domain == EnumerationDomain::CsgCmp {
            estimate_relational_access_path_cost_with_context(&access.descriptor, context)
                .estimated_rows
        } else {
            u64::try_from(access.descriptor.estimated_rows).unwrap_or(u64::MAX)
        }
    };
    estimate_relational_access_path_cost_with_context(&left.descriptor, context)
        .cost
        .cmp(&estimate_relational_access_path_cost_with_context(&right.descriptor, context).cost)
        .then_with(|| rows(left).cmp(&rows(right)))
        .then_with(|| {
            right
                .descriptor
                .unique_point
                .cmp(&left.descriptor.unique_point)
        })
        .then_with(|| {
            right
                .descriptor
                .equality_prefix_len
                .cmp(&left.descriptor.equality_prefix_len)
        })
        .then_with(|| left.descriptor.name.cmp(&right.descriptor.name))
}

#[cfg(test)]
mod connected_tests;

fn compare_plans(
    left: &CachedPlan<'_>,
    right: &CachedPlan<'_>,
    memo: &JoinMemo,
    cache: &PlanCache<'_>,
    is_root_req: bool,
    domain: EnumerationDomain,
) -> std::cmp::Ordering {
    left.cost_breakdown
        .cost
        .cmp(&right.cost_breakdown.cost)
        .then_with(|| {
            left.cost_breakdown
                .estimated_rows
                .cmp(&right.cost_breakdown.estimated_rows)
        })
        .then_with(|| {
            let mut left_key = String::new();
            let mut right_key = String::new();
            write_choice_stable_key(left.choice, memo, cache, is_root_req, domain, &mut left_key)
                .expect("writing to a string cannot fail");
            write_choice_stable_key(
                right.choice,
                memo,
                cache,
                is_root_req,
                domain,
                &mut right_key,
            )
            .expect("writing to a string cannot fail");
            left_key.cmp(&right_key)
        })
}
