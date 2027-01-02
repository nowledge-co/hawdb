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

//! Relational physical-plan construction, validation, and execution-shape derivation.
//!
//! The facade retains concrete row bindings, runtime admission, and plan execution.

#[cfg(test)]
mod tests;

use crate::field_plan::{
    projection_contains_aggregate, resolved_access_order_by, RelationalFieldPlan,
};
use crate::index_runtime::{RelationalIndexReadMode, RelationalIndexStoreReader};
use hawdb_core::{HawDBError, Result};
use hawdb_expression::BindingId;
use hawdb_optimizer::relational_sargability::{
    canonical_keyset_values_with_range, collect_conjunctive_join_equalities,
    predicate_is_covered_by_equalities, predicate_is_covered_by_range,
};
use hawdb_optimizer::{
    estimate_relational_access_path_cost_with_context, estimate_relational_join_cost_with_contexts,
    PlanCostBreakdown, RelationalAccessPathDescriptor, RelationalAccessPathKind,
    RelationalJoinCardinality, RelationalJoinCostContexts, RelationalJoinPlanningOutcome,
    RelationalJoinRightInput, RelationalJoinSelectivity, RelationalOperatorCardinalityProfile,
    RelationalOperatorId, RelationalOperatorKind,
};
use hawdb_sql::{
    RelationalSqlStageTimings, SelectStatement, SqlColumnRef, SqlJoinKind, SqlPredicate,
};
use hawdb_storage::relational::{
    RelationalIndexRangeScan, RelationalIndexScanDirection, RelationalKey,
    RelationalPrimaryKeyRange, RelationalState,
};
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

/// Borrowed binding identity used only to check executor output against its plan.
pub struct RelationalPhysicalOutputBindingRef<'a> {
    pub binding: BindingId,
    pub table: &'a str,
    pub qualifier: &'a str,
}

#[derive(Debug, Clone)]
pub enum RelationalBaseAccess {
    PrimaryKey(RelationalKey),
    PrimaryKeyIn(Vec<RelationalKey>),
    /// Clustered rows inside one bound primary-key interval, in key order.
    PrimaryKeyRange(RelationalPrimaryKeyRange),
    Index {
        name: String,
        scan: RelationalIndexRangeScan,
    },
    IndexIn {
        name: String,
        prefixes: Vec<RelationalKey>,
    },
    FullScan,
}

#[derive(Debug, Clone)]
pub enum RelationalJoinAccess {
    PrimaryKey(Vec<(String, SqlColumnRef)>),
    Index {
        name: String,
        columns: Vec<(String, SqlColumnRef)>,
    },
    FullScan,
}

#[derive(Debug, Clone)]
pub struct RelationalAccessCandidate {
    pub descriptor: RelationalAccessPathDescriptor,
    pub access: RelationalBaseAccess,
}

#[derive(Debug, Clone)]
pub struct RelationalJoinAccessCandidate {
    pub descriptor: RelationalAccessPathDescriptor,
    pub access: RelationalJoinAccess,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PreparedRelationalJoinSelection {
    pub base_binding: BindingId,
    pub join_bindings: Vec<BindingId>,
    pub cost_breakdown: PlanCostBreakdown,
}

#[derive(Debug, Clone)]
pub enum RelationalPhysicalAccess {
    Base(RelationalAccessCandidate),
    Probe(RelationalJoinAccessCandidate),
}

impl RelationalPhysicalAccess {
    pub fn descriptor(&self) -> &RelationalAccessPathDescriptor {
        match self {
            Self::Base(access) => &access.descriptor,
            Self::Probe(access) => &access.descriptor,
        }
    }

    pub fn descriptor_mut(&mut self) -> &mut RelationalAccessPathDescriptor {
        match self {
            Self::Base(access) => &mut access.descriptor,
            Self::Probe(access) => &mut access.descriptor,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RelationalPhysicalOutputBinding {
    pub binding: BindingId,
    pub table: String,
    pub qualifier: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RelationalPhysicalOutputSchema {
    pub bindings: Arc<[RelationalPhysicalOutputBinding]>,
}

impl RelationalPhysicalOutputSchema {
    pub fn relation(binding: BindingId, table: &str, qualifier: &str) -> Self {
        Self {
            bindings: Arc::from([RelationalPhysicalOutputBinding {
                binding,
                table: table.to_string(),
                qualifier: qualifier.to_string(),
            }]),
        }
    }

    pub fn join(left: &Self, right: &Self) -> Result<Self> {
        let mut bindings =
            Vec::with_capacity(left.bindings.len().saturating_add(right.bindings.len()));
        bindings.extend(left.bindings.iter().cloned());
        bindings.extend(right.bindings.iter().cloned());
        let mut seen = BTreeSet::new();
        if let Some(duplicate) = bindings
            .iter()
            .find_map(|binding| (!seen.insert(binding.binding)).then_some(binding.binding))
        {
            return Err(HawDBError::Execution(format!(
                "physical join output schema repeats binding {}",
                duplicate.get()
            )));
        }
        Ok(Self {
            bindings: bindings.into(),
        })
    }

    pub fn ensure_matches<'a>(
        &self,
        bindings: impl Iterator<Item = RelationalPhysicalOutputBindingRef<'a>>,
    ) -> Result<()> {
        let mut expected = self.bindings.iter();
        let mut actual_count = 0usize;
        let mut first_mismatch = None;
        for actual in bindings {
            actual_count += 1;
            if first_mismatch.is_none()
                && let Some(expected_binding) = expected.next()
                && (expected_binding.binding != actual.binding
                    || expected_binding.table != actual.table
                    || expected_binding.qualifier != actual.qualifier)
            {
                first_mismatch = Some((expected_binding, actual));
            }
        }
        if self.bindings.len() != actual_count {
            return Err(HawDBError::Execution(format!(
                "physical join output schema has {} bindings but executor produced {}",
                self.bindings.len(),
                actual_count
            )));
        }
        if let Some((expected, actual)) = first_mismatch {
            return Err(HawDBError::Execution(format!(
                "physical join output schema binding {} is {}, but executor produced {}",
                expected.binding.get(),
                expected.qualifier,
                actual.qualifier
            )));
        }
        Ok(())
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RelationalPhysicalJoinAlgorithm {
    Probe,
    BatchedIndex,
    Merge,
    Hash,
    Materialized,
}

#[derive(Debug, Clone)]
pub struct RelationalEquiJoinKeys {
    pub columns: Vec<(String, SqlColumnRef)>,
}

#[derive(Debug, Clone)]
pub struct RelationalPhysicalRelation {
    pub binding: BindingId,
    pub table: String,
    pub qualifier: String,
    pub access: RelationalPhysicalAccess,
    pub output_schema: RelationalPhysicalOutputSchema,
    pub pushed_predicates: Vec<SqlPredicate>,
}

impl RelationalPhysicalRelation {
    pub fn new(
        binding: BindingId,
        table: String,
        qualifier: String,
        access: RelationalPhysicalAccess,
    ) -> Self {
        let output_schema = RelationalPhysicalOutputSchema::relation(binding, &table, &qualifier);
        Self {
            binding,
            table,
            qualifier,
            access,
            output_schema,
            pushed_predicates: Vec::new(),
        }
    }

    pub fn supports_batched_index_probe(&self) -> bool {
        matches!(
            &self.access,
            RelationalPhysicalAccess::Probe(candidate)
                if matches!(
                    candidate.access,
                    RelationalJoinAccess::PrimaryKey(_) | RelationalJoinAccess::Index { .. }
                )
        )
    }
}

#[derive(Debug, Clone)]
pub enum RelationalPhysicalJoinNode {
    Relation(RelationalPhysicalRelation),
    Join {
        operator_id: RelationalOperatorId,
        kind: SqlJoinKind,
        algorithm: RelationalPhysicalJoinAlgorithm,
        equi_join_keys: Option<RelationalEquiJoinKeys>,
        selectivity: RelationalJoinSelectivity,
        predicates: Vec<SqlPredicate>,
        left: Box<Self>,
        right: Box<Self>,
        output_schema: RelationalPhysicalOutputSchema,
    },
}

pub struct RelationalPhysicalJoinSpec {
    pub operator_id: RelationalOperatorId,
    pub kind: SqlJoinKind,
    pub algorithm: RelationalPhysicalJoinAlgorithm,
    pub equi_join_keys: Option<RelationalEquiJoinKeys>,
    pub selectivity: RelationalJoinSelectivity,
    pub predicates: Vec<SqlPredicate>,
}

impl RelationalPhysicalJoinNode {
    fn visit_costs(
        &self,
        cost_contexts: &RelationalJoinCostContexts,
        visit: &mut impl FnMut(&Self, PlanCostBreakdown) -> Result<()>,
    ) -> Result<PlanCostBreakdown> {
        let cost = match self {
            Self::Relation(relation) => estimate_relational_access_path_cost_with_context(
                relation.access.descriptor(),
                cost_contexts.for_relation(relation.binding),
            ),
            Self::Join {
                kind,
                algorithm,
                selectivity,
                left,
                right,
                ..
            } => estimate_relational_join_cost_with_contexts(
                left.visit_costs(cost_contexts, visit)?,
                right.visit_costs(cost_contexts, visit)?,
                match kind {
                    SqlJoinKind::Inner => RelationalJoinCardinality::Inner,
                    SqlJoinKind::Left => RelationalJoinCardinality::PreserveLeft,
                },
                match algorithm {
                    RelationalPhysicalJoinAlgorithm::Probe
                    | RelationalPhysicalJoinAlgorithm::BatchedIndex => {
                        RelationalJoinRightInput::Probe
                    }
                    RelationalPhysicalJoinAlgorithm::Merge => RelationalJoinRightInput::Merge,
                    RelationalPhysicalJoinAlgorithm::Hash => RelationalJoinRightInput::Hash,
                    RelationalPhysicalJoinAlgorithm::Materialized => {
                        RelationalJoinRightInput::Materialized
                    }
                },
                *selectivity,
                // Hash is validated to have two relation inputs. Other
                // algorithms do not perform resident locator re-fetches.
                cost_contexts.for_relation(left.first_relation().binding),
                cost_contexts.for_relation(right.first_relation().binding),
            ),
        };
        visit(self, cost)?;
        Ok(cost)
    }

    pub fn relation(
        binding: BindingId,
        table: String,
        qualifier: String,
        access: RelationalPhysicalAccess,
    ) -> Self {
        Self::Relation(RelationalPhysicalRelation::new(
            binding, table, qualifier, access,
        ))
    }

    pub fn apply_index_coverage(
        &mut self,
        state: &RelationalState,
        fields: &RelationalFieldPlan,
    ) -> Result<()> {
        match self {
            Self::Relation(relation) => {
                let descriptor = relation.access.descriptor_mut();
                if descriptor.kind != RelationalAccessPathKind::Index {
                    return Ok(());
                }
                let schema = state.table_schema(&relation.table).ok_or_else(|| {
                    HawDBError::Semantic(format!("unknown relational table {}", relation.table))
                })?;
                fields.apply_access_coverage(descriptor, &relation.table, schema)
            }
            Self::Join { left, right, .. } => {
                left.apply_index_coverage(state, fields)?;
                right.apply_index_coverage(state, fields)
            }
        }
    }

    pub fn push_down_single_table_predicates(
        &mut self,
        selection: &SqlPredicate,
        state: &RelationalState,
    ) {
        self.clear_pushed_predicates();
        let mut leaves = Vec::new();
        self.collect_leaf_pushdown_targets(false, state, &mut leaves);
        if leaves.len() <= 1 {
            return;
        }
        let mut conjuncts = Vec::new();
        split_conjuncts(selection, &mut conjuncts);
        let mut pushed_by_binding =
            std::collections::BTreeMap::<BindingId, Vec<SqlPredicate>>::new();
        for conjunct in conjuncts {
            if !is_pushdown_safe_predicate(conjunct) {
                continue;
            }
            let mut columns = Vec::new();
            collect_predicate_columns(conjunct, &mut columns);
            if columns.is_empty() {
                continue;
            }
            let mut target: Option<(BindingId, bool)> = None;
            let mut valid = true;
            for column in &columns {
                let mut matched: Option<(BindingId, bool)> = None;
                for leaf in &leaves {
                    if column.qualifier.as_deref().is_some_and(|qualifier| {
                        qualifier != leaf.qualifier && qualifier != leaf.table
                    }) {
                        continue;
                    }
                    if leaf.schema.column_position(&column.name).is_some() {
                        if matched.is_some() {
                            valid = false;
                            break;
                        }
                        matched = Some((leaf.binding, leaf.under_left_join_right));
                    }
                }
                if !valid {
                    break;
                }
                let Some(found) = matched else {
                    valid = false;
                    break;
                };
                match target {
                    None => target = Some(found),
                    Some(existing) if existing.0 == found.0 => {}
                    Some(_) => {
                        valid = false;
                        break;
                    }
                }
            }
            if valid
                && let Some((binding, under_left_join_right)) = target
                && !under_left_join_right
            {
                pushed_by_binding
                    .entry(binding)
                    .or_default()
                    .push(conjunct.clone());
            }
        }
        if !pushed_by_binding.is_empty() {
            self.apply_pushed_predicates(&mut pushed_by_binding);
        }
    }

    fn clear_pushed_predicates(&mut self) {
        match self {
            Self::Relation(relation) => relation.pushed_predicates.clear(),
            Self::Join { left, right, .. } => {
                left.clear_pushed_predicates();
                right.clear_pushed_predicates();
            }
        }
    }

    fn collect_leaf_pushdown_targets<'a>(
        &'a self,
        under_left_join_right: bool,
        state: &'a RelationalState,
        leaves: &mut Vec<LeafPushdownTarget<'a>>,
    ) {
        match self {
            Self::Relation(relation) => {
                if let Some(schema) = state.table_schema(&relation.table) {
                    leaves.push(LeafPushdownTarget {
                        binding: relation.binding,
                        table: relation.table.as_str(),
                        qualifier: relation.qualifier.as_str(),
                        schema,
                        under_left_join_right,
                    });
                }
            }
            Self::Join {
                kind, left, right, ..
            } => {
                left.collect_leaf_pushdown_targets(under_left_join_right, state, leaves);
                let right_under_left = under_left_join_right || *kind == SqlJoinKind::Left;
                right.collect_leaf_pushdown_targets(right_under_left, state, leaves);
            }
        }
    }

    fn apply_pushed_predicates(
        &mut self,
        pushed_by_binding: &mut std::collections::BTreeMap<BindingId, Vec<SqlPredicate>>,
    ) {
        match self {
            Self::Relation(relation) => {
                if let Some(predicates) = pushed_by_binding.remove(&relation.binding) {
                    relation.pushed_predicates = predicates;
                }
            }
            Self::Join { left, right, .. } => {
                left.apply_pushed_predicates(pushed_by_binding);
                right.apply_pushed_predicates(pushed_by_binding);
            }
        }
    }

    pub fn join(
        operator_id: RelationalOperatorId,
        kind: SqlJoinKind,
        predicates: Vec<SqlPredicate>,
        left: Self,
        right: Self,
    ) -> Result<Self> {
        let algorithm = match &right {
            Self::Relation(relation) if relation.supports_batched_index_probe() => {
                RelationalPhysicalJoinAlgorithm::BatchedIndex
            }
            Self::Relation(_) => RelationalPhysicalJoinAlgorithm::Probe,
            Self::Join { .. } => RelationalPhysicalJoinAlgorithm::Materialized,
        };
        Self::join_with_algorithm(
            RelationalPhysicalJoinSpec {
                operator_id,
                kind,
                algorithm,
                equi_join_keys: None,
                selectivity: RelationalJoinSelectivity::Unknown,
                predicates,
            },
            left,
            right,
        )
    }

    pub fn merge_join(
        operator_id: RelationalOperatorId,
        predicates: Vec<SqlPredicate>,
        equi_join_keys: RelationalEquiJoinKeys,
        selectivity: RelationalJoinSelectivity,
        left: Self,
        right: Self,
    ) -> Result<Self> {
        Self::join_with_algorithm(
            RelationalPhysicalJoinSpec {
                operator_id,
                kind: SqlJoinKind::Inner,
                algorithm: RelationalPhysicalJoinAlgorithm::Merge,
                equi_join_keys: Some(equi_join_keys),
                selectivity,
                predicates,
            },
            left,
            right,
        )
    }

    pub fn hash_join(
        operator_id: RelationalOperatorId,
        kind: SqlJoinKind,
        predicates: Vec<SqlPredicate>,
        equi_join_keys: RelationalEquiJoinKeys,
        selectivity: RelationalJoinSelectivity,
        left: Self,
        right: Self,
    ) -> Result<Self> {
        Self::join_with_algorithm(
            RelationalPhysicalJoinSpec {
                operator_id,
                kind,
                algorithm: RelationalPhysicalJoinAlgorithm::Hash,
                equi_join_keys: Some(equi_join_keys),
                selectivity,
                predicates,
            },
            left,
            right,
        )
    }

    pub fn join_with_algorithm(
        spec: RelationalPhysicalJoinSpec,
        left: Self,
        right: Self,
    ) -> Result<Self> {
        let RelationalPhysicalJoinSpec {
            operator_id,
            kind,
            algorithm,
            equi_join_keys,
            selectivity,
            predicates,
        } = spec;
        let output_schema =
            RelationalPhysicalOutputSchema::join(left.output_schema(), right.output_schema())?;
        Ok(Self::Join {
            operator_id,
            kind,
            algorithm,
            equi_join_keys,
            selectivity,
            predicates,
            left: Box::new(left),
            right: Box::new(right),
            output_schema,
        })
    }

    pub fn output_schema(&self) -> &RelationalPhysicalOutputSchema {
        match self {
            Self::Relation(relation) => &relation.output_schema,
            Self::Join { output_schema, .. } => output_schema,
        }
    }

    pub fn first_relation(&self) -> &RelationalPhysicalRelation {
        match self {
            Self::Relation(relation) => relation,
            Self::Join { left, .. } => left.first_relation(),
        }
    }

    pub fn visit_relations<'a>(&'a self, visit: &mut impl FnMut(&'a RelationalPhysicalRelation)) {
        match self {
            Self::Relation(relation) => visit(relation),
            Self::Join { left, right, .. } => {
                left.visit_relations(visit);
                right.visit_relations(visit);
            }
        }
    }

    pub fn relation_count(&self) -> usize {
        let mut count = 0usize;
        self.visit_relations(&mut |_| count = count.saturating_add(1));
        count
    }

    pub fn visit_join_right_relations<'a>(
        &'a self,
        visit: &mut impl FnMut(&'a RelationalPhysicalRelation),
    ) {
        if let Self::Join { left, right, .. } = self {
            left.visit_join_right_relations(visit);
            right.visit_join_right_relations(visit);
            visit(right.first_relation());
        }
    }

    pub fn materialized_right_count(&self) -> usize {
        match self {
            Self::Relation(_) => 0,
            Self::Join {
                algorithm,
                left,
                right,
                ..
            } => usize::from(matches!(
                algorithm,
                RelationalPhysicalJoinAlgorithm::Merge
                    | RelationalPhysicalJoinAlgorithm::Hash
                    | RelationalPhysicalJoinAlgorithm::Materialized
            ))
            .saturating_add(left.materialized_right_count())
            .saturating_add(right.materialized_right_count()),
        }
    }

    pub fn batched_probe_depth(&self) -> usize {
        match self {
            Self::Relation(_) => 0,
            Self::Join {
                algorithm,
                left,
                right,
                ..
            } => usize::from(*algorithm == RelationalPhysicalJoinAlgorithm::BatchedIndex)
                .saturating_add(left.batched_probe_depth())
                .saturating_add(right.batched_probe_depth()),
        }
    }

    pub fn validate(&self) -> Result<()> {
        match self {
            Self::Relation(relation) => {
                if !output_schema_matches_relation(&relation.output_schema, relation) {
                    return Err(HawDBError::Execution(format!(
                        "physical relation {} has an inconsistent output schema",
                        relation.qualifier
                    )));
                }
                Ok(())
            }
            Self::Join {
                kind,
                algorithm,
                equi_join_keys,
                left,
                right,
                output_schema,
                ..
            } => {
                left.validate()?;
                right.validate()?;
                let expected_algorithm = match right.as_ref() {
                    Self::Relation(relation) if relation.supports_batched_index_probe() => {
                        RelationalPhysicalJoinAlgorithm::BatchedIndex
                    }
                    Self::Relation(_) => RelationalPhysicalJoinAlgorithm::Probe,
                    Self::Join { .. } => RelationalPhysicalJoinAlgorithm::Materialized,
                };
                match algorithm {
                    RelationalPhysicalJoinAlgorithm::Merge => {
                        if *kind != SqlJoinKind::Inner {
                            return Err(HawDBError::Execution(
                                "merge join supports inner joins only".to_string(),
                            ));
                        }
                        let (Self::Relation(left), Self::Relation(right)) =
                            (left.as_ref(), right.as_ref())
                        else {
                            return Err(HawDBError::Execution(
                                "merge join requires two relation inputs".to_string(),
                            ));
                        };
                        if !matches!(
                            left.access,
                            RelationalPhysicalAccess::Base(RelationalAccessCandidate {
                                access: RelationalBaseAccess::Index { .. },
                                ..
                            })
                        ) || !matches!(
                            right.access,
                            RelationalPhysicalAccess::Base(RelationalAccessCandidate {
                                access: RelationalBaseAccess::Index { .. },
                                ..
                            })
                        ) || equi_join_keys
                            .as_ref()
                            .is_none_or(|keys| keys.columns.is_empty())
                        {
                            return Err(HawDBError::Execution(
                                "merge join has incompatible ordered inputs".to_string(),
                            ));
                        }
                    }
                    RelationalPhysicalJoinAlgorithm::Hash => {
                        if !matches!(kind, SqlJoinKind::Inner | SqlJoinKind::Left) {
                            return Err(HawDBError::Execution(
                                "hash join supports inner and left joins only".to_string(),
                            ));
                        }
                        let (Self::Relation(left), Self::Relation(right)) =
                            (left.as_ref(), right.as_ref())
                        else {
                            return Err(HawDBError::Execution(
                                "hash join requires two relation inputs".to_string(),
                            ));
                        };
                        let right_compatible = match kind {
                            SqlJoinKind::Inner => {
                                matches!(right.access, RelationalPhysicalAccess::Base(_))
                            }
                            SqlJoinKind::Left => matches!(
                                right.access,
                                RelationalPhysicalAccess::Base(RelationalAccessCandidate {
                                    access: RelationalBaseAccess::FullScan,
                                    ..
                                })
                            ),
                        };
                        if !matches!(left.access, RelationalPhysicalAccess::Base(_))
                            || !right_compatible
                            || equi_join_keys
                                .as_ref()
                                .is_none_or(|keys| keys.columns.is_empty())
                        {
                            return Err(HawDBError::Execution(
                                "hash join has incompatible build input".to_string(),
                            ));
                        }
                    }
                    _ if *algorithm != expected_algorithm || equi_join_keys.is_some() => {
                        return Err(HawDBError::Execution(
                            "physical join algorithm disagrees with its right input".to_string(),
                        ));
                    }
                    _ => {}
                }
                if !output_schema_matches_join(
                    output_schema,
                    left.output_schema(),
                    right.output_schema(),
                )? {
                    return Err(HawDBError::Execution(
                        "physical join has an inconsistent output schema".to_string(),
                    ));
                }
                Ok(())
            }
        }
    }
}

#[derive(Debug, Clone)]
pub struct RelationalPhysicalJoinPlan {
    pub root: RelationalPhysicalJoinNode,
    pub cost_breakdown: PlanCostBreakdown,
    pub output_schema: RelationalPhysicalOutputSchema,
}

impl RelationalPhysicalJoinPlan {
    pub fn new(root: RelationalPhysicalJoinNode, cost_breakdown: PlanCostBreakdown) -> Self {
        let output_schema = root.output_schema().clone();
        Self {
            root,
            cost_breakdown,
            output_schema,
        }
    }

    pub fn validate(&self) -> Result<()> {
        self.root.validate()?;
        if self.output_schema != *self.root.output_schema() {
            return Err(HawDBError::Execution(
                "physical join plan has an inconsistent root output schema".to_string(),
            ));
        }
        Ok(())
    }

    pub fn apply_index_coverage(
        &mut self,
        state: &RelationalState,
        fields: &RelationalFieldPlan,
    ) -> Result<()> {
        self.apply_index_coverage_with_cost_contexts(
            state,
            fields,
            &RelationalJoinCostContexts::default(),
        )
    }

    pub fn apply_index_coverage_with_cost_contexts(
        &mut self,
        state: &RelationalState,
        fields: &RelationalFieldPlan,
        cost_contexts: &RelationalJoinCostContexts,
    ) -> Result<()> {
        self.root.apply_index_coverage(state, fields)?;
        self.cost_breakdown = self.root.visit_costs(cost_contexts, &mut |_, _| Ok(()))?;
        Ok(())
    }
}

#[derive(Debug)]
pub struct PreparedRelationalAccessPlan {
    pub base_access: RelationalAccessCandidate,
    pub join_accesses: Vec<RelationalJoinAccessCandidate>,
    pub join_selection: Option<PreparedRelationalJoinSelection>,
    pub physical_join_plan: Option<RelationalPhysicalJoinPlan>,
}

pub fn merge_join_inputs(
    state: &RelationalState,
    base: &RelationalAccessCandidate,
    right: &RelationalJoinAccessCandidate,
    right_table: &str,
) -> Option<(RelationalAccessCandidate, RelationalEquiJoinKeys)> {
    let RelationalBaseAccess::Index { scan, .. } = &base.access else {
        return None;
    };
    let RelationalJoinAccess::Index { columns, .. } = &right.access else {
        return None;
    };
    if columns.is_empty()
        || base.descriptor.kind != RelationalAccessPathKind::Index
        || base.descriptor.reverse_order
        || scan.direction != RelationalIndexScanDirection::Forward
        || right.descriptor.kind != RelationalAccessPathKind::Index
        || right.descriptor.reverse_order
        || right.descriptor.index_columns.len() < columns.len()
        || right.descriptor.index_columns[..columns.len()]
            != columns
                .iter()
                .map(|(column, _)| column.clone())
                .collect::<Vec<_>>()
    {
        return None;
    }
    let left_columns = columns
        .iter()
        .map(|(_, column)| column.name.clone())
        .collect::<Vec<_>>();
    let left_order_start = base.descriptor.equality_prefix_len;
    if base.descriptor.index_columns.len() < left_order_start.saturating_add(left_columns.len())
        || base.descriptor.index_columns[left_order_start..]
            .iter()
            .take(left_columns.len())
            .ne(left_columns.iter())
    {
        return None;
    }
    let right_base = materialized_join_index_access(state, right, right_table)?;
    Some((
        right_base,
        RelationalEquiJoinKeys {
            columns: columns.clone(),
        },
    ))
}

pub fn materialized_join_index_access(
    state: &RelationalState,
    right: &RelationalJoinAccessCandidate,
    right_table: &str,
) -> Option<RelationalAccessCandidate> {
    let RelationalJoinAccess::Index { name, columns } = &right.access else {
        return None;
    };
    Some(RelationalAccessCandidate {
        descriptor: RelationalAccessPathDescriptor {
            kind: RelationalAccessPathKind::Index,
            name: name.clone(),
            index_columns: right.descriptor.index_columns.clone(),
            access_columns: BTreeSet::new(),
            equality_prefix_len: 0,
            order_prefix_len: columns.len(),
            exclusive_range: false,
            range: None,
            reverse_order: false,
            unique_point: false,
            covering: right.descriptor.covering,
            requires_row_fetch: right.descriptor.requires_row_fetch,
            estimated_rows: state.row_count(right_table).max(1),
        },
        access: RelationalBaseAccess::Index {
            name: name.clone(),
            scan: RelationalIndexRangeScan {
                bounds: Default::default(),
                prefix: RelationalKey(Vec::new()),
                exclusive_bound: None,
                direction: RelationalIndexScanDirection::Forward,
            },
        },
    })
}

pub fn hash_join_equi_keys(
    predicate: &SqlPredicate,
    right_table: &str,
    right_qualifier: &str,
) -> Option<RelationalEquiJoinKeys> {
    let mut columns = BTreeMap::new();
    collect_conjunctive_join_equalities(predicate, right_table, right_qualifier, &mut columns);
    if columns.is_empty() {
        return None;
    }
    Some(RelationalEquiJoinKeys {
        columns: columns.into_iter().collect(),
    })
}

pub fn hash_join_inputs(
    predicate: &SqlPredicate,
    right: &RelationalJoinAccessCandidate,
    right_table: &str,
    right_qualifier: &str,
) -> Option<(RelationalAccessCandidate, RelationalEquiJoinKeys)> {
    if !matches!(right.access, RelationalJoinAccess::FullScan) {
        return None;
    }
    let keys = hash_join_equi_keys(predicate, right_table, right_qualifier)?;
    Some((
        RelationalAccessCandidate {
            descriptor: right.descriptor.clone(),
            access: RelationalBaseAccess::FullScan,
        },
        keys,
    ))
}

pub fn materialized_equi_join_selectivity<R: RelationalIndexStoreReader>(
    state: &RelationalState,
    index_read_mode: RelationalIndexReadMode<'_, R>,
    left: &RelationalPhysicalJoinNode,
    right: &RelationalPhysicalJoinNode,
    keys: &RelationalEquiJoinKeys,
) -> RelationalJoinSelectivity {
    let (RelationalPhysicalJoinNode::Relation(left), RelationalPhysicalJoinNode::Relation(right)) =
        (left, right)
    else {
        return RelationalJoinSelectivity::Unknown;
    };
    let left_columns = keys
        .columns
        .iter()
        .map(|(_, column)| column.name.clone())
        .collect::<Vec<_>>();
    let right_columns = keys
        .columns
        .iter()
        .map(|(column, _)| column.clone())
        .collect::<Vec<_>>();
    RelationalJoinSelectivity::equi_join(
        relational_join_distinct_values(state, index_read_mode, left, &left_columns),
        relational_join_distinct_values(state, index_read_mode, right, &right_columns),
    )
}

pub fn relational_join_distinct_values<R: RelationalIndexStoreReader>(
    state: &RelationalState,
    index_read_mode: RelationalIndexReadMode<'_, R>,
    relation: &RelationalPhysicalRelation,
    columns: &[String],
) -> Option<u64> {
    if columns.is_empty() {
        return None;
    }
    let schema = state.table_schema(&relation.table)?;
    let requested_columns = columns.iter().collect::<BTreeSet<_>>();
    // Planning must not scan relational rows to manufacture NDV. Use a fresh
    // persisted prefix statistic when available, or the exact cardinality of
    // a complete non-null unique key; otherwise retain the cost model's
    // documented fallback.
    for definition in schema.required_index_definitions() {
        if definition.columns.len() < columns.len()
            || definition.columns[..columns.len()]
                .iter()
                .collect::<BTreeSet<_>>()
                != requested_columns
        {
            continue;
        }
        if let Some(statistics) =
            index_read_mode.probe_statistics(&relation.table, &definition.name, columns.len())
        {
            return Some(statistics.distinct_non_null_values);
        }
        let complete_non_null_unique_key = definition.predicate.is_none()
            && definition.role.is_unique()
            && definition.columns.len() == columns.len()
            && columns.iter().all(|column| {
                schema
                    .column_position(column)
                    .is_some_and(|position| !schema.columns[position].nullable)
            });
        if complete_non_null_unique_key {
            return Some(u64::try_from(state.row_count(&relation.table)).unwrap_or(u64::MAX));
        }
    }
    None
}

impl PreparedRelationalAccessPlan {
    pub fn apply_physical_index_coverage(
        &mut self,
        state: &RelationalState,
        fields: &RelationalFieldPlan,
    ) -> Result<()> {
        self.apply_physical_index_coverage_with_cost_contexts(
            state,
            fields,
            &RelationalJoinCostContexts::default(),
        )
    }

    pub fn apply_physical_index_coverage_with_cost_contexts(
        &mut self,
        state: &RelationalState,
        fields: &RelationalFieldPlan,
        cost_contexts: &RelationalJoinCostContexts,
    ) -> Result<()> {
        self.physical_join_plan
            .as_mut()
            .ok_or_else(|| {
                HawDBError::Execution(
                    "cannot apply relational index coverage before physical planning".to_string(),
                )
            })?
            .apply_index_coverage_with_cost_contexts(state, fields, cost_contexts)
    }

    pub fn finalize_physical_join_plan<R: RelationalIndexStoreReader>(
        &mut self,
        statement: &SelectStatement,
        state: &RelationalState,
        index_read_mode: RelationalIndexReadMode<'_, R>,
    ) -> Result<()> {
        self.finalize_physical_join_plan_with_cost_contexts(
            statement,
            state,
            index_read_mode,
            &RelationalJoinCostContexts::default(),
        )
    }

    pub fn finalize_physical_join_plan_with_cost_contexts<R: RelationalIndexStoreReader>(
        &mut self,
        statement: &SelectStatement,
        state: &RelationalState,
        index_read_mode: RelationalIndexReadMode<'_, R>,
        cost_contexts: &RelationalJoinCostContexts,
    ) -> Result<()> {
        if self.physical_join_plan.is_some() {
            if let Some(plan) = self.physical_join_plan.as_mut()
                && plan.root.relation_count() > 1
                && let Some(selection) = statement.selection.as_ref()
            {
                plan.root
                    .push_down_single_table_predicates(selection, state);
            }
            return Ok(());
        }
        if matches!(
            index_read_mode,
            RelationalIndexReadMode::Materialized | RelationalIndexReadMode::Shadow(_)
        ) && self.join_selection.is_none()
            && statement.joins.len() == 1
            && statement.joins[0].kind == SqlJoinKind::Inner
            && let Some((right_access, merge_keys)) = merge_join_inputs(
                state,
                &self.base_access,
                &self.join_accesses[0],
                &statement.joins[0].table.name,
            )
        {
            let base_qualifier = statement
                .from_alias
                .as_deref()
                .unwrap_or(statement.from_table().name.as_str());
            let join = &statement.joins[0];
            let right_qualifier = join.alias.as_deref().unwrap_or(join.table.name.as_str());
            let left = RelationalPhysicalJoinNode::relation(
                BindingId::new(0),
                statement.from_table().name.clone(),
                base_qualifier.to_string(),
                RelationalPhysicalAccess::Base(self.base_access.clone()),
            );
            let right = RelationalPhysicalJoinNode::relation(
                BindingId::new(1),
                join.table.name.clone(),
                right_qualifier.to_string(),
                RelationalPhysicalAccess::Base(right_access),
            );
            let selectivity = materialized_equi_join_selectivity(
                state,
                index_read_mode,
                &left,
                &right,
                &merge_keys,
            );
            let mut root = RelationalPhysicalJoinNode::merge_join(
                RelationalOperatorId::from_plan_index(1),
                vec![join.on.clone()],
                merge_keys,
                selectivity,
                left,
                right,
            )?;
            if let Some(selection) = statement.selection.as_ref() {
                root.push_down_single_table_predicates(selection, state);
            }
            let cost = root.visit_costs(cost_contexts, &mut |_, _| Ok(()))?;
            self.physical_join_plan = Some(RelationalPhysicalJoinPlan::new(root, cost));
            return Ok(());
        }
        if self.join_selection.is_none()
            && statement.joins.len() == 1
            && matches!(
                statement.joins[0].kind,
                SqlJoinKind::Inner | SqlJoinKind::Left
            )
            && let join = &statement.joins[0]
            && let Some((right_access, equi_join_keys)) = hash_join_inputs(
                &join.on,
                &self.join_accesses[0],
                &join.table.name,
                join.alias.as_deref().unwrap_or(join.table.name.as_str()),
            )
        {
            let base_qualifier = statement
                .from_alias
                .as_deref()
                .unwrap_or(statement.from_table().name.as_str());
            let right_qualifier = join.alias.as_deref().unwrap_or(join.table.name.as_str());
            let left = RelationalPhysicalJoinNode::relation(
                BindingId::new(0),
                statement.from_table().name.clone(),
                base_qualifier.to_string(),
                RelationalPhysicalAccess::Base(self.base_access.clone()),
            );
            let right = RelationalPhysicalJoinNode::relation(
                BindingId::new(1),
                join.table.name.clone(),
                right_qualifier.to_string(),
                RelationalPhysicalAccess::Base(right_access),
            );
            let selectivity = materialized_equi_join_selectivity(
                state,
                index_read_mode,
                &left,
                &right,
                &equi_join_keys,
            );
            let mut root = RelationalPhysicalJoinNode::hash_join(
                RelationalOperatorId::from_plan_index(1),
                join.kind,
                vec![join.on.clone()],
                equi_join_keys,
                selectivity,
                left,
                right,
            )?;
            if let Some(selection) = statement.selection.as_ref() {
                root.push_down_single_table_predicates(selection, state);
            }
            let cost = root.visit_costs(cost_contexts, &mut |_, _| Ok(()))?;
            self.physical_join_plan = Some(RelationalPhysicalJoinPlan::new(root, cost));
            return Ok(());
        }
        let selection = self.join_selection.as_ref();
        let base_binding = selection.map_or(BindingId::new(0), |selection| selection.base_binding);
        let base_qualifier = statement
            .from_alias
            .as_deref()
            .unwrap_or(statement.from_table().name.as_str());
        let base_access = if statement.joins.is_empty() {
            RelationalAccessCandidate {
                descriptor: self.base_access.descriptor.clone(),
                access: std::mem::replace(
                    &mut self.base_access.access,
                    RelationalBaseAccess::FullScan,
                ),
            }
        } else {
            self.base_access.clone()
        };
        let mut root = RelationalPhysicalJoinNode::relation(
            base_binding,
            statement.from_table().name.clone(),
            base_qualifier.to_string(),
            RelationalPhysicalAccess::Base(base_access),
        );
        for (index, (join, access)) in statement.joins.iter().zip(&self.join_accesses).enumerate() {
            let binding = if let Some(selection) = selection {
                *selection.join_bindings.get(index).ok_or_else(|| {
                    HawDBError::Execution(format!(
                        "prepared relational join selection has no binding for join {}",
                        index.saturating_add(1)
                    ))
                })?
            } else {
                let binding = u32::try_from(index.saturating_add(1)).map_err(|_| {
                    HawDBError::Execution(
                        "relational physical join plan exceeds the binding-id range".to_string(),
                    )
                })?;
                BindingId::new(binding)
            };
            let qualifier = join.alias.as_deref().unwrap_or(join.table.name.as_str());
            let right = RelationalPhysicalJoinNode::relation(
                binding,
                join.table.name.clone(),
                qualifier.to_string(),
                RelationalPhysicalAccess::Probe(access.clone()),
            );
            root = RelationalPhysicalJoinNode::join(
                RelationalOperatorId::from_plan_index(index.saturating_add(1)),
                join.kind,
                vec![join.on.clone()],
                root,
                right,
            )?;
        }
        if root.relation_count() > 1
            && let Some(selection) = statement.selection.as_ref()
        {
            root.push_down_single_table_predicates(selection, state);
        }
        let cost = root.visit_costs(cost_contexts, &mut |_, _| Ok(()))?;
        let cost_breakdown = selection.map_or(cost, |selection| selection.cost_breakdown);
        self.physical_join_plan = Some(RelationalPhysicalJoinPlan::new(root, cost_breakdown));
        Ok(())
    }

    pub fn physical_join_plan(&self) -> Result<&RelationalPhysicalJoinPlan> {
        self.physical_join_plan.as_ref().ok_or_else(|| {
            HawDBError::Execution(
                "prepared relational SELECT has no finalized physical join plan".to_string(),
            )
        })
    }

    /// Returns the active base access, reading from the single-table physical
    /// plan node when `finalize_physical_join_plan_with_cost_contexts` moved
    /// ownership there to avoid cloning `RelationalBaseAccess`.
    pub(crate) fn effective_base_access(&self) -> &RelationalBaseAccess {
        if let Some(tree) = &self.physical_join_plan
            && let RelationalPhysicalJoinNode::Relation(relation) = &tree.root
            && let RelationalPhysicalAccess::Base(candidate) = &relation.access
        {
            return &candidate.access;
        }
        &self.base_access.access
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PreparedRelationalExecutionMode {
    OrderedIndexProjection,
    StreamingProjection,
    BlockingProjection,
    Aggregate,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RelationalExecutionMemoryShape {
    /// Maximum concurrently retained executor transfer batches.
    pub pipeline_batch_count: usize,
    /// Maximum concurrently retained blocking operator states.
    pub blocking_operator_count: usize,
}

impl RelationalExecutionMemoryShape {
    pub fn estimated_bytes(self, memory: &hawdb_executor::ExecutionMemoryConfig) -> usize {
        self.pipeline_batch_count
            .saturating_mul(memory.batch_payload_bytes.get())
            .saturating_add(
                self.blocking_operator_count
                    .saturating_mul(memory.blocking_operator_bytes.get()),
            )
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PreparedRelationalExecutionDescriptor {
    /// The execution path selected during preparation. Execution must not
    /// independently infer a different path from the SQL statement.
    pub mode: PreparedRelationalExecutionMode,
    /// Plan-derived peak shape resolved against runtime memory ceilings during
    /// admission.
    pub memory_shape: RelationalExecutionMemoryShape,
}

impl PreparedRelationalExecutionDescriptor {
    pub fn prepare(
        select: &SelectStatement,
        access_plan: &PreparedRelationalAccessPlan,
    ) -> Result<Self> {
        let has_aggregate =
            select.having.is_some() || select.projection.iter().any(projection_contains_aggregate);
        let access_order_by = resolved_access_order_by(select)?;
        let ordered_index_projection = !select.order_by.is_empty()
            && select.subquery_predicate.is_none()
            && access_order_by.len() == select.order_by.len()
            && access_plan.base_access.descriptor.order_prefix_len == access_order_by.len()
            && select.joins.is_empty()
            && !select.distinct
            && !has_aggregate
            && select.group_by.is_empty()
            && predicate_is_covered_by_access(
                select.selection.as_ref(),
                &access_plan.base_access.descriptor,
                &access_order_by,
                &select.from_table().name,
                select
                    .from_alias
                    .as_deref()
                    .unwrap_or(&select.from_table().name),
            );
        // A clustered interval already yields rows in the requested key order,
        // and the streaming pipeline still evaluates every residual predicate.
        let ordered_primary_key_range = !select.order_by.is_empty()
            && access_order_by.len() == select.order_by.len()
            && access_plan.base_access.descriptor.kind == RelationalAccessPathKind::PrimaryKeyRange
            && access_plan.base_access.descriptor.order_prefix_len == access_order_by.len()
            && select.joins.is_empty()
            && !select.distinct
            && !has_aggregate
            && select.group_by.is_empty();
        let mode = if ordered_index_projection
            && access_plan.base_access.descriptor.kind == RelationalAccessPathKind::Index
            && !access_plan.base_access.descriptor.covering
        {
            PreparedRelationalExecutionMode::OrderedIndexProjection
        } else if ordered_index_projection
            && access_plan.base_access.descriptor.kind == RelationalAccessPathKind::Index
        {
            // A covering ordered index can stream projected values directly
            // from its pinned leaf entries. The locator-batch mode below is
            // specifically the base-row hydration path.
            PreparedRelationalExecutionMode::StreamingProjection
        } else if ordered_primary_key_range {
            PreparedRelationalExecutionMode::StreamingProjection
        } else if has_aggregate || !select.group_by.is_empty() {
            PreparedRelationalExecutionMode::Aggregate
        } else if !select.order_by.is_empty() || select.distinct {
            PreparedRelationalExecutionMode::BlockingProjection
        } else {
            PreparedRelationalExecutionMode::StreamingProjection
        };
        let blocking_operator_count = match mode {
            PreparedRelationalExecutionMode::OrderedIndexProjection
            | PreparedRelationalExecutionMode::StreamingProjection => 0,
            PreparedRelationalExecutionMode::BlockingProjection => {
                usize::from(select.distinct) + usize::from(!select.order_by.is_empty())
            }
            PreparedRelationalExecutionMode::Aggregate => {
                if !select.group_by.is_empty() {
                    2
                } else {
                    1
                }
            }
        }
        .saturating_add(
            access_plan
                .physical_join_plan
                .as_ref()
                .map_or(0, |tree| tree.root.materialized_right_count()),
        );
        Ok(Self {
            mode,
            memory_shape: RelationalExecutionMemoryShape {
                pipeline_batch_count: 1usize.saturating_add(
                    access_plan
                        .physical_join_plan
                        .as_ref()
                        .map_or(0, |tree| tree.root.batched_probe_depth()),
                ),
                blocking_operator_count,
            },
        })
    }
}

#[derive(Debug)]
pub struct PreparedRelationalSelect {
    pub statement: SelectStatement,
    /// Output columns in SELECT-list order, named before join planning.
    pub output_schema: hawdb_executor::QuerySchema,
    pub access_plan: PreparedRelationalAccessPlan,
    pub join_planning: RelationalJoinPlanningOutcome,
    pub execution: PreparedRelationalExecutionDescriptor,
    pub stage_timings: RelationalSqlStageTimings,
}

impl PreparedRelationalSelect {
    pub fn validate(&self) -> Result<()> {
        self.validate_with_cost_contexts(&RelationalJoinCostContexts::default())
    }

    pub fn validate_with_cost_contexts(
        &self,
        cost_contexts: &RelationalJoinCostContexts,
    ) -> Result<()> {
        validate_prepared_select_parts(
            &self.statement,
            &self.access_plan,
            &self.execution,
            cost_contexts,
        )
    }
}

pub(crate) fn validate_prepared_select_parts(
    statement: &SelectStatement,
    access_plan: &PreparedRelationalAccessPlan,
    execution: &PreparedRelationalExecutionDescriptor,
    cost_contexts: &RelationalJoinCostContexts,
) -> Result<()> {
    if statement.joins.len() != access_plan.join_accesses.len() {
        return Err(HawDBError::Execution(format!(
            "prepared relational SELECT has {} joins but {} join access paths",
            statement.joins.len(),
            access_plan.join_accesses.len()
        )));
    }
    if !base_access_matches_parts(
        &access_plan.base_access.descriptor,
        access_plan.effective_base_access(),
    ) {
        return Err(HawDBError::Execution(
            "prepared relational SELECT has an inconsistent base access path".to_string(),
        ));
    }
    if access_plan
        .join_accesses
        .iter()
        .any(|access| !join_access_matches_descriptor(access))
    {
        return Err(HawDBError::Execution(
            "prepared relational SELECT has an inconsistent join access path".to_string(),
        ));
    }
    let physical_plan = access_plan.physical_join_plan()?;
    let relation_count = physical_plan.root.relation_count();
    if relation_count != statement.joins.len().saturating_add(1) {
        return Err(HawDBError::Execution(format!(
            "physical relational join plan has {} relations for a {}-join SELECT",
            relation_count,
            statement.joins.len()
        )));
    }
    if relation_count > 1 {
        let mut seen_bindings = 0u64;
        let mut overflow_bindings: Option<BTreeSet<_>> = None;
        let mut duplicate = None;
        physical_plan.root.visit_relations(&mut |relation| {
            if !record_unique_binding(&mut seen_bindings, &mut overflow_bindings, relation.binding)
            {
                duplicate = Some(relation.binding);
            }
        });
        if let Some(binding) = duplicate {
            return Err(HawDBError::Execution(format!(
                "physical relational join plan repeats binding {}",
                binding.get()
            )));
        }
    }
    physical_plan.validate()?;
    validate_prepared_physical_join_plan_accesses(&physical_plan.root, true)?;
    validate_planned_tree_operator_cardinality_profiles_with_cost_contexts(
        physical_plan,
        cost_contexts,
    )?;
    if let Some(selection) = &access_plan.join_selection {
        if selection.join_bindings.len() != statement.joins.len() {
            return Err(HawDBError::Execution(format!(
                "prepared relational join selection has {} bindings for {} joins",
                selection.join_bindings.len(),
                statement.joins.len()
            )));
        }
        let mut bindings = BTreeSet::from([selection.base_binding]);
        if selection
            .join_bindings
            .iter()
            .any(|binding| !bindings.insert(*binding))
        {
            return Err(HawDBError::Execution(
                "prepared relational join selection contains duplicate bindings".to_string(),
            ));
        }
        let cost = selection.cost_breakdown;
        let component_total = PlanCostBreakdown::new(
            cost.estimated_rows,
            cost.cpu,
            cost.random_io,
            cost.sequential_io,
            cost.output_rows,
        )
        .cost;
        if cost.estimated_rows == 0 || cost.cost != component_total {
            return Err(HawDBError::Execution(
                "prepared relational join selection has an invalid cost breakdown".to_string(),
            ));
        }
    }
    if *execution != PreparedRelationalExecutionDescriptor::prepare(statement, access_plan)? {
        return Err(HawDBError::Execution(
            "prepared relational SELECT has an inconsistent execution descriptor".to_string(),
        ));
    }
    Ok(())
}

#[cfg_attr(not(target_arch = "wasm32"), stacksafe::stacksafe)]
pub fn validate_prepared_physical_join_plan_accesses(
    node: &RelationalPhysicalJoinNode,
    requires_base: bool,
) -> Result<()> {
    match node {
        RelationalPhysicalJoinNode::Relation(relation) => match &relation.access {
            RelationalPhysicalAccess::Base(access)
                if requires_base && base_access_matches_descriptor(access) =>
            {
                Ok(())
            }
            RelationalPhysicalAccess::Probe(access)
                if !requires_base && join_access_matches_descriptor(access) =>
            {
                Ok(())
            }
            _ => Err(HawDBError::Execution(format!(
                "physical relation {} has an invalid access role",
                relation.qualifier
            ))),
        },
        RelationalPhysicalJoinNode::Join {
            algorithm,
            predicates,
            left,
            right,
            ..
        } => {
            if predicates.is_empty() {
                return Err(HawDBError::Execution(
                    "physical join has no predicate".to_string(),
                ));
            }
            validate_prepared_physical_join_plan_accesses(left, true)?;
            validate_prepared_physical_join_plan_accesses(
                right,
                matches!(
                    algorithm,
                    RelationalPhysicalJoinAlgorithm::Merge
                        | RelationalPhysicalJoinAlgorithm::Hash
                        | RelationalPhysicalJoinAlgorithm::Materialized
                ),
            )
        }
    }
}

fn access_columns_match<'a>(
    access_columns: &BTreeSet<String>,
    columns: impl Iterator<Item = &'a str> + Clone,
) -> bool {
    columns
        .clone()
        .all(|column| access_columns.contains(column))
        && access_columns
            .iter()
            .all(|target| columns.clone().any(|column| column == target.as_str()))
}

pub fn base_access_matches_descriptor(candidate: &RelationalAccessCandidate) -> bool {
    base_access_matches_parts(&candidate.descriptor, &candidate.access)
}

pub(crate) fn base_access_matches_parts(
    descriptor: &RelationalAccessPathDescriptor,
    access: &RelationalBaseAccess,
) -> bool {
    match (&descriptor.kind, access) {
        (RelationalAccessPathKind::PrimaryKey, RelationalBaseAccess::PrimaryKey(key)) => {
            descriptor.equality_prefix_len == key.0.len()
                && access_columns_match(
                    &descriptor.access_columns,
                    descriptor.index_columns.iter().map(String::as_str),
                )
        }
        (RelationalAccessPathKind::PrimaryKey, RelationalBaseAccess::PrimaryKeyIn(keys)) => {
            descriptor.equality_prefix_len == descriptor.index_columns.len()
                && !descriptor.unique_point
                && keys
                    .iter()
                    .all(|key| key.0.len() == descriptor.equality_prefix_len)
                && access_columns_match(
                    &descriptor.access_columns,
                    descriptor.index_columns.iter().map(String::as_str),
                )
        }
        (RelationalAccessPathKind::Index, RelationalBaseAccess::Index { name, scan }) => {
            descriptor.name == *name && descriptor.equality_prefix_len == scan.prefix.0.len()
        }
        (RelationalAccessPathKind::Index, RelationalBaseAccess::IndexIn { name, prefixes }) => {
            descriptor.name == *name
                && descriptor.equality_prefix_len > 0
                && descriptor.order_prefix_len == 0
                && !descriptor.unique_point
                && prefixes
                    .iter()
                    .all(|prefix| prefix.0.len() == descriptor.equality_prefix_len)
        }
        (RelationalAccessPathKind::PrimaryKeyRange, RelationalBaseAccess::PrimaryKeyRange(_)) => {
            descriptor.equality_prefix_len < descriptor.index_columns.len()
                && !descriptor.reverse_order
        }
        (RelationalAccessPathKind::FullScan, RelationalBaseAccess::FullScan) => {
            descriptor.equality_prefix_len == 0
        }
        _ => false,
    }
}

pub fn join_access_matches_descriptor(candidate: &RelationalJoinAccessCandidate) -> bool {
    match (&candidate.descriptor.kind, &candidate.access) {
        (RelationalAccessPathKind::PrimaryKey, RelationalJoinAccess::PrimaryKey(columns)) => {
            candidate.descriptor.equality_prefix_len == columns.len()
                && access_columns_match(
                    &candidate.descriptor.access_columns,
                    columns.iter().map(|(column, _)| column.as_str()),
                )
        }
        (RelationalAccessPathKind::Index, RelationalJoinAccess::Index { name, columns }) => {
            candidate.descriptor.name == *name
                && candidate.descriptor.equality_prefix_len == columns.len()
                && access_columns_match(
                    &candidate.descriptor.access_columns,
                    columns.iter().map(|(column, _)| column.as_str()),
                )
        }
        (RelationalAccessPathKind::FullScan, RelationalJoinAccess::FullScan) => {
            candidate.descriptor.equality_prefix_len == 0
        }
        _ => false,
    }
}

pub fn planned_operator_cardinality_profiles(
    prepared: &PreparedRelationalSelect,
) -> Result<Vec<RelationalOperatorCardinalityProfile>> {
    planned_operator_cardinality_profiles_with_cost_contexts(
        prepared,
        &RelationalJoinCostContexts::default(),
    )
}

pub fn planned_operator_cardinality_profiles_with_cost_contexts(
    prepared: &PreparedRelationalSelect,
    cost_contexts: &RelationalJoinCostContexts,
) -> Result<Vec<RelationalOperatorCardinalityProfile>> {
    planned_tree_operator_cardinality_profiles_with_cost_contexts(
        prepared.access_plan.physical_join_plan()?,
        cost_contexts,
    )
}

pub fn planned_tree_operator_cardinality_profiles(
    tree: &RelationalPhysicalJoinPlan,
) -> Result<Vec<RelationalOperatorCardinalityProfile>> {
    planned_tree_operator_cardinality_profiles_with_cost_contexts(
        tree,
        &RelationalJoinCostContexts::default(),
    )
}

/// Validates operator-profile IDs, slot coverage, and join cost agreement
/// without cloning table names or access descriptors.
pub(crate) fn validate_planned_tree_operator_cardinality_profiles_with_cost_contexts(
    tree: &RelationalPhysicalJoinPlan,
    cost_contexts: &RelationalJoinCostContexts,
) -> Result<()> {
    let relation_count = tree.root.relation_count();
    let mut seen_mask = if relation_count > 0 { 1u64 } else { 0u64 };
    let mut seen_heap = (relation_count > u64::BITS as usize).then(|| {
        let mut seen = vec![false; relation_count];
        seen[0] = true;
        seen
    });
    let cost = tree.root.visit_costs(cost_contexts, &mut |node, _cost| {
        if let RelationalPhysicalJoinNode::Join { operator_id, .. } = node {
            let index = operator_id.get().checked_sub(1).ok_or_else(|| {
                HawDBError::Execution("physical join has an invalid operator id".to_string())
            })?;
            if index >= relation_count {
                return Err(HawDBError::Execution(format!(
                    "physical join operator {} is outside the plan profile",
                    operator_id.get()
                )));
            }
            if let Some(seen) = seen_heap.as_mut() {
                if seen[index] {
                    return Err(HawDBError::Execution(format!(
                        "physical join repeats operator {}",
                        operator_id.get()
                    )));
                }
                seen[index] = true;
            } else {
                let bit = 1u64 << index;
                if (seen_mask & bit) != 0 {
                    return Err(HawDBError::Execution(format!(
                        "physical join repeats operator {}",
                        operator_id.get()
                    )));
                }
                seen_mask |= bit;
            }
        }
        Ok(())
    })?;
    if cost != tree.cost_breakdown {
        return Err(HawDBError::Execution(
            "physical join operator estimates diverge from the selected join cost".to_string(),
        ));
    }
    if let Some(seen) = seen_heap {
        if let Some(index) = seen.iter().position(|present| !present) {
            return Err(HawDBError::Execution(format!(
                "physical join plan has no operator profile at index {index}"
            )));
        }
    } else {
        let expected_mask = if relation_count == u64::BITS as usize {
            u64::MAX
        } else {
            (1u64 << relation_count) - 1
        };
        if seen_mask != expected_mask {
            let index = (expected_mask & !seen_mask).trailing_zeros() as usize;
            return Err(HawDBError::Execution(format!(
                "physical join plan has no operator profile at index {index}"
            )));
        }
    }
    Ok(())
}

fn base_operator_kind(kind: RelationalAccessPathKind) -> RelationalOperatorKind {
    match kind {
        RelationalAccessPathKind::FullScan => RelationalOperatorKind::TableFullScan,
        RelationalAccessPathKind::PrimaryKey => RelationalOperatorKind::TablePointGet,
        RelationalAccessPathKind::PrimaryKeyRange => RelationalOperatorKind::TableRangeScan,
        RelationalAccessPathKind::Index => RelationalOperatorKind::IndexRangeScan,
        RelationalAccessPathKind::SearchIndex => RelationalOperatorKind::Bm25IndexScan,
    }
}

pub(crate) fn empty_access_path_descriptor() -> RelationalAccessPathDescriptor {
    RelationalAccessPathDescriptor {
        kind: RelationalAccessPathKind::FullScan,
        name: String::new(),
        index_columns: Vec::new(),
        access_columns: BTreeSet::new(),
        equality_prefix_len: 0,
        order_prefix_len: 0,
        exclusive_range: false,
        range: None,
        reverse_order: false,
        unique_point: false,
        covering: false,
        requires_row_fetch: false,
        estimated_rows: 0,
    }
}

fn record_unique_binding(
    seen_mask: &mut u64,
    overflow: &mut Option<BTreeSet<BindingId>>,
    binding: BindingId,
) -> bool {
    let id = binding.get();
    if let Some(set) = overflow.as_mut() {
        return set.insert(binding);
    }
    if id < u64::BITS {
        let bit = 1u64 << id;
        if (*seen_mask & bit) != 0 {
            return false;
        }
        *seen_mask |= bit;
        return true;
    }
    let mut set = BTreeSet::new();
    let mut bits = *seen_mask;
    while bits != 0 {
        set.insert(BindingId::new(bits.trailing_zeros()));
        bits &= bits - 1;
    }
    set.insert(binding);
    *overflow = Some(set);
    true
}

fn output_schema_matches_relation(
    output_schema: &RelationalPhysicalOutputSchema,
    relation: &RelationalPhysicalRelation,
) -> bool {
    matches!(
        output_schema.bindings.as_ref(),
        [only]
            if only.binding == relation.binding
                && only.table == relation.table
                && only.qualifier == relation.qualifier
    )
}

fn output_schema_matches_join(
    output_schema: &RelationalPhysicalOutputSchema,
    left: &RelationalPhysicalOutputSchema,
    right: &RelationalPhysicalOutputSchema,
) -> Result<bool> {
    let expected_len = left.bindings.len().saturating_add(right.bindings.len());
    let mut seen_mask = 0u64;
    let mut overflow = None;
    let mut matches = output_schema.bindings.len() == expected_len;
    for (index, expected) in left
        .bindings
        .iter()
        .chain(right.bindings.iter())
        .enumerate()
    {
        if !record_unique_binding(&mut seen_mask, &mut overflow, expected.binding) {
            return Err(HawDBError::Execution(format!(
                "physical join output schema repeats binding {}",
                expected.binding.get()
            )));
        }
        if matches && output_schema.bindings[index] != *expected {
            matches = false;
        }
    }
    Ok(matches)
}

/// Validates a single-table physical plan's cost and builds a zero-allocation
/// profile placeholder to be populated by
/// [`finish_single_table_access_ownership`] after execution drops borrows.
pub(crate) fn single_table_cardinality_profile_placeholder(
    tree: &RelationalPhysicalJoinPlan,
    cost_contexts: &RelationalJoinCostContexts,
) -> Result<Option<RelationalOperatorCardinalityProfile>> {
    let RelationalPhysicalJoinNode::Relation(base) = &tree.root else {
        return Ok(None);
    };
    let cost = estimate_relational_access_path_cost_with_context(
        base.access.descriptor(),
        cost_contexts.for_relation(base.binding),
    );
    if cost != tree.cost_breakdown {
        return Err(HawDBError::Execution(
            "physical join operator estimates diverge from the selected join cost".to_string(),
        ));
    }
    Ok(Some(RelationalOperatorCardinalityProfile {
        operator_id: RelationalOperatorId::from_plan_index(0),
        operator: base_operator_kind(base.access.descriptor().kind),
        table: String::new(),
        access_path: empty_access_path_descriptor(),
        estimated_rows: base.access.descriptor().estimated_rows,
        actual_rows: None,
        fully_consumed: false,
    }))
}

/// Moves the owned single-table name and access descriptor out of the finished
/// plan into the output profile and returns the base access descriptor.
pub(crate) fn finish_single_table_access_ownership(
    access_plan: PreparedRelationalAccessPlan,
    profile: &mut RelationalOperatorCardinalityProfile,
) -> Result<RelationalAccessPathDescriptor> {
    let tree = access_plan.physical_join_plan.ok_or_else(|| {
        HawDBError::Execution(
            "prepared relational SELECT has no finalized physical join plan".to_string(),
        )
    })?;
    let RelationalPhysicalJoinNode::Relation(base) = tree.root else {
        return Err(HawDBError::Execution(
            "expected a single-table physical plan when moving access ownership".to_string(),
        ));
    };
    profile.table = base.table;
    profile.access_path = match base.access {
        RelationalPhysicalAccess::Base(candidate) => candidate.descriptor,
        RelationalPhysicalAccess::Probe(candidate) => candidate.descriptor,
    };
    Ok(access_plan.base_access.descriptor)
}

pub fn planned_tree_operator_cardinality_profiles_with_cost_contexts(
    tree: &RelationalPhysicalJoinPlan,
    cost_contexts: &RelationalJoinCostContexts,
) -> Result<Vec<RelationalOperatorCardinalityProfile>> {
    if let RelationalPhysicalJoinNode::Relation(base) = &tree.root {
        let cost = estimate_relational_access_path_cost_with_context(
            base.access.descriptor(),
            cost_contexts.for_relation(base.binding),
        );
        if cost != tree.cost_breakdown {
            return Err(HawDBError::Execution(
                "physical join operator estimates diverge from the selected join cost".to_string(),
            ));
        }
        return Ok(vec![RelationalOperatorCardinalityProfile {
            operator_id: RelationalOperatorId::from_plan_index(0),
            operator: base_operator_kind(base.access.descriptor().kind),
            table: base.table.clone(),
            access_path: base.access.descriptor().clone(),
            estimated_rows: base.access.descriptor().estimated_rows,
            actual_rows: None,
            fully_consumed: false,
        }]);
    }
    let relation_count = tree.root.relation_count();
    let mut profiles = vec![None; relation_count];
    let base = tree.root.first_relation();
    profiles[0] = Some(RelationalOperatorCardinalityProfile {
        operator_id: RelationalOperatorId::from_plan_index(0),
        operator: base_operator_kind(base.access.descriptor().kind),
        table: base.table.clone(),
        access_path: base.access.descriptor().clone(),
        estimated_rows: base.access.descriptor().estimated_rows,
        actual_rows: None,
        fully_consumed: false,
    });
    let cost = tree.root.visit_costs(cost_contexts, &mut |node, cost| {
        if let RelationalPhysicalJoinNode::Join {
            operator_id,
            kind,
            algorithm,
            right,
            ..
        } = node
        {
            let index = operator_id.get().checked_sub(1).ok_or_else(|| {
                HawDBError::Execution("physical join has an invalid operator id".to_string())
            })?;
            let slot = profiles.get_mut(index).ok_or_else(|| {
                HawDBError::Execution(format!(
                    "physical join operator {} is outside the plan profile",
                    operator_id.get()
                ))
            })?;
            if slot.is_some() {
                return Err(HawDBError::Execution(format!(
                    "physical join repeats operator {}",
                    operator_id.get()
                )));
            }
            let access_path = right.first_relation().access.descriptor().clone();
            *slot = Some(RelationalOperatorCardinalityProfile {
                operator_id: *operator_id,
                operator: relational_join_operator_kind(*kind, &access_path, *algorithm),
                table: right.first_relation().table.clone(),
                access_path,
                estimated_rows: estimated_rows_as_usize(cost.estimated_rows),
                actual_rows: None,
                fully_consumed: false,
            });
        }
        Ok(())
    })?;
    if cost != tree.cost_breakdown {
        return Err(HawDBError::Execution(
            "physical join operator estimates diverge from the selected join cost".to_string(),
        ));
    }
    profiles
        .into_iter()
        .enumerate()
        .map(|(index, profile)| {
            profile.ok_or_else(|| {
                HawDBError::Execution(format!(
                    "physical join plan has no operator profile at index {index}"
                ))
            })
        })
        .collect()
}

pub fn relational_join_operator_kind(
    kind: SqlJoinKind,
    access_path: &RelationalAccessPathDescriptor,
    algorithm: RelationalPhysicalJoinAlgorithm,
) -> RelationalOperatorKind {
    match (kind, access_path.kind, algorithm) {
        (SqlJoinKind::Inner, _, RelationalPhysicalJoinAlgorithm::Merge) => {
            RelationalOperatorKind::MergeJoin
        }
        (SqlJoinKind::Inner, _, RelationalPhysicalJoinAlgorithm::Hash) => {
            RelationalOperatorKind::HashJoin
        }
        (SqlJoinKind::Inner, _, RelationalPhysicalJoinAlgorithm::BatchedIndex) => {
            RelationalOperatorKind::BatchedIndexNestedLoopJoin
        }
        (SqlJoinKind::Left, _, RelationalPhysicalJoinAlgorithm::BatchedIndex) => {
            RelationalOperatorKind::BatchedIndexNestedLoopLeftJoin
        }
        (SqlJoinKind::Left, _, RelationalPhysicalJoinAlgorithm::Merge) => {
            RelationalOperatorKind::NestedLoopLeftJoin
        }
        (SqlJoinKind::Left, _, RelationalPhysicalJoinAlgorithm::Hash) => {
            RelationalOperatorKind::HashJoin
        }
        (SqlJoinKind::Inner, RelationalAccessPathKind::FullScan, _)
        | (SqlJoinKind::Inner, _, RelationalPhysicalJoinAlgorithm::Materialized) => {
            RelationalOperatorKind::NestedLoopJoin
        }
        (SqlJoinKind::Left, RelationalAccessPathKind::FullScan, _)
        | (SqlJoinKind::Left, _, RelationalPhysicalJoinAlgorithm::Materialized) => {
            RelationalOperatorKind::NestedLoopLeftJoin
        }
        (SqlJoinKind::Inner, _, RelationalPhysicalJoinAlgorithm::Probe) => {
            RelationalOperatorKind::IndexNestedLoopJoin
        }
        (SqlJoinKind::Left, _, RelationalPhysicalJoinAlgorithm::Probe) => {
            RelationalOperatorKind::IndexNestedLoopLeftJoin
        }
    }
}

pub fn estimated_rows_as_usize(rows: u64) -> usize {
    usize::try_from(rows).unwrap_or(usize::MAX)
}

pub fn predicate_is_covered_by_access(
    predicate: Option<&SqlPredicate>,
    access: &RelationalAccessPathDescriptor,
    order_by: &[hawdb_sql::SqlOrderItem],
    table: &str,
    qualifier: &str,
) -> bool {
    predicate_is_covered_by_equalities(predicate, &access.access_columns, table, qualifier)
        || access.range.as_ref().is_some_and(|range| {
            predicate_is_covered_by_range(
                predicate,
                &access.access_columns,
                &range.column,
                table,
                qualifier,
            )
        })
        || (access.order_prefix_len == order_by.len()
            && canonical_keyset_values_with_range(
                predicate,
                &access.access_columns,
                order_by,
                table,
                qualifier,
                access.range.as_ref().map(|range| range.column.as_str()),
            )
            .is_some())
}

struct LeafPushdownTarget<'a> {
    binding: BindingId,
    table: &'a str,
    qualifier: &'a str,
    schema: &'a hawdb_storage::relational::RelationalTableSchema,
    under_left_join_right: bool,
}

#[cfg_attr(not(target_arch = "wasm32"), stacksafe::stacksafe)]
fn split_conjuncts<'a>(predicate: &'a SqlPredicate, out: &mut Vec<&'a SqlPredicate>) {
    if let hawdb_sql::ExprKind::And(left, right) = &predicate.kind {
        split_conjuncts(left, out);
        split_conjuncts(right, out);
    } else {
        out.push(predicate);
    }
}

fn is_pushdown_safe_operand(expr: &hawdb_sql::Expr) -> bool {
    matches!(
        expr.kind,
        hawdb_sql::ExprKind::Column(_) | hawdb_sql::ExprKind::Value(_)
    )
}

#[cfg_attr(not(target_arch = "wasm32"), stacksafe::stacksafe)]
fn is_pushdown_safe_predicate(predicate: &SqlPredicate) -> bool {
    match &predicate.kind {
        hawdb_sql::ExprKind::And(left, right) | hawdb_sql::ExprKind::Or(left, right) => {
            is_pushdown_safe_predicate(left) && is_pushdown_safe_predicate(right)
        }
        hawdb_sql::ExprKind::Not(inner) => is_pushdown_safe_predicate(inner),
        hawdb_sql::ExprKind::Compare { left, right, .. } => {
            is_pushdown_safe_operand(left) && is_pushdown_safe_operand(right)
        }
        hawdb_sql::ExprKind::RowCompare { left, right, .. } => {
            left.iter().all(is_pushdown_safe_operand) && right.iter().all(is_pushdown_safe_operand)
        }
        hawdb_sql::ExprKind::InList { left, values, .. } => {
            is_pushdown_safe_operand(left) && values.iter().all(is_pushdown_safe_operand)
        }
        hawdb_sql::ExprKind::Like { left, pattern, .. } => {
            is_pushdown_safe_operand(left) && is_pushdown_safe_operand(pattern)
        }
        hawdb_sql::ExprKind::IsNull { expression, .. } => is_pushdown_safe_operand(expression),
        _ => false,
    }
}

#[cfg_attr(not(target_arch = "wasm32"), stacksafe::stacksafe)]
fn collect_predicate_columns<'a>(expr: &'a hawdb_sql::Expr, out: &mut Vec<&'a SqlColumnRef>) {
    match &expr.kind {
        hawdb_sql::ExprKind::Column(column) => out.push(column),
        hawdb_sql::ExprKind::And(left, right) | hawdb_sql::ExprKind::Or(left, right) => {
            collect_predicate_columns(left, out);
            collect_predicate_columns(right, out);
        }
        hawdb_sql::ExprKind::Not(inner)
        | hawdb_sql::ExprKind::IsNull {
            expression: inner, ..
        } => {
            collect_predicate_columns(inner, out);
        }
        hawdb_sql::ExprKind::Compare { left, right, .. } => {
            collect_predicate_columns(left, out);
            collect_predicate_columns(right, out);
        }
        hawdb_sql::ExprKind::RowCompare { left, right, .. } => {
            for item in left.iter().chain(right.iter()) {
                collect_predicate_columns(item, out);
            }
        }
        hawdb_sql::ExprKind::InList { left, values, .. } => {
            collect_predicate_columns(left, out);
            for item in values {
                collect_predicate_columns(item, out);
            }
        }
        hawdb_sql::ExprKind::Like { left, pattern, .. } => {
            collect_predicate_columns(left, out);
            collect_predicate_columns(pattern, out);
        }
        _ => {}
    }
}

#[cfg(all(test, not(target_arch = "wasm32")))]
mod stacksafe_tests {
    use super::*;

    #[test]
    fn deep_sql_predicate_columns_survive_256k_stack() {
        const DEPTH: usize = 500;
        let span = hawdb_sql::SqlSourceSpan {
            start: hawdb_sql::SqlSourceLocation { line: 1, column: 1 },
            end: hawdb_sql::SqlSourceLocation { line: 1, column: 1 },
        };
        let mut expr = hawdb_sql::Expr {
            kind: hawdb_sql::ExprKind::Column(SqlColumnRef {
                qualifier: None,
                name: "flag".into(),
            }),
            span,
        };
        for _ in 0..DEPTH {
            expr = hawdb_sql::Expr {
                kind: hawdb_sql::ExprKind::Not(Box::new(expr)),
                span,
            };
        }
        let handle = std::thread::Builder::new()
            .stack_size(256 * 1024)
            .spawn(move || {
                let mut cols = Vec::new();
                collect_predicate_columns(&expr, &mut cols);
                assert_eq!(cols.len(), 1);
                let mut cur = Some(expr);
                while let Some(node) = cur.take() {
                    if let hawdb_sql::ExprKind::Not(inner) = node.kind {
                        cur = Some(*inner);
                    }
                }
            })
            .unwrap();
        handle.join().unwrap();
    }
}
