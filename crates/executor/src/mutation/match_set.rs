// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

//! Row evaluation of [`MatchSet`] SET items (#1791).
//!
//! The caller executes the read input and passes its rows here. Each SET item
//! is evaluated over every row against the values the earlier items left,
//! then applied to an in-memory copy of the entities it writes; a later item
//! and the RETURN projection read the result. Nothing reaches the store until
//! the caller commits the returned mutation, so a failing row leaves no
//! partial effect.

use super::{node_set_assignment, node_set_value};
use crate::binding::{map_memory_bytes, value_memory_bytes, Binding};
use crate::expression::evaluate_projection_expression;
use crate::memory::DEFAULT_EXECUTION_BATCH_ROWS;
use crate::pipeline::runtime_checkpoint;
use crate::result_delivery::OutputLimits;
use crate::Row;
use crate::{QueryMemoryAccount, QueryMemoryClass, QueryMemoryLease, QueryMemoryLedger};
use hawdb_core::{Catalog, HawDBError, Result, RuntimeTaskContext, Value};
use hawdb_plan_cypher::{
    GraphEntityKind, MatchSet, MatchSetRelationship, MatchSetReturn, MatchSetValue, PhysicalPlan,
    ProjectionExpression, SortDirection, SortKey,
};
use hawdb_storage_contracts::mutation::evaluate::evaluate_node_set_value;
use hawdb_storage_contracts::mutation::{
    EntityPropertyUpdate, GraphMutation, MatchedRelationshipCreate, MatchedRelationshipMerge,
    MutationEntity, MutationLimits, NodeSetAssignment, PropertyFilter,
};
use hawdb_storage_contracts::{NodeId, NodeRecord, RelId, RelRecord};
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

/// A record a SET input row reads, loaded by the caller from its store.
#[derive(Debug, Clone)]
pub enum MatchSetRecord {
    Node(NodeRecord),
    Relationship(RelRecord),
}

/// The mutation to commit and the RETURN rows of a [`MatchSet`].
#[derive(Debug)]
pub struct MatchSetOutcome {
    /// The mutations to commit together, in order; empty when no row writes.
    pub mutations: Vec<GraphMutation>,
    /// The projected rows; empty without RETURN.
    pub rows: Vec<Row>,
    /// Property writes this SET executed that the committed mutation does
    /// not repeat, because a later write of the same row set or statement
    /// replaced them (one write per entity and property is committed).
    /// Every executed write counts, so add these to the commit's counters.
    pub superseded_property_writes: u64,
}

impl MatchSetOutcome {
    /// The commit's counters plus the writes it does not repeat.
    pub fn counters(&self, mut committed: hawdb_core::QueryCounters) -> hawdb_core::QueryCounters {
        committed.properties_set = committed
            .properties_set
            .saturating_add(self.superseded_property_writes);
        committed
    }
}

#[derive(Clone)]
enum Loaded {
    Node(Arc<NodeRecord>),
    Relationship(Arc<RelRecord>),
}

impl Loaded {
    fn properties(&self) -> &BTreeMap<String, Value> {
        match self {
            Self::Node(node) => &node.properties,
            Self::Relationship(relationship) => &relationship.properties,
        }
    }

    fn properties_mut(&mut self) -> &mut BTreeMap<String, Value> {
        match self {
            Self::Node(node) => &mut Arc::make_mut(node).properties,
            Self::Relationship(relationship) => &mut Arc::make_mut(relationship).properties,
        }
    }
}

/// One input row: its scalar values and, per graph binding, the entity it
/// holds (`None` for an unmatched OPTIONAL variable).
#[derive(Clone)]
struct InputRow {
    binding: Binding,
    entities: Vec<(usize, Option<MutationEntity>)>,
}

/// The account charged for a row-evaluated SET: its input rows, the copies of
/// the entities it reads, the values it computes and its RETURN rows.
pub fn match_set_account(ledger: &QueryMemoryLedger) -> QueryMemoryAccount {
    ledger.account(
        QueryMemoryClass::BlockingState,
        "row-evaluated SET",
        ledger.budget_bytes(),
    )
}

/// The bytes a SET input row holds, charged while it is collected.
pub fn match_set_row_bytes(row: &Row) -> usize {
    map_memory_bytes(row)
}

/// Evaluates the SET items of `plan` over `input` and projects its RETURN.
///
/// `charge` already holds the input rows; the entity copies, computed values,
/// RETURN rows and the returned mutation's values grow it. Exceeding its
/// account refuses the statement with `ResourceBudgetExceeded` before any
/// write.
pub type OutgoingRelationshipLookup<'a> =
    dyn FnMut(NodeId, NodeId, &str) -> Result<Vec<RelRecord>> + 'a;

/// Read-only lookup for relationship `MERGE ... ON MATCH SET ... RETURN`
/// evaluation over rows (#1808).
pub struct RelationshipMergeReturnContext<'a> {
    pub next_rel_id: u64,
    pub creation_clock: Option<hawdb_core::temporal::PlainDateTime>,
    pub find_outgoing: &'a mut OutgoingRelationshipLookup<'a>,
}

struct MergeReturnRows {
    variable: String,
    rows: Vec<(InputRow, Arc<RelRecord>)>,
    catalog: Option<Catalog>,
}

#[allow(clippy::too_many_arguments)]
pub fn resolve_match_set(
    plan: &MatchSet<PhysicalPlan>,
    input: Vec<Row>,
    catalog: &Catalog,
    load: &mut dyn FnMut(MutationEntity) -> Result<Option<MatchSetRecord>>,
    charge: &mut QueryMemoryLease,
    limits: MutationLimits,
    output_limits: OutputLimits,
    task_context: Option<&RuntimeTaskContext>,
) -> Result<MatchSetOutcome> {
    resolve_match_set_with_relationship_merge(
        plan,
        input,
        catalog,
        load,
        None,
        charge,
        limits,
        output_limits,
        task_context,
    )
}

#[allow(clippy::too_many_arguments)]
pub fn resolve_match_set_with_relationship_merge(
    plan: &MatchSet<PhysicalPlan>,
    input: Vec<Row>,
    catalog: &Catalog,
    load: &mut dyn FnMut(MutationEntity) -> Result<Option<MatchSetRecord>>,
    mut relationship_merge: Option<RelationshipMergeReturnContext<'_>>,
    charge: &mut QueryMemoryLease,
    limits: MutationLimits,
    output_limits: OutputLimits,
    task_context: Option<&RuntimeTaskContext>,
) -> Result<MatchSetOutcome> {
    if input.len() > limits.max_affected_rows.get() {
        return Err(affected_rows_exceeded(limits));
    }
    let mut records = BTreeMap::<MutationEntity, Loaded>::new();
    let mut rows = Vec::with_capacity(input.len());
    for (index, mut row) in input.into_iter().enumerate() {
        checkpoint(index, task_context)?;
        let mut binding = Binding::values(BTreeMap::new());
        let mut entities = Vec::new();
        for (position, variable) in plan.bindings.iter().enumerate() {
            let value = row.remove(&variable.column).unwrap_or(Value::Null);
            let Some(kind) = variable.entity else {
                binding.values.insert(variable.variable.clone(), value);
                continue;
            };
            let entity = match value {
                Value::Null => None,
                Value::Int(id) => {
                    let id = u64::try_from(id).map_err(|_| {
                        HawDBError::Execution(format!(
                            "SET input produced a negative id for '{}'",
                            variable.variable
                        ))
                    })?;
                    Some(match kind {
                        GraphEntityKind::Node => MutationEntity::Node(NodeId(id)),
                        GraphEntityKind::Relationship => MutationEntity::Relationship(RelId(id)),
                    })
                }
                value => {
                    return Err(HawDBError::Execution(format!(
                        "SET input produced {value:?} for graph variable '{}'",
                        variable.variable
                    )))
                }
            };
            if let Some(entity) = entity
                && !records.contains_key(&entity)
            {
                let record = load(entity)?.ok_or_else(|| missing(entity))?;
                charge.grow(match &record {
                    MatchSetRecord::Node(node) => std::mem::size_of::<NodeRecord>()
                        .saturating_add(map_memory_bytes(&node.properties)),
                    MatchSetRecord::Relationship(relationship) => std::mem::size_of::<RelRecord>()
                        .saturating_add(map_memory_bytes(&relationship.properties)),
                })?;
                records.insert(
                    entity,
                    match (entity, record) {
                        (MutationEntity::Node(_), MatchSetRecord::Node(node)) => {
                            Loaded::Node(Arc::new(node))
                        }
                        (MutationEntity::Relationship(_), MatchSetRecord::Relationship(rel)) => {
                            Loaded::Relationship(Arc::new(rel))
                        }
                        _ => return Err(missing(entity)),
                    },
                );
            }
            entities.push((position, entity));
        }
        rows.push(InputRow { binding, entities });
    }

    let target = |row: &InputRow, variable: &str| {
        row.entities
            .iter()
            .find(|(position, _)| plan.bindings[*position].variable == variable)
            .and_then(|(_, entity)| *entity)
    };
    // When `CREATE ... SET` carries both a relationship write and post-CREATE
    // assignments (#2151), evaluate the relationship write against pre-SET
    // state first so clause order and read-your-writes match openCypher.
    let mut mutations = Vec::new();
    let mut merge_return_rows: Option<MergeReturnRows> = None;
    let relationship_first = plan.relationship.is_some() && !plan.assignments.is_empty();
    let run_relationship = |rows: &mut [InputRow],
                            records: &BTreeMap<MutationEntity, Loaded>,
                            charge: &mut QueryMemoryLease,
                            mutations: &mut Vec<GraphMutation>|
     -> Result<()> {
        let Some(relationship) = &plan.relationship else {
            return Ok(());
        };
        for (index, row) in rows.iter_mut().enumerate() {
            checkpoint(index, task_context)?;
            if let Some((_, _, mutation)) =
                relationship_mutation(relationship, row, plan, records, catalog, charge)?
            {
                mutations.push(mutation);
            }
        }
        Ok(())
    };
    if relationship_first {
        run_relationship(&mut rows, &records, charge, &mut mutations)?;
    }

    // Entities in first-write order, with their written properties.
    let mut written = Vec::<(MutationEntity, Vec<String>)>::new();
    let mut positions = BTreeMap::<MutationEntity, usize>::new();
    let mut executed_property_writes = 0u64;
    for assignment in &plan.assignments {
        // Every row reads the state the earlier items left, so the values of
        // one item are computed before any of them is applied.
        let mut values = Vec::with_capacity(rows.len());
        for (index, row) in rows.iter_mut().enumerate() {
            checkpoint(index, task_context)?;
            let Some(entity) = target(row, &assignment.variable) else {
                // SET on an unmatched OPTIONAL variable is a no-op.
                continue;
            };
            let value = match &assignment.value {
                MatchSetValue::Expression(expression) => {
                    attach(&mut row.binding, &row.entities, plan, &records);
                    let value = evaluate_projection_expression(expression, catalog, &row.binding);
                    row.binding.nodes.clear();
                    row.binding.relationships.clear();
                    value?
                }
                MatchSetValue::Local(value) => evaluate_node_set_value(
                    records[&entity].properties(),
                    &NodeSetAssignment {
                        property: assignment.property.clone(),
                        value: node_set_value(value),
                    },
                )?,
            };
            charge.grow(value_memory_bytes(&value))?;
            values.push((entity, value));
        }
        executed_property_writes += values.len() as u64;
        for (entity, value) in values {
            // The value's charge moves into the entity copy, which releases
            // the value it replaces.
            if let Some(replaced) = records
                .get_mut(&entity)
                .expect("a target entity is loaded")
                .properties_mut()
                .insert(assignment.property.clone(), value)
            {
                charge.shrink(value_memory_bytes(&replaced));
            }
            let position = *positions.entry(entity).or_insert_with(|| {
                written.push((entity, Vec::new()));
                written.len() - 1
            });
            let properties = &mut written[position].1;
            if !properties.contains(&assignment.property) {
                properties.push(assignment.property.clone());
            }
        }
    }

    if !relationship_first && let Some(relationship) = &plan.relationship {
        let project_merged_rel = plan.returns.is_some()
            && relationship.merge
            && !relationship.on_match.is_empty()
            && relationship.variable.is_some();
        if project_merged_rel {
            let rel_var = relationship
                .variable
                .clone()
                .expect("checked variable is Some");
            let mut next_rel_id = relationship_merge
                .as_ref()
                .map(|ctx| ctx.next_rel_id)
                .unwrap_or(0);
            let mut creation_instant = relationship_merge
                .as_ref()
                .and_then(|ctx| ctx.creation_clock);
            let mut creation_clock = || {
                *creation_instant.get_or_insert_with(hawdb_core::PropertyDefault::creation_clock)
            };
            let mut simulated_catalog: Option<Catalog> = None;
            let mut tracked = BTreeMap::<(NodeId, NodeId), Vec<Arc<RelRecord>>>::new();
            let mut expanded = Vec::with_capacity(rows.len());
            for (index, row) in rows.iter_mut().enumerate() {
                checkpoint(index, task_context)?;
                let Some((source, target, mutation)) =
                    relationship_mutation(relationship, row, plan, &records, catalog, charge)?
                else {
                    continue;
                };
                if let GraphMutation::MergeRelationshipsBetweenMatches(request) = &mutation {
                    let key = (source, target);
                    let candidates = match tracked.entry(key) {
                        std::collections::btree_map::Entry::Occupied(entry) => entry.into_mut(),
                        std::collections::btree_map::Entry::Vacant(entry) => {
                            let existing = if let Some(ctx) = relationship_merge.as_mut() {
                                (ctx.find_outgoing)(source, target, &request.rel_type)?
                            } else {
                                Vec::new()
                            };
                            let mut list = Vec::with_capacity(existing.len());
                            for record in existing {
                                charge.grow(
                                    std::mem::size_of::<RelRecord>()
                                        .saturating_add(map_memory_bytes(&record.properties)),
                                )?;
                                list.push(Arc::new(record));
                            }
                            entry.insert(list)
                        }
                    };
                    let matched_indices = candidates
                        .iter()
                        .enumerate()
                        .filter_map(|(idx, record)| {
                            hawdb_storage_contracts::predicate::properties_contain_all(
                                &record.properties,
                                &request.rel_match_properties,
                            )
                            .then_some(idx)
                        })
                        .collect::<Vec<_>>();
                    if !matched_indices.is_empty() {
                        for idx in matched_indices {
                            if expanded.len() >= limits.max_affected_rows.get() {
                                return Err(affected_rows_exceeded(limits));
                            }
                            let record = Arc::make_mut(&mut candidates[idx]);
                            for assignment in &request.on_match_assignments {
                                let value =
                                    evaluate_node_set_value(&record.properties, assignment)?;
                                charge.grow(value_memory_bytes(&value))?;
                                if let Some(replaced) =
                                    record.properties.insert(assignment.property.clone(), value)
                                {
                                    charge.shrink(value_memory_bytes(&replaced));
                                }
                            }
                            expanded.push((row.clone(), Arc::clone(&candidates[idx])));
                        }
                    } else {
                        if expanded.len() >= limits.max_affected_rows.get() {
                            return Err(affected_rows_exceeded(limits));
                        }
                        let mut properties = request.rel_match_properties.clone();
                        for (property, value) in &request.on_create_properties {
                            properties.insert(property.clone(), value.clone());
                        }
                        if catalog.has_property_defaults() {
                            catalog.fill_creation_defaults(
                                hawdb_core::TableKind::Relationship,
                                &request.rel_type,
                                &mut properties,
                                &mut creation_clock,
                            );
                        }
                        let rel_type = if let Some(id) = catalog.rel_type_id(&request.rel_type) {
                            id
                        } else {
                            let cloned = simulated_catalog.get_or_insert_with(|| catalog.clone());
                            cloned.get_or_create_rel_type(&request.rel_type)
                        };
                        let created = RelRecord {
                            id: RelId(next_rel_id),
                            source,
                            target,
                            rel_type,
                            properties,
                        };
                        next_rel_id += 1;
                        charge.grow(
                            std::mem::size_of::<RelRecord>()
                                .saturating_add(map_memory_bytes(&created.properties)),
                        )?;
                        let created = Arc::new(created);
                        candidates.push(Arc::clone(&created));
                        expanded.push((row.clone(), created));
                    }
                }
                mutations.push(mutation);
            }
            merge_return_rows = Some(MergeReturnRows {
                variable: rel_var,
                rows: expanded,
                catalog: simulated_catalog,
            });
        } else {
            for (index, row) in rows.iter_mut().enumerate() {
                checkpoint(index, task_context)?;
                if let Some((_, _, mutation)) =
                    relationship_mutation(relationship, row, plan, &records, catalog, charge)?
                {
                    mutations.push(mutation);
                }
            }
        }
    }

    let mut output = Vec::new();
    if let Some(returns) = &plan.returns {
        let (mut return_rows, attached_rels, return_catalog) =
            if let Some(merged) = merge_return_rows {
                let mut only_rows = Vec::with_capacity(merged.rows.len());
                let mut only_rels = Vec::with_capacity(merged.rows.len());
                for (row, rel) in merged.rows {
                    only_rows.push(row);
                    only_rels.push(rel);
                }
                let return_catalog = merged
                    .catalog
                    .map(std::borrow::Cow::Owned)
                    .unwrap_or(std::borrow::Cow::Borrowed(catalog));
                (
                    only_rows,
                    Some((merged.variable, only_rels)),
                    return_catalog,
                )
            } else {
                (rows, None, std::borrow::Cow::Borrowed(catalog))
            };
        output = project_returns(
            returns,
            &mut return_rows,
            attached_rels
                .as_ref()
                .map(|(var, rels)| (var.as_str(), rels.as_slice())),
            ReturnContext {
                plan,
                records: &records,
                catalog: return_catalog.as_ref(),
                limits,
                output_limits,
            },
            charge,
            task_context,
        )?;
        let mut payload_bytes = 0;
        for (admitted, row) in output.iter().enumerate() {
            payload_bytes = super::returns::admit_return_row(
                admitted,
                payload_bytes,
                row,
                limits,
                output_limits,
            )?;
        }
    }

    let committed_property_writes = written
        .iter()
        .map(|(_, properties)| properties.len() as u64)
        .sum::<u64>();
    let mut updates = Vec::with_capacity(written.len());
    for (entity, properties) in written {
        let current = records[&entity].properties();
        let mut assignments = Vec::with_capacity(properties.len());
        for property in properties {
            let value = current.get(&property).cloned().unwrap_or(Value::Null);
            charge.grow(value_memory_bytes(&value))?;
            assignments.push((property, value));
        }
        updates.push(EntityPropertyUpdate {
            entity,
            assignments,
        });
    }
    if !updates.is_empty() {
        if relationship_first {
            mutations.push(GraphMutation::SetEntityProperties(updates));
        } else {
            mutations.insert(0, GraphMutation::SetEntityProperties(updates));
        }
    }
    Ok(MatchSetOutcome {
        mutations,
        rows: output,
        superseded_property_writes: executed_property_writes
            .saturating_sub(committed_property_writes),
    })
}

/// The relationship CREATE or MERGE of one row between its two nodes, with
/// property values evaluated over the row. A row whose endpoint is NULL (an
/// unmatched OPTIONAL MATCH) writes nothing.
fn relationship_mutation(
    relationship: &MatchSetRelationship,
    row: &mut InputRow,
    plan: &MatchSet<PhysicalPlan>,
    records: &BTreeMap<MutationEntity, Loaded>,
    catalog: &Catalog,
    charge: &mut QueryMemoryLease,
) -> Result<Option<(NodeId, NodeId, GraphMutation)>> {
    let endpoint = |variable: &str| {
        row.entities
            .iter()
            .find(|(position, _)| plan.bindings[*position].variable == variable)
            .and_then(|(_, entity)| *entity)
    };
    let (Some(MutationEntity::Node(source)), Some(MutationEntity::Node(target))) = (
        endpoint(&relationship.source),
        endpoint(&relationship.target),
    ) else {
        return Ok(None);
    };
    attach(&mut row.binding, &row.entities, plan, records);
    let evaluate = |items: &[(String, ProjectionExpression)]| {
        items
            .iter()
            .map(|(property, expression)| {
                evaluate_projection_expression(expression, catalog, &row.binding)
                    .map(|value| (property.clone(), value))
            })
            .collect::<Result<BTreeMap<_, _>>>()
    };
    let values = evaluate(&relationship.properties)
        .and_then(|properties| Ok((properties, evaluate(&relationship.on_create)?)));
    row.binding.nodes.clear();
    row.binding.relationships.clear();
    let (properties, on_create) = values?;
    charge.grow(map_memory_bytes(&properties).saturating_add(map_memory_bytes(&on_create)))?;
    let filter = |id: NodeId| {
        Some(PropertyFilter::IdEq {
            value: Value::Int(id.0 as i64),
        })
    };
    let mutation = if relationship.merge {
        GraphMutation::MergeRelationshipsBetweenMatches(MatchedRelationshipMerge {
            source_label: String::new(),
            source_filter: filter(source),
            rel_type: relationship.rel_type.clone(),
            rel_match_properties: properties,
            on_create_properties: on_create,
            on_match_assignments: relationship
                .on_match
                .iter()
                .map(node_set_assignment)
                .collect(),
            target_label: String::new(),
            target_filter: filter(target),
        })
    } else {
        GraphMutation::CreateRelationshipsBetweenMatches(MatchedRelationshipCreate {
            source_label: String::new(),
            source_filter: filter(source),
            rel_type: relationship.rel_type.clone(),
            rel_properties: properties,
            target_label: String::new(),
            target_filter: filter(target),
        })
    };
    Ok(Some((source, target, mutation)))
}

/// Projects every updated row, then applies DISTINCT, ORDER BY, SKIP and
/// LIMIT to the returned rows. The SET already applied to every row.
struct ReturnContext<'a> {
    plan: &'a MatchSet<PhysicalPlan>,
    records: &'a BTreeMap<MutationEntity, Loaded>,
    catalog: &'a Catalog,
    limits: MutationLimits,
    output_limits: OutputLimits,
}

fn project_returns(
    returns: &MatchSetReturn,
    rows: &mut [InputRow],
    attached_relationships: Option<(&str, &[Arc<RelRecord>])>,
    context: ReturnContext<'_>,
    charge: &mut QueryMemoryLease,
    task_context: Option<&RuntimeTaskContext>,
) -> Result<Vec<Row>> {
    let ReturnContext {
        plan,
        records,
        catalog,
        limits,
        output_limits,
    } = context;
    let keys = returns
        .order_by
        .iter()
        .map(|item| {
            let expression = match &item.key {
                SortKey::Column(name) => ProjectionExpression::Column(name.clone()),
                SortKey::Property { variable, property } => ProjectionExpression::Property {
                    variable: variable.clone(),
                    property: property.clone(),
                },
                SortKey::Id { variable } => ProjectionExpression::Id {
                    variable: variable.clone(),
                },
                SortKey::Expression(expression) => expression.clone(),
            };
            (expression, item.direction)
        })
        .collect::<Vec<_>>();
    // Without ordering or DISTINCT, rows past OFFSET + LIMIT are never returned.
    let needed = (keys.is_empty() && !returns.distinct)
        .then(|| {
            returns
                .limit
                .map(|limit| returns.offset.saturating_add(limit))
        })
        .flatten();
    let mut projected = Vec::<(Row, Vec<Value>)>::new();
    let mut distinct = BTreeSet::<Vec<Value>>::new();
    let mut returned_rows = 0usize;
    let mut returned_bytes = 0usize;
    for (index, row) in rows.iter_mut().enumerate() {
        if needed.is_some_and(|needed| projected.len() >= needed) {
            break;
        }
        checkpoint(index, task_context)?;
        attach(&mut row.binding, &row.entities, plan, records);
        if let Some((variable, relationships)) = attached_relationships {
            row.binding
                .relationships
                .insert_arc(variable.to_string(), Arc::clone(&relationships[index]));
        }
        let result = project_row(returns, &keys, &row.binding, catalog);
        row.binding.nodes.clear();
        row.binding.relationships.clear();
        let (values, sort_values) = result?;
        charge.grow(map_memory_bytes(&values))?;
        charge.grow(sort_values.iter().map(value_memory_bytes).sum())?;
        if returns.distinct {
            let key = values.values().cloned().collect::<Vec<_>>();
            charge.grow(key.iter().map(value_memory_bytes).sum())?;
            if !distinct.insert(key) {
                continue;
            }
        }
        // Refuse an over-limit result as soon as it is certain, instead of
        // after projecting every row (#1803). Only rows in the final window
        // count: DISTINCT still evaluates every input row, and ORDER BY must
        // choose its window before payload and host-output admission.
        if keys.is_empty() {
            // Unsorted rows are returned in their post-DISTINCT input order.
            let position = projected.len();
            let selected = position >= returns.offset
                && returns
                    .limit
                    .is_none_or(|limit| position - returns.offset < limit);
            if selected {
                returned_bytes = super::returns::admit_return_row(
                    returned_rows,
                    returned_bytes,
                    &values,
                    limits,
                    output_limits,
                )?;
                returned_rows += 1;
            }
        } else if returns
            .limit
            .is_none_or(|limit| limit > limits.max_result_rows.get())
            && projected.len().saturating_sub(returns.offset) >= limits.max_result_rows.get()
        {
            // Sorting cannot shrink the result below LIMIT or the rows left.
            return Err(super::returns::result_rows_exceeded(
                limits.max_result_rows.get(),
                1,
                limits,
            ));
        }
        projected.push((values, sort_values));
    }
    if !keys.is_empty() {
        // Stable: equal keys keep the input row order.
        projected.sort_by(|(_, left), (_, right)| {
            left.iter()
                .zip(right)
                .zip(&keys)
                .map(|((left, right), (_, direction))| direction.compare(left, right))
                .find(|ordering| ordering.is_ne())
                .unwrap_or(std::cmp::Ordering::Equal)
        });
    }
    Ok(projected
        .into_iter()
        .skip(returns.offset)
        .take(returns.limit.unwrap_or(usize::MAX))
        .map(|(values, _)| values)
        .collect())
}

/// One returned row and its sort values. Sort keys read the row's bindings
/// with every returned column also bound as a value under its name.
fn project_row(
    returns: &MatchSetReturn,
    keys: &[(ProjectionExpression, SortDirection)],
    binding: &Binding,
    catalog: &Catalog,
) -> Result<(Row, Vec<Value>)> {
    let values = returns
        .items
        .iter()
        .map(|item| {
            evaluate_projection_expression(&item.expression, catalog, binding)
                .map(|value| (item.name.clone(), value))
        })
        .collect::<Result<Row>>()?;
    if keys.is_empty() {
        return Ok((values, Vec::new()));
    }
    let mut keyed = binding.clone();
    keyed.values.extend(
        values
            .iter()
            .map(|(name, value)| (name.clone(), value.clone())),
    );
    let sort_values = keys
        .iter()
        .map(|(expression, _)| evaluate_projection_expression(expression, catalog, &keyed))
        .collect::<Result<Vec<_>>>()?;
    Ok((values, sort_values))
}

/// Binds the row's entities in their current state. A NULL entity declares
/// its variable as a NULL value, as an unmatched OPTIONAL MATCH does.
fn attach(
    binding: &mut Binding,
    entities: &[(usize, Option<MutationEntity>)],
    plan: &MatchSet<PhysicalPlan>,
    records: &BTreeMap<MutationEntity, Loaded>,
) {
    for (position, entity) in entities {
        let variable = plan.bindings[*position].variable.clone();
        match entity.map(|entity| &records[&entity]) {
            None => {
                binding.values.insert(variable, Value::Null);
            }
            Some(Loaded::Node(node)) => binding.nodes.insert_arc(variable, Arc::clone(node)),
            Some(Loaded::Relationship(relationship)) => binding
                .relationships
                .insert_arc(variable, Arc::clone(relationship)),
        }
    }
}

fn checkpoint(index: usize, task_context: Option<&RuntimeTaskContext>) -> Result<()> {
    if index.is_multiple_of(DEFAULT_EXECUTION_BATCH_ROWS) {
        runtime_checkpoint(task_context)?;
    }
    Ok(())
}

fn missing(entity: MutationEntity) -> HawDBError {
    HawDBError::Execution(match entity {
        MutationEntity::Node(id) => format!("matched node {} is missing during SET", id.0),
        MutationEntity::Relationship(id) => {
            format!("matched relationship {} is missing during SET", id.0)
        }
    })
}

/// The refusal of a SET input with more rows than the mutation may affect.
pub fn affected_rows_exceeded(limits: MutationLimits) -> HawDBError {
    HawDBError::Execution(format!(
        "mutation would exceed max_mutation_affected_rows {}",
        limits.max_affected_rows
    ))
}

#[cfg(test)]
mod tests;
