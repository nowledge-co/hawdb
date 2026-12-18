// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

use super::*;

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub(super) enum StatisticsParameterValue {
    Exact(Value),
    OneRow,
    McvFrequency(u64),
}

impl hawdb_core::RetainedHeapBytes for StatisticsParameterValue {
    fn retained_heap_bytes(&self) -> Option<usize> {
        match self {
            Self::Exact(value) => hawdb_core::RetainedHeapBytes::retained_heap_bytes(value),
            Self::OneRow | Self::McvFrequency(_) => Some(0),
        }
    }
}

#[derive(Default)]
pub(super) struct StatisticsParameters {
    pub(super) values: BTreeMap<Value, Value>,
    pub(super) classes: BTreeMap<Value, StatisticsParameterValue>,
}

pub(super) fn single_node_statistics_filter(
    mut logical: &LogicalPlan,
) -> Option<(&Predicate, &str, &str)> {
    while let LogicalPlan::Project { input, .. }
    | LogicalPlan::Sort { input, .. }
    | LogicalPlan::Limit { input, .. }
    | LogicalPlan::Distinct { input } = logical
    {
        logical = input;
    }
    let LogicalPlan::Filter { predicate, input } = logical else {
        return None;
    };
    let LogicalPlan::NodeScan { variable, label } = input.as_ref() else {
        return None;
    };
    Some((predicate, variable, label))
}

pub(super) fn indexed_equality_statistics_parameters(
    logical: &LogicalPlan,
    catalog: &Catalog,
    statistics: &hawdb_core::GraphStatistics,
    values: &BTreeMap<Value, Value>,
) -> StatisticsParameters {
    let Some((predicate, variable, label)) = single_node_statistics_filter(logical) else {
        return StatisticsParameters::default();
    };
    let Some(label) = catalog.label_id(label) else {
        return StatisticsParameters::default();
    };
    let mut result = StatisticsParameters::default();
    let mut pending = vec![predicate];
    while let Some(predicate) = pending.pop() {
        match predicate {
            Predicate::And(parts) => pending.extend(parts),
            Predicate::PropertyEq {
                variable: candidate,
                property,
                value,
            } if candidate == variable && catalog.has_scalar_property_index(label, property) => {
                let Some(actual) = values.get(value) else {
                    continue;
                };
                let key = (label, property.clone());
                let Some(histogram) = statistics.property_distributions.get(&key) else {
                    continue;
                };
                let class = if result.classes.contains_key(value) {
                    // A shared marker may constrain multiple columns. Keep its
                    // exact identity instead of collapsing different conditionals.
                    StatisticsParameterValue::Exact(actual.clone())
                } else if histogram
                    .equality(
                        actual,
                        statistics
                            .label_counts
                            .get(&label)
                            .copied()
                            .unwrap_or(histogram.population_count),
                        statistics.property_distinct_counts.get(&key).copied(),
                    )
                    .rows
                    <= 1
                {
                    // Every smaller input also has the same planning floor;
                    // this is not an existence or uniqueness proof.
                    StatisticsParameterValue::OneRow
                } else if let Ok(index) = histogram
                    .most_common
                    .binary_search_by(|entry| entry.value.cmp(actual))
                {
                    StatisticsParameterValue::McvFrequency(
                        histogram.most_common[index].sample_count,
                    )
                } else {
                    StatisticsParameterValue::Exact(actual.clone())
                };
                result.values.insert(value.clone(), actual.clone());
                result.classes.insert(value.clone(), class);
            }
            _ => {}
        }
    }
    result
}

pub(super) fn point_statistics<'plan, S: crate::executor::ExecutionStore>(
    context: &PlanCacheContext<'_, S>,
    logical: &'plan LogicalPlan,
    parameters: &BTreeMap<String, Value>,
    has_parameter_slots: bool,
) -> Result<Option<PointStatistics<'plan>>> {
    use hawdb_executor::store::GraphExecutionRead;
    let read_store = context.store.as_execution_read();
    if context.access_control.is_some() || context.scoring.is_some() || read_store.is_out_of_core()
    {
        return Ok(None);
    }
    let LogicalPlan::Project { items, input } = logical else {
        return Ok(None);
    };
    let LogicalPlan::Filter { predicate, input } = input.as_ref() else {
        return Ok(None);
    };
    let (
        Predicate::PropertyEq {
            variable,
            property,
            value,
        },
        LogicalPlan::NodeScan {
            variable: scan_variable,
            label,
        },
    ) = (predicate, input.as_ref())
    else {
        return Ok(None);
    };
    if variable != scan_variable
        || !items.iter().all(|item| match &item.expression {
            ProjectionExpression::Variable {
                variable: projected,
            }
            | ProjectionExpression::Property {
                variable: projected,
                ..
            }
            | ProjectionExpression::Id {
                variable: projected,
            } => projected == variable,
            ProjectionExpression::Literal(_) => true,
            _ => false,
        })
    {
        return Ok(None);
    }
    let Some(label_id) = context.catalog.label_id(label) else {
        return Ok(None);
    };
    if !context
        .catalog
        .has_scalar_property_index(label_id, property)
    {
        return Ok(None);
    }
    let value = resolve_plan_template_value(value, parameters, has_parameter_slots)?;
    if !matches!(
        value,
        Value::Bool(_) | Value::Int(_) | Value::String(_) | Value::Binary(_) | Value::Uuid(_)
    ) && !matches!(value, Value::Float(value) if value.is_finite())
    {
        return Ok(None);
    }
    let Some(nodes) = read_store.scan_indexed_nodes_borrowed(label_id, property, value) else {
        return Ok(None);
    };
    // This is a bounded candidate probe, without materializing graph payloads.
    // A dense value falls back before requesting full optimizer statistics.
    let matched_rows = nodes
        .take(NODE_INDEX_SMALL_LABEL_SCAN_THRESHOLD as usize + 1)
        .count() as u64;
    if matched_rows > NODE_INDEX_SMALL_LABEL_SCAN_THRESHOLD {
        return Ok(None);
    }
    let label_count = read_store.node_count_for_label(Some(label_id)) as u64;
    Ok(Some(PointStatistics {
        label,
        property,
        matched_rows,
        index_seek_is_cheaper: node_equality_index_seek_is_cheaper(label_count, matched_rows),
    }))
}
