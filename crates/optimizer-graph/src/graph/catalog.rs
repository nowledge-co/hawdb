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

use super::value_range::{compare_histogram_value, range_bound_matches, ValueRangeBound};
use crate::cardinality_defaults::{
    NULL_SELECTIVITY_DIVISOR_CAP, RANGE_SELECTIVITY_DIVISOR, SAMPLED_HISTOGRAM_MATCH_PSEUDOCOUNT,
    SAMPLED_HISTOGRAM_TOTAL_PSEUDOCOUNT,
};
use hawdb_core::{Catalog, GraphStatistics, IndexKind, Value};
use hawdb_plan_cypher::ComparisonOp;
use std::collections::{BTreeMap, BTreeSet};

mod distribution;
mod joint;

/// Hop estimates stop here. The executor enumerates at most this many hops of
/// one trail, and an unbounded pattern (`max_hops == usize::MAX`) is refused
/// beyond it (#1489), so deeper hops contribute no rows.
const MAX_ESTIMATED_HOPS: usize = 256;

#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct ExpandEstimate {
    pub(super) path_count: Option<u64>,
    pub(super) rel_count: u64,
    pub(super) source_count: u64,
    pub(super) average_fanout: u64,
    pub(super) property_distinct_product: u64,
    pub(super) estimated_rows: u64,
    pub(super) hop_estimates: Vec<HopEstimate>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct HopEstimate {
    pub(super) hop: usize,
    pub(super) rows: u64,
    pub(super) exact: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct OptimizerIndexStatistics {
    pub index_size: u64,
    pub distinct_count: u64,
}

#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct OptimizerCatalog {
    // Catalog containers are COW snapshots. Keep the source identity without
    // copying descriptor maps or collecting values from the graph at planning time.
    pub(super) source_schema: Option<Catalog>,
    pub(super) parameter_scalar_types: BTreeMap<Value, hawdb_core::PropertyType>,
    statistics_parameter_values: BTreeMap<Value, Value>,
    pub(super) assume_all_indexes: bool,
    pub(super) equality_property_indexes: BTreeSet<(String, String)>,
    pub(super) composite_property_indexes: BTreeSet<(String, Vec<String>)>,
    pub(super) range_property_indexes: BTreeSet<(String, String)>,
    pub(super) ordered_range_indexes: BTreeSet<(String, String)>,
    pub(super) ordered_composite_indexes:
        BTreeMap<(String, Vec<String>), Vec<hawdb_core::PropertyType>>,
    pub(super) full_text_property_indexes: BTreeSet<(String, String)>,
    property_equality_row_count: Option<((String, String), u64)>,
    joint_statistics: std::sync::Arc<joint::Statistics>,

    statistics: std::sync::Arc<OptimizerCatalogStatistics>,
}

#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct OptimizerCatalogIndexes {
    pub(super) equality_property_indexes: BTreeSet<(String, String)>,
    pub(super) composite_property_indexes: BTreeSet<(String, Vec<String>)>,
    pub(super) range_property_indexes: BTreeSet<(String, String)>,
    pub(super) full_text_property_indexes: BTreeSet<(String, String)>,
}

#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct OptimizerCatalogStatistics {
    pub(super) label_counts: BTreeMap<String, u64>,
    pub(super) rel_type_counts: BTreeMap<String, u64>,
    pub(super) rel_type_source_counts: BTreeMap<String, u64>,
    pub(super) rel_type_target_counts: BTreeMap<String, u64>,
    pub(super) path_counts: BTreeMap<(String, String, String), u64>,
    pub(super) path_source_distinct_counts: BTreeMap<(String, String, String), u64>,
    pub(super) path_target_distinct_counts: BTreeMap<(String, String, String), u64>,
    pub(super) bounded_path_counts: BTreeMap<(String, String, String, usize), u64>,
    pub(super) bounded_path_complete_through_hop: Option<usize>,
    pub(super) bounded_path_source_distinct_counts: BTreeMap<(String, String, String, usize), u64>,
    pub(super) bounded_path_target_distinct_counts: BTreeMap<(String, String, String, usize), u64>,
    pub(super) property_index_statistics: BTreeMap<(String, String), OptimizerIndexStatistics>,
    pub(super) composite_index_statistics:
        BTreeMap<(String, Vec<String>), OptimizerIndexStatistics>,
    pub(super) property_distinct_counts: BTreeMap<(String, String), u64>,
    pub(super) rel_property_distinct_counts: BTreeMap<(String, String), u64>,
    pub(super) property_histograms: BTreeMap<(String, String), Vec<Value>>,
    pub(super) rel_property_histograms: BTreeMap<(String, String), Vec<Value>>,
    pub(super) sampled_property_histograms: BTreeMap<(String, String), bool>,
    pub(super) sampled_rel_property_histograms: BTreeMap<(String, String), bool>,
    pub(super) property_distributions:
        std::sync::Arc<BTreeMap<(String, String), hawdb_core::CompressedHistogram>>,
    pub(super) rel_property_distributions:
        std::sync::Arc<BTreeMap<(String, String), hawdb_core::CompressedHistogram>>,
    /// Every node, labeled or not; `None` falls back to the label counts.
    pub(super) node_count: Option<u64>,
}

/// Converts storage-neutral schema and statistics into optimizer cost inputs.
///
/// Basic cardinalities remain usable while an advanced statistics refresh is
/// incomplete; only advanced histograms, path counts, and index samples are
/// withheld in that state.
#[doc(hidden)]
pub fn optimizer_catalog_from_graph_statistics(
    catalog: &Catalog,
    statistics: &GraphStatistics,
) -> OptimizerCatalog {
    let advanced_statistics = statistics
        .advanced_statistics_complete
        .then_some(statistics);
    let equality_property_indexes = catalog.property_indexes().filter_map(|index| {
        if index.kind != IndexKind::Equality {
            return None;
        }
        catalog
            .label_name(index.label_id)
            .map(|label| (label.to_string(), index.property.clone()))
    });
    let composite_property_indexes = catalog.composite_property_indexes().filter_map(|index| {
        catalog
            .label_name(index.label_id)
            .map(|label| (label.to_string(), index.properties.clone()))
    });
    let range_property_indexes = catalog.property_indexes().filter_map(|index| {
        if index.kind != IndexKind::Range {
            return None;
        }
        catalog
            .label_name(index.label_id)
            .map(|label| (label.to_string(), index.property.clone()))
    });
    let full_text_property_indexes = catalog.property_indexes().filter_map(|index| {
        if index.kind != IndexKind::FullText {
            return None;
        }
        catalog
            .label_name(index.label_id)
            .map(|label| (label.to_string(), index.property.clone()))
    });
    let label_counts = statistics
        .label_counts
        .iter()
        .filter_map(|(label_id, count)| {
            catalog
                .label_name(*label_id)
                .map(|label| (label.to_string(), *count))
        });
    let rel_type_counts = statistics
        .rel_type_counts
        .iter()
        .filter_map(|(rel_type_id, count)| {
            catalog
                .rel_type_name(*rel_type_id)
                .map(|rel_type| (rel_type.to_string(), *count))
        });
    let rel_type_source_counts = advanced_statistics
        .into_iter()
        .flat_map(|statistics| statistics.rel_type_source_counts.iter())
        .filter_map(|(rel_type_id, count)| {
            catalog
                .rel_type_name(*rel_type_id)
                .map(|rel_type| (rel_type.to_string(), *count))
        });
    let rel_type_target_counts = advanced_statistics
        .into_iter()
        .flat_map(|statistics| statistics.rel_type_target_counts.iter())
        .filter_map(|(rel_type_id, count)| {
            catalog
                .rel_type_name(*rel_type_id)
                .map(|rel_type| (rel_type.to_string(), *count))
        });
    let path_counts = advanced_statistics
        .into_iter()
        .flat_map(|statistics| statistics.path_counts.iter())
        .filter_map(|((source_label_id, rel_type_id, target_label_id), count)| {
            Some((
                (
                    catalog.label_name(*source_label_id)?.to_string(),
                    catalog.rel_type_name(*rel_type_id)?.to_string(),
                    catalog.label_name(*target_label_id)?.to_string(),
                ),
                *count,
            ))
        });
    let path_source_distinct_counts = advanced_statistics
        .into_iter()
        .flat_map(|statistics| statistics.path_source_distinct_counts.iter())
        .filter_map(|((source_label_id, rel_type_id, target_label_id), count)| {
            Some((
                (
                    catalog.label_name(*source_label_id)?.to_string(),
                    catalog.rel_type_name(*rel_type_id)?.to_string(),
                    catalog.label_name(*target_label_id)?.to_string(),
                ),
                *count,
            ))
        });
    let path_target_distinct_counts = advanced_statistics
        .into_iter()
        .flat_map(|statistics| statistics.path_target_distinct_counts.iter())
        .filter_map(|((source_label_id, rel_type_id, target_label_id), count)| {
            Some((
                (
                    catalog.label_name(*source_label_id)?.to_string(),
                    catalog.rel_type_name(*rel_type_id)?.to_string(),
                    catalog.label_name(*target_label_id)?.to_string(),
                ),
                *count,
            ))
        });
    let bounded_path_counts = advanced_statistics
        .into_iter()
        .flat_map(|statistics| statistics.bounded_path_counts.iter())
        .filter_map(
            |((source_label_id, rel_type_id, target_label_id, hops), count)| {
                Some((
                    (
                        catalog.label_name(*source_label_id)?.to_string(),
                        catalog.rel_type_name(*rel_type_id)?.to_string(),
                        catalog.label_name(*target_label_id)?.to_string(),
                        *hops,
                    ),
                    *count,
                ))
            },
        );
    let bounded_path_source_distinct_counts = advanced_statistics
        .into_iter()
        .flat_map(|statistics| statistics.bounded_path_source_distinct_counts.iter())
        .filter_map(
            |((source_label_id, rel_type_id, target_label_id, hops), count)| {
                Some((
                    (
                        catalog.label_name(*source_label_id)?.to_string(),
                        catalog.rel_type_name(*rel_type_id)?.to_string(),
                        catalog.label_name(*target_label_id)?.to_string(),
                        *hops,
                    ),
                    *count,
                ))
            },
        );
    let bounded_path_target_distinct_counts = advanced_statistics
        .into_iter()
        .flat_map(|statistics| statistics.bounded_path_target_distinct_counts.iter())
        .filter_map(
            |((source_label_id, rel_type_id, target_label_id, hops), count)| {
                Some((
                    (
                        catalog.label_name(*source_label_id)?.to_string(),
                        catalog.rel_type_name(*rel_type_id)?.to_string(),
                        catalog.label_name(*target_label_id)?.to_string(),
                        *hops,
                    ),
                    *count,
                ))
            },
        );
    let property_distinct_counts = advanced_statistics
        .into_iter()
        .flat_map(|statistics| statistics.property_distinct_counts.iter())
        .filter_map(|((label_id, property), count)| {
            catalog
                .label_name(*label_id)
                .map(|label| ((label.to_string(), property.clone()), *count))
        });
    let property_histograms = advanced_statistics
        .into_iter()
        .flat_map(|statistics| statistics.property_histograms.iter())
        .filter_map(|((label_id, property), values)| {
            catalog
                .label_name(*label_id)
                .map(|label| ((label.to_string(), property.clone()), values.clone()))
        });
    let sampled_property_histograms = advanced_statistics
        .into_iter()
        .flat_map(|statistics| statistics.sampled_property_histograms.iter())
        .filter_map(|((label_id, property), sampled)| {
            catalog
                .label_name(*label_id)
                .map(|label| ((label.to_string(), property.clone()), *sampled))
        });
    let rel_property_distinct_counts = advanced_statistics
        .into_iter()
        .flat_map(|statistics| statistics.rel_property_distinct_counts.iter())
        .filter_map(|((rel_type_id, property), count)| {
            catalog
                .rel_type_name(*rel_type_id)
                .map(|rel_type| ((rel_type.to_string(), property.clone()), *count))
        });
    let rel_property_histograms = advanced_statistics
        .into_iter()
        .flat_map(|statistics| statistics.rel_property_histograms.iter())
        .filter_map(|((rel_type_id, property), values)| {
            catalog
                .rel_type_name(*rel_type_id)
                .map(|rel_type| ((rel_type.to_string(), property.clone()), values.clone()))
        });
    let sampled_rel_property_histograms = advanced_statistics
        .into_iter()
        .flat_map(|statistics| statistics.sampled_rel_property_histograms.iter())
        .filter_map(|((rel_type_id, property), sampled)| {
            catalog
                .rel_type_name(*rel_type_id)
                .map(|rel_type| ((rel_type.to_string(), property.clone()), *sampled))
        });
    let property_index_statistics = catalog.property_indexes().filter_map(|index| {
        if index.kind == IndexKind::FullText {
            return None;
        }
        let statistics = advanced_statistics?;
        let sample = statistics.index_samples.get(&index.id)?;
        let distinct_count = sample.estimated_unique_values()?;
        let label = catalog.label_name(index.label_id)?;
        Some((
            (label.to_string(), index.property.clone()),
            OptimizerIndexStatistics {
                index_size: sample.index_size,
                distinct_count,
            },
        ))
    });
    let composite_index_statistics = catalog.composite_property_indexes().filter_map(|index| {
        let statistics = advanced_statistics?;
        let sample = statistics.index_samples.get(&index.id)?;
        let distinct_count = sample.estimated_unique_values()?;
        let label = catalog.label_name(index.label_id)?;
        Some((
            (label.to_string(), index.properties.clone()),
            OptimizerIndexStatistics {
                index_size: sample.index_size,
                distinct_count,
            },
        ))
    });
    OptimizerCatalog::new(
        OptimizerCatalogIndexes::new(
            equality_property_indexes,
            composite_property_indexes,
            range_property_indexes,
            full_text_property_indexes,
        ),
        OptimizerCatalogStatistics::new(
            label_counts,
            rel_type_counts,
            rel_type_source_counts,
            path_counts,
            bounded_path_counts,
            property_distinct_counts,
            property_histograms,
        )
        .with_property_index_statistics(property_index_statistics)
        .with_composite_index_statistics(composite_index_statistics)
        .with_relationship_type_target_counts(rel_type_target_counts)
        .with_path_source_distinct_counts(path_source_distinct_counts)
        .with_path_target_distinct_counts(path_target_distinct_counts)
        .with_bounded_path_source_distinct_counts(bounded_path_source_distinct_counts)
        .with_bounded_path_target_distinct_counts(bounded_path_target_distinct_counts)
        .with_bounded_path_complete_through_hop(
            advanced_statistics.and_then(|statistics| statistics.bounded_path_complete_through_hop),
        )
        .with_relationship_property_distinct_counts(rel_property_distinct_counts)
        .with_relationship_property_histograms(rel_property_histograms)
        .with_sampled_property_histograms(sampled_property_histograms)
        .with_sampled_relationship_property_histograms(sampled_rel_property_histograms)
        .with_distributions(
            advanced_statistics
                .into_iter()
                .flat_map(|statistics| statistics.property_distributions.iter())
                .filter_map(|((label, property), histogram)| {
                    Some((
                        (catalog.label_name(*label)?.to_owned(), property.clone()),
                        histogram.clone(),
                    ))
                }),
            advanced_statistics
                .into_iter()
                .flat_map(|statistics| statistics.rel_property_distributions.iter())
                .filter_map(|((rel_type, property), histogram)| {
                    Some((
                        (
                            catalog.rel_type_name(*rel_type)?.to_owned(),
                            property.clone(),
                        ),
                        histogram.clone(),
                    ))
                }),
        )
        .with_node_count(statistics.node_count),
    )
    .with_source_schema(catalog)
}

// Query-local parameter proofs and point overrides share every statistics map.
// Mutation is only used while constructing catalogs and in synthetic fixtures.
impl std::ops::Deref for OptimizerCatalog {
    type Target = OptimizerCatalogStatistics;

    fn deref(&self) -> &Self::Target {
        &self.statistics
    }
}

impl std::ops::DerefMut for OptimizerCatalog {
    fn deref_mut(&mut self) -> &mut Self::Target {
        std::sync::Arc::make_mut(&mut self.statistics)
    }
}

impl OptimizerCatalog {
    fn with_source_schema(mut self, schema: &Catalog) -> Self {
        self.source_schema = Some(schema.clone());
        self
    }

    pub fn new(indexes: OptimizerCatalogIndexes, statistics: OptimizerCatalogStatistics) -> Self {
        let joint_statistics = joint::canonical_statistics(
            &statistics.composite_index_statistics,
            &indexes.composite_property_indexes,
        );
        Self {
            source_schema: None,
            parameter_scalar_types: BTreeMap::new(),
            statistics_parameter_values: BTreeMap::new(),
            assume_all_indexes: false,
            equality_property_indexes: indexes.equality_property_indexes,
            composite_property_indexes: indexes.composite_property_indexes,
            range_property_indexes: indexes.range_property_indexes,
            ordered_range_indexes: BTreeSet::new(),
            ordered_composite_indexes: BTreeMap::new(),
            full_text_property_indexes: indexes.full_text_property_indexes,
            property_equality_row_count: None,
            joint_statistics: std::sync::Arc::new(joint_statistics),
            statistics: std::sync::Arc::new(statistics),
        }
    }

    /// Supplies snapshot-local counts for a single bound equality query.
    /// These counts are query cost inputs, not whole-index statistics. A caller
    /// must not reuse this catalog for another predicate on the same property.
    #[doc(hidden)]
    pub fn with_property_equality_row_count(
        mut self,
        label: String,
        property: String,
        rows: u64,
    ) -> Self {
        self.property_equality_row_count = Some(((label, property), rows));
        self
    }

    pub(super) fn query_local_property_eq_rows(&self, label: &str, property: &str) -> Option<u64> {
        self.property_equality_row_count
            .as_ref()
            .filter(|((local_label, local_property), _)| {
                local_label == label && local_property == property
            })
            .map(|(_, rows)| *rows)
    }

    /// Opts declared range indexes into ascending `Value::cmp` delivery.
    /// The execution engine must guarantee this for full and projected scans,
    /// including checkpoint/delta merging. Descriptors do not imply ordering.
    pub fn with_ordered_range_indexes(
        mut self,
        indexes: impl IntoIterator<Item = (String, String)>,
    ) -> Self {
        self.ordered_range_indexes = indexes
            .into_iter()
            .filter(|index| self.range_property_indexes.contains(index))
            .collect();
        self
    }

    /// Opt in only with enforced non-NULL ordered suffixes, a unique final key and a
    /// read-view capability that supports complete bidirectional delivery.
    pub fn with_ordered_composite_indexes(
        mut self,
        indexes: impl IntoIterator<Item = (String, Vec<(String, hawdb_core::PropertyType)>)>,
    ) -> Self {
        self.ordered_composite_indexes = indexes
            .into_iter()
            .filter_map(|(label, columns)| {
                let properties = columns
                    .iter()
                    .map(|(property, _)| property.clone())
                    .collect::<Vec<_>>();
                (properties.len() >= 3
                    && self
                        .composite_property_indexes
                        .contains(&(label.clone(), properties.clone()))
                    && columns[columns.len() - 2..].iter().all(|(_, kind)| {
                        matches!(
                            kind,
                            hawdb_core::PropertyType::Int | hawdb_core::PropertyType::String
                        )
                    }))
                .then(|| {
                    (
                        (label, properties),
                        columns.into_iter().map(|(_, kind)| kind).collect(),
                    )
                })
            })
            .collect();
        self
    }

    /// Query-local proofs for opaque parameter slots; never shared across shapes.
    #[doc(hidden)]
    pub fn with_parameter_scalar_types(
        mut self,
        types: BTreeMap<Value, hawdb_core::PropertyType>,
    ) -> Self {
        self.parameter_scalar_types = types;
        self
    }

    pub(super) fn scalar_type(&self, value: &Value) -> Option<hawdb_core::PropertyType> {
        use hawdb_core::PropertyType;
        match value {
            Value::Int(_) => Some(PropertyType::Int),
            Value::String(_) => Some(PropertyType::String),
            Value::Bool(_) => Some(PropertyType::Bool),
            _ => self.parameter_scalar_types.get(value).copied(),
        }
    }

    pub(super) fn optimistic() -> Self {
        Self {
            assume_all_indexes: true,
            ..Self::default()
        }
    }

    pub(super) fn has_property_index(&self, label: &str, property: &str) -> bool {
        self.assume_all_indexes
            || self
                .equality_property_indexes
                .contains(&(label.to_string(), property.to_string()))
    }

    pub(super) fn has_range_property_index(&self, label: &str, property: &str) -> bool {
        self.assume_all_indexes
            || self
                .range_property_indexes
                .contains(&(label.to_string(), property.to_string()))
    }

    pub(super) fn has_full_text_property_index(&self, label: &str, property: &str) -> bool {
        self.assume_all_indexes
            || self
                .full_text_property_indexes
                .contains(&(label.to_string(), property.to_string()))
    }

    pub(super) fn has_composite_property_index(&self, label: &str, properties: &[String]) -> bool {
        self.assume_all_indexes
            || self
                .composite_property_indexes
                .contains(&(label.to_string(), properties.to_vec()))
    }

    pub(super) fn composite_property_indexes_for_label(&self, label: &str) -> Vec<Vec<String>> {
        if self.assume_all_indexes {
            return Vec::new();
        }
        self.composite_property_indexes
            .iter()
            .filter_map(|(candidate_label, properties)| {
                if candidate_label == label {
                    Some(properties.clone())
                } else {
                    None
                }
            })
            .collect()
    }

    pub(super) fn label_count(&self, label: &str) -> u64 {
        if !label.contains(':') {
            return self.label_counts.get(label).copied().unwrap_or(1).max(1);
        }
        // Repeated-label patterns (e.g. `:Post:Comment`) match any listed label.
        // Sum each distinct known label's count (missing labels contribute 0),
        // bounded by `node_count` when known, and keep the optimizer's 1-row floor.
        let mut seen = BTreeSet::new();
        let mut total = 0u64;
        for part in label.split(':') {
            if part.is_empty() || !seen.insert(part) {
                continue;
            }
            if let Some(count) = self.label_counts.get(part).copied() {
                total = total.saturating_add(count);
            }
        }
        self.node_count
            .map_or(total, |nodes| total.min(nodes))
            .max(1)
    }

    /// Nodes a scan of `label` visits: the label's nodes (or the deduplicated
    /// sum across a repeated-label pattern), or every node for an empty label.
    pub(super) fn scan_population(&self, label: &str) -> u64 {
        if !label.is_empty() {
            return self.label_count(label);
        }
        self.node_count
            .unwrap_or_else(|| {
                self.label_counts
                    .values()
                    .fold(0u64, |total, count| total.saturating_add(*count))
            })
            .max(1)
    }

    /// Relationships of `rel_type` whose properties equal `rel_properties`
    /// and, with `rel_property_in`, whose property is one of the distinct
    /// non-NULL listed values (#1548). The relationship property index
    /// answers for the type whatever the endpoint labels, so these bound the
    /// seeds of any source.
    pub(super) fn estimate_seeded_relationships(
        &self,
        rel_type: &str,
        rel_properties: &BTreeMap<String, Value>,
        rel_property_in: Option<(&str, &[Value])>,
    ) -> u64 {
        let mut properties = rel_properties.clone();
        let mut listed = 1u64;
        if let Some((property, values)) = rel_property_in {
            let (distinct_count, first) = if values.len() <= 16 {
                let mut distinct = Vec::with_capacity(values.len());
                for value in values {
                    if !matches!(value, Value::Null) && !distinct.contains(&value) {
                        distinct.push(value);
                    }
                }
                (distinct.len(), distinct.first().copied())
            } else {
                let mut seen = std::collections::HashSet::with_capacity(values.len());
                let mut first = None;
                for value in values {
                    if !matches!(value, Value::Null) && seen.insert(value) {
                        first.get_or_insert(value);
                    }
                }
                (seen.len(), first)
            };
            let Some(first) = first else {
                return 0;
            };
            if !properties.contains_key(property) {
                listed = distinct_count as u64;
                properties.insert(property.to_string(), first.clone());
            }
        }
        let product = properties
            .keys()
            .map(|property| self.rel_property_distinct_count(rel_type, property).max(1))
            .fold(1u64, |total, count| total.saturating_mul(count));
        self.traversable_relationship_count(rel_type)
            .div_ceil(product.max(1))
            .max(1)
            .saturating_mul(listed)
    }

    pub(super) fn relationship_count(&self, rel_type: &str) -> u64 {
        self.rel_type_counts
            .get(rel_type)
            .copied()
            .unwrap_or(1)
            .max(1)
    }

    /// Relationships a traversal of `rel_type` may visit; an untyped pattern
    /// (empty type) may visit every relationship.
    pub(super) fn traversable_relationship_count(&self, rel_type: &str) -> u64 {
        if rel_type.is_empty() {
            self.rel_type_counts
                .values()
                .fold(0u64, |total, count| total.saturating_add(*count))
                .max(1)
        } else {
            self.relationship_count(rel_type)
        }
    }

    pub(super) fn path_source_distinct_count(
        &self,
        source_label: &str,
        rel_type: &str,
        target_label: &str,
    ) -> Option<u64> {
        self.path_source_distinct_counts
            .get(&(
                source_label.to_string(),
                rel_type.to_string(),
                target_label.to_string(),
            ))
            .copied()
    }

    pub(super) fn path_target_distinct_count(
        &self,
        source_label: &str,
        rel_type: &str,
        target_label: &str,
    ) -> Option<u64> {
        self.path_target_distinct_counts
            .get(&(
                source_label.to_string(),
                rel_type.to_string(),
                target_label.to_string(),
            ))
            .copied()
    }

    pub(super) fn bounded_path_source_distinct_count(
        &self,
        source_label: &str,
        rel_type: &str,
        target_label: &str,
        min_hops: usize,
        max_hops: usize,
    ) -> Option<u64> {
        self.bounded_path_distinct_count(
            &self.bounded_path_source_distinct_counts,
            source_label,
            rel_type,
            target_label,
            min_hops,
            max_hops,
        )
    }

    pub(super) fn bounded_path_target_distinct_count(
        &self,
        source_label: &str,
        rel_type: &str,
        target_label: &str,
        min_hops: usize,
        max_hops: usize,
    ) -> Option<u64> {
        self.bounded_path_distinct_count(
            &self.bounded_path_target_distinct_counts,
            source_label,
            rel_type,
            target_label,
            min_hops,
            max_hops,
        )
    }

    pub(super) fn bounded_path_distinct_count(
        &self,
        counts: &BTreeMap<(String, String, String, usize), u64>,
        source_label: &str,
        rel_type: &str,
        target_label: &str,
        min_hops: usize,
        max_hops: usize,
    ) -> Option<u64> {
        let mut total = 0_u64;
        let mut found = false;
        // Not `clamp`: `min_hops` may exceed the estimate limit.
        let last_hop = if max_hops > MAX_ESTIMATED_HOPS {
            MAX_ESTIMATED_HOPS.max(min_hops)
        } else {
            max_hops.max(min_hops)
        };
        for hop in min_hops..=last_hop {
            if let Some(count) = counts.get(&(
                source_label.to_string(),
                rel_type.to_string(),
                target_label.to_string(),
                hop,
            )) {
                found = true;
                total = total.saturating_add(*count);
            }
        }
        found.then_some(total.max(1))
    }

    pub(super) fn distinct_count(&self, label: &str, property: &str) -> u64 {
        self.property_index_statistics
            .get(&(label.to_string(), property.to_string()))
            .map(|statistics| statistics.distinct_count)
            .or_else(|| {
                self.property_distinct_counts
                    .get(&(label.to_string(), property.to_string()))
                    .copied()
            })
            .unwrap_or_else(|| self.label_count(label).max(1))
    }

    pub(super) fn estimate_property_index_eq_rows(&self, label: &str, property: &str) -> u64 {
        if let Some(rows) = self.query_local_property_eq_rows(label, property) {
            return rows.min(self.label_count(label)).max(1);
        }
        self.property_index_statistics
            .get(&(label.to_string(), property.to_string()))
            .map(|statistics| {
                statistics
                    .index_size
                    .div_ceil(statistics.distinct_count.max(1))
                    .min(self.label_count(label))
                    .max(1)
            })
            .unwrap_or_else(|| {
                self.label_count(label)
                    .div_ceil(self.distinct_count(label, property).max(1))
                    .max(1)
            })
    }

    pub(super) fn estimate_property_index_in_rows(
        &self,
        label: &str,
        property: &str,
        value_count: u64,
    ) -> u64 {
        let upper_bound = self
            .property_index_statistics
            .get(&(label.to_string(), property.to_string()))
            .map_or_else(
                || self.label_count(label),
                |statistics| statistics.index_size.min(self.label_count(label)),
            );
        self.estimate_property_index_eq_rows(label, property)
            .saturating_mul(value_count)
            .min(upper_bound)
            .max(1)
    }

    pub(super) fn composite_distinct_count(&self, label: &str, properties: &[String]) -> u64 {
        self.composite_index_statistics
            .get(&(label.to_string(), properties.to_vec()))
            .map(|statistics| statistics.distinct_count)
            .unwrap_or_else(|| {
                properties
                    .iter()
                    .map(|property| self.distinct_count(label, property).max(1))
                    .fold(1_u64, |product, distinct| product.saturating_mul(distinct))
                    .max(1)
            })
    }

    pub(super) fn estimate_composite_property_index_rows(
        &self,
        label: &str,
        properties: &[String],
    ) -> u64 {
        self.composite_index_statistics
            .get(&(label.to_string(), properties.to_vec()))
            .map(|statistics| {
                statistics
                    .index_size
                    .div_ceil(statistics.distinct_count.max(1))
                    .min(self.label_count(label))
                    .max(1)
            })
            .unwrap_or_else(|| {
                self.label_count(label)
                    .div_ceil(self.composite_distinct_count(label, properties))
                    .max(1)
            })
    }

    pub(super) fn estimate_composite_prefix_range_rows(
        &self,
        label: &str,
        index_properties: &[String],
        equality_properties: &[String],
        range_property: &str,
        lower: Option<&ValueRangeBound>,
        upper: Option<&ValueRangeBound>,
    ) -> u64 {
        let label_count = self.label_count(label);
        let equality_distinct = equality_properties
            .iter()
            .map(|property| self.distinct_count(label, property).max(1))
            .fold(1u64, u64::saturating_mul);
        let equality_rows = label_count.div_ceil(equality_distinct).max(1);
        let range_rows = self.estimate_range_bounds_rows(label, range_property, lower, upper);
        let estimated = equality_rows
            .saturating_mul(range_rows)
            .div_ceil(label_count)
            .max(1);
        self.composite_index_statistics
            .get(&(label.to_string(), index_properties.to_vec()))
            .map_or(estimated, |statistics| {
                estimated.min(statistics.index_size.max(1))
            })
    }

    pub(super) fn known_distinct_count(&self, label: &str, property: &str) -> Option<u64> {
        self.property_index_statistics
            .get(&(label.to_string(), property.to_string()))
            .map(|statistics| statistics.distinct_count)
            .or_else(|| {
                self.property_distinct_counts
                    .get(&(label.to_string(), property.to_string()))
                    .copied()
            })
    }

    pub(super) fn known_rel_property_distinct_count(
        &self,
        rel_type: &str,
        property: &str,
    ) -> Option<u64> {
        self.rel_property_distinct_counts
            .get(&(rel_type.to_string(), property.to_string()))
            .copied()
    }

    pub(super) fn rel_property_distinct_count(&self, rel_type: &str, property: &str) -> u64 {
        self.rel_property_distinct_counts
            .get(&(rel_type.to_string(), property.to_string()))
            .copied()
            .unwrap_or_else(|| {
                self.rel_type_counts
                    .get(rel_type)
                    .copied()
                    .unwrap_or(1)
                    .max(1)
            })
    }

    pub(super) fn estimate_rel_property_eq_rows(
        &self,
        rel_type: &str,
        property: &str,
        input_rows: u64,
    ) -> u64 {
        input_rows
            .div_ceil(self.rel_property_distinct_count(rel_type, property).max(1))
            .max(1)
    }

    pub(super) fn estimate_rel_property_not_eq_rows(
        &self,
        rel_type: &str,
        property: &str,
        input_rows: u64,
    ) -> u64 {
        input_rows
            .saturating_sub(self.estimate_rel_property_eq_rows(rel_type, property, input_rows))
    }

    pub(super) fn estimate_rel_property_in_rows(
        &self,
        rel_type: &str,
        property: &str,
        values: &[Value],
        input_rows: u64,
    ) -> u64 {
        if values.is_empty() {
            return 0;
        }
        if let Some(histogram) = self.rel_property_distribution(rel_type, property) {
            let values = values
                .iter()
                .map(|value| self.statistics_value(value))
                .collect::<BTreeSet<_>>();
            if values
                .iter()
                .all(|value| distribution::compatible(histogram, value))
            {
                return values
                    .into_iter()
                    .fold(0_u64, |rows, value| {
                        rows.saturating_add(
                            histogram
                                .equality(
                                    value,
                                    input_rows,
                                    self.known_rel_property_distinct_count(rel_type, property),
                                )
                                .rows,
                        )
                    })
                    .min(input_rows)
                    .max(1);
            }
        }
        let distinct_count = self.rel_property_distinct_count(rel_type, property).max(1);
        let value_count = values
            .iter()
            .collect::<BTreeSet<_>>()
            .len()
            .min(distinct_count as usize) as u64;
        input_rows
            .saturating_mul(value_count)
            .div_ceil(distinct_count)
            .max(1)
    }

    pub(super) fn estimate_rel_property_string_match_rows(
        &self,
        rel_type: &str,
        property: &str,
        input_rows: u64,
        max_divisor: u64,
    ) -> u64 {
        let divisor = self
            .rel_property_distinct_count(rel_type, property)
            .max(1)
            .min(max_divisor)
            .max(1);
        input_rows.div_ceil(divisor).max(1)
    }

    pub(super) fn estimate_rel_property_null_rows(
        &self,
        rel_type: &str,
        property: &str,
        input_rows: u64,
    ) -> u64 {
        if let Some(histogram) = self.rel_property_distribution(rel_type, property) {
            return histogram.nulls(input_rows).rows.max(1);
        }

        let distinct_count = self.rel_property_distinct_count(rel_type, property).max(1);
        input_rows
            .div_ceil(distinct_count.min(NULL_SELECTIVITY_DIVISOR_CAP))
            .max(1)
    }

    pub(super) fn estimate_rel_property_not_null_rows(
        &self,
        rel_type: &str,
        property: &str,
        input_rows: u64,
    ) -> u64 {
        input_rows
            .saturating_sub(self.estimate_rel_property_null_rows(rel_type, property, input_rows))
            .max(1)
    }

    pub(super) fn estimate_rel_property_range_rows(
        &self,
        rel_type: &str,
        property: &str,
        op: ComparisonOp,
        value: &Value,
        input_rows: u64,
    ) -> u64 {
        if let Some(rows) =
            self.distribution_comparison_rows(rel_type, property, op, value, input_rows, true)
        {
            return rows;
        }

        let key = (rel_type.to_string(), property.to_string());
        let Some(histogram) = self
            .rel_property_histograms
            .get(&key)
            .filter(|values| !values.is_empty())
        else {
            return input_rows.div_ceil(RANGE_SELECTIVITY_DIVISOR).max(1);
        };
        let matching_values = histogram
            .iter()
            .filter(|candidate| compare_histogram_value(candidate, op, value))
            .count() as u64;
        estimate_histogram_rows(
            input_rows,
            matching_values,
            histogram.len() as u64,
            self.sampled_rel_property_histograms
                .get(&key)
                .copied()
                .unwrap_or(false),
        )
    }

    pub(super) fn estimate_range_rows(
        &self,
        label: &str,
        property: &str,
        op: ComparisonOp,
        value: &Value,
    ) -> u64 {
        if let Some(rows) = self.distribution_comparison_rows(
            label,
            property,
            op,
            value,
            self.label_count(label),
            false,
        ) {
            return rows;
        }

        let label_count = self.label_count(label);
        let key = (label.to_string(), property.to_string());
        let Some(histogram) = self
            .property_histograms
            .get(&key)
            .filter(|values| !values.is_empty())
        else {
            return label_count.div_ceil(RANGE_SELECTIVITY_DIVISOR).max(1);
        };
        let matching_values = histogram
            .iter()
            .filter(|candidate| compare_histogram_value(candidate, op, value))
            .count() as u64;
        estimate_histogram_rows(
            label_count,
            matching_values,
            histogram.len() as u64,
            self.sampled_property_histograms
                .get(&key)
                .copied()
                .unwrap_or(false),
        )
    }

    pub(super) fn estimate_property_eq_rows(
        &self,
        label: &str,
        property: &str,
        input_rows: u64,
    ) -> u64 {
        if let Some(rows) = self.query_local_property_eq_rows(label, property) {
            return rows.min(input_rows).max(1);
        }
        input_rows
            .div_ceil(self.distinct_count(label, property).max(1))
            .max(1)
    }

    pub(super) fn estimate_property_not_eq_rows(
        &self,
        label: &str,
        property: &str,
        input_rows: u64,
    ) -> u64 {
        input_rows.saturating_sub(self.estimate_property_eq_rows(label, property, input_rows))
    }

    pub(super) fn estimate_property_in_rows(
        &self,
        label: &str,
        property: &str,
        values: &[Value],
        input_rows: u64,
    ) -> u64 {
        if let Some(rows) = self.distribution_in_rows(label, property, values, input_rows) {
            return rows;
        }

        if values.is_empty() {
            return 0;
        }
        let distinct_count = self.distinct_count(label, property).max(1);
        let value_count = values
            .iter()
            .collect::<BTreeSet<_>>()
            .len()
            .min(distinct_count as usize) as u64;
        input_rows
            .saturating_mul(value_count)
            .div_ceil(distinct_count)
            .max(1)
    }

    pub(super) fn estimate_property_string_match_rows(
        &self,
        label: &str,
        property: &str,
        input_rows: u64,
        max_divisor: u64,
    ) -> u64 {
        let divisor = self
            .distinct_count(label, property)
            .max(1)
            .min(max_divisor)
            .max(1);
        input_rows.div_ceil(divisor).max(1)
    }

    pub(super) fn estimate_property_null_rows(
        &self,
        label: &str,
        property: &str,
        input_rows: u64,
    ) -> u64 {
        if let Some(histogram) = self.property_distribution(label, property) {
            return histogram.nulls(input_rows).rows.max(1);
        }

        let distinct_count = self.distinct_count(label, property).max(1);
        input_rows
            .div_ceil(distinct_count.min(NULL_SELECTIVITY_DIVISOR_CAP))
            .max(1)
    }

    pub(super) fn estimate_property_not_null_rows(
        &self,
        label: &str,
        property: &str,
        input_rows: u64,
    ) -> u64 {
        input_rows
            .saturating_sub(self.estimate_property_null_rows(label, property, input_rows))
            .max(1)
    }

    pub(super) fn estimate_property_range_rows(
        &self,
        label: &str,
        property: &str,
        op: ComparisonOp,
        value: &Value,
        input_rows: u64,
    ) -> u64 {
        if let Some(rows) =
            self.distribution_comparison_rows(label, property, op, value, input_rows, false)
        {
            return rows;
        }

        let key = (label.to_string(), property.to_string());
        let Some(histogram) = self
            .property_histograms
            .get(&key)
            .filter(|values| !values.is_empty())
        else {
            return input_rows.div_ceil(RANGE_SELECTIVITY_DIVISOR).max(1);
        };
        let matching_values = histogram
            .iter()
            .filter(|candidate| compare_histogram_value(candidate, op, value))
            .count() as u64;
        estimate_histogram_rows(
            input_rows,
            matching_values,
            histogram.len() as u64,
            self.sampled_property_histograms
                .get(&key)
                .copied()
                .unwrap_or(false),
        )
    }

    pub(super) fn estimate_range_bounds_rows(
        &self,
        label: &str,
        property: &str,
        lower: Option<&ValueRangeBound>,
        upper: Option<&ValueRangeBound>,
    ) -> u64 {
        if let Some(rows) = self.distribution_range_rows(
            label,
            property,
            lower.map(|(value, inclusive)| (value, *inclusive)),
            upper.map(|(value, inclusive)| (value, *inclusive)),
            self.label_count(label),
            false,
        ) {
            return rows;
        }

        let label_count = self.label_count(label);
        let key = (label.to_string(), property.to_string());
        let Some(histogram) = self
            .property_histograms
            .get(&key)
            .filter(|values| !values.is_empty())
        else {
            return label_count.div_ceil(RANGE_SELECTIVITY_DIVISOR).max(1);
        };
        let matching_values = histogram
            .iter()
            .filter(|candidate| range_bound_matches(candidate, lower, upper))
            .count() as u64;
        estimate_histogram_rows(
            label_count,
            matching_values,
            histogram.len() as u64,
            self.sampled_property_histograms
                .get(&key)
                .copied()
                .unwrap_or(false),
        )
    }

    /// Positive facts remain usable without coverage. Absence is a zero only
    /// when the publisher completed every label/type pair through this hop.
    pub(super) fn bounded_path_count(
        &self,
        source_label: &str,
        rel_type: &str,
        target_label: &str,
        hop: usize,
    ) -> Option<u64> {
        if self
            .bounded_path_complete_through_hop
            .is_some_and(|horizon| hop > horizon)
        {
            return None;
        }
        self.bounded_path_counts
            .get(&(
                source_label.to_owned(),
                rel_type.to_owned(),
                target_label.to_owned(),
                hop,
            ))
            .copied()
            .or_else(|| {
                self.bounded_path_complete_through_hop
                    .filter(|horizon| hop > 0 && hop <= *horizon)
                    .map(|_| 0)
            })
    }

    pub(super) fn estimate_expand_rows(
        &self,
        source_label: &str,
        rel_type: &str,
        rel_properties: &BTreeMap<String, Value>,
        target_label: &str,
        min_hops: usize,
        max_hops: usize,
    ) -> ExpandEstimate {
        let path_count = self
            .path_counts
            .get(&(
                source_label.to_string(),
                rel_type.to_string(),
                target_label.to_string(),
            ))
            .copied();
        let rel_count = self.rel_type_counts.get(rel_type).copied().unwrap_or(1);
        let source_count = self
            .rel_type_source_counts
            .get(rel_type)
            .copied()
            .unwrap_or_else(|| self.label_count(source_label).max(1));
        let average_fanout = rel_count.div_ceil(source_count.max(1)).max(1);
        let one_hop = path_count.unwrap_or_else(|| {
            self.label_count(source_label)
                .min(self.label_count(target_label))
                .max(1)
        });
        let property_distinct_product = rel_properties
            .keys()
            .map(|property| self.rel_property_distinct_count(rel_type, property).max(1))
            .fold(1_u64, |acc, value| acc.saturating_mul(value))
            .max(1);
        let mut estimated_rows = 0_u64;
        let mut hop_rows = one_hop.max(1);
        let mut hop_estimates = Vec::new();
        for hop in 1..=max_hops.clamp(1, MAX_ESTIMATED_HOPS) {
            // A zero match count does not erase the failed traversal work represented
            // by this shared planning estimate. Preserve its conservative fallback.
            let exact_hop_rows = self
                .bounded_path_count(source_label, rel_type, target_label, hop)
                .filter(|count| *count > 0);
            let current_hop_rows = exact_hop_rows
                .unwrap_or(hop_rows)
                .div_ceil(property_distinct_product)
                .max(1);
            hop_estimates.push(HopEstimate {
                hop,
                rows: current_hop_rows,
                exact: exact_hop_rows.is_some(),
            });
            if hop >= min_hops {
                estimated_rows = estimated_rows.saturating_add(current_hop_rows);
            }
            hop_rows = current_hop_rows.max(1).saturating_mul(average_fanout);
        }
        ExpandEstimate {
            path_count,
            rel_count,
            source_count,
            average_fanout,
            property_distinct_product,
            estimated_rows: estimated_rows.max(1),
            hop_estimates,
        }
    }
}

fn estimate_histogram_rows(
    input_rows: u64,
    matching_values: u64,
    histogram_values: u64,
    sampled: bool,
) -> u64 {
    // A sampled CDF is finite evidence rather than an exhaustive rank table. Add-one
    // smoothing shrinks it toward the existing 50% fallback by a weight determined by
    // the actual sample size, while leaving complete histograms exact.
    let (matching_values, histogram_values) = if sampled {
        (
            matching_values.saturating_add(SAMPLED_HISTOGRAM_MATCH_PSEUDOCOUNT),
            histogram_values.saturating_add(SAMPLED_HISTOGRAM_TOTAL_PSEUDOCOUNT),
        )
    } else {
        (matching_values, histogram_values)
    };
    input_rows
        .saturating_mul(matching_values)
        .div_ceil(histogram_values.max(1))
        .max(1)
}

impl OptimizerCatalogIndexes {
    pub fn new(
        equality_property_indexes: impl IntoIterator<Item = (String, String)>,
        composite_property_indexes: impl IntoIterator<Item = (String, Vec<String>)>,
        range_property_indexes: impl IntoIterator<Item = (String, String)>,
        full_text_property_indexes: impl IntoIterator<Item = (String, String)>,
    ) -> Self {
        Self {
            equality_property_indexes: equality_property_indexes.into_iter().collect(),
            composite_property_indexes: composite_property_indexes.into_iter().collect(),
            range_property_indexes: range_property_indexes.into_iter().collect(),
            full_text_property_indexes: full_text_property_indexes.into_iter().collect(),
        }
    }
}

impl OptimizerCatalogStatistics {
    pub fn new(
        label_counts: impl IntoIterator<Item = (String, u64)>,
        rel_type_counts: impl IntoIterator<Item = (String, u64)>,
        rel_type_source_counts: impl IntoIterator<Item = (String, u64)>,
        path_counts: impl IntoIterator<Item = ((String, String, String), u64)>,
        bounded_path_counts: impl IntoIterator<Item = ((String, String, String, usize), u64)>,
        property_distinct_counts: impl IntoIterator<Item = ((String, String), u64)>,
        property_histograms: impl IntoIterator<Item = ((String, String), Vec<Value>)>,
    ) -> Self {
        Self {
            label_counts: label_counts.into_iter().collect(),
            rel_type_counts: rel_type_counts.into_iter().collect(),
            rel_type_source_counts: rel_type_source_counts.into_iter().collect(),
            rel_type_target_counts: BTreeMap::new(),
            path_counts: path_counts.into_iter().collect(),
            path_source_distinct_counts: BTreeMap::new(),
            path_target_distinct_counts: BTreeMap::new(),
            bounded_path_counts: bounded_path_counts.into_iter().collect(),
            bounded_path_complete_through_hop: None,
            bounded_path_source_distinct_counts: BTreeMap::new(),
            bounded_path_target_distinct_counts: BTreeMap::new(),
            property_index_statistics: BTreeMap::new(),
            composite_index_statistics: BTreeMap::new(),
            property_distinct_counts: property_distinct_counts.into_iter().collect(),
            rel_property_distinct_counts: BTreeMap::new(),
            property_histograms: property_histograms.into_iter().collect(),
            rel_property_histograms: BTreeMap::new(),
            sampled_property_histograms: BTreeMap::new(),
            sampled_rel_property_histograms: BTreeMap::new(),
            property_distributions: Default::default(),
            rel_property_distributions: Default::default(),
            node_count: None,
        }
    }

    pub fn with_node_count(mut self, node_count: u64) -> Self {
        self.node_count = Some(node_count);
        self
    }

    /// Declares complete directed bounded-path enumeration. None preserves
    /// the unknown-coverage fallback for legacy, truncated or synthetic maps.
    pub fn with_bounded_path_complete_through_hop(mut self, horizon: Option<usize>) -> Self {
        self.bounded_path_complete_through_hop = horizon;
        self
    }

    pub fn with_property_index_statistics(
        mut self,
        statistics: impl IntoIterator<Item = ((String, String), OptimizerIndexStatistics)>,
    ) -> Self {
        self.property_index_statistics = statistics.into_iter().collect();
        self
    }

    pub fn with_composite_index_statistics(
        mut self,
        statistics: impl IntoIterator<Item = ((String, Vec<String>), OptimizerIndexStatistics)>,
    ) -> Self {
        self.composite_index_statistics = statistics.into_iter().collect();
        self
    }

    pub fn with_relationship_property_distinct_counts(
        mut self,
        rel_property_distinct_counts: impl IntoIterator<Item = ((String, String), u64)>,
    ) -> Self {
        self.rel_property_distinct_counts = rel_property_distinct_counts.into_iter().collect();
        self
    }

    pub fn with_relationship_type_target_counts(
        mut self,
        rel_type_target_counts: impl IntoIterator<Item = (String, u64)>,
    ) -> Self {
        self.rel_type_target_counts = rel_type_target_counts.into_iter().collect();
        self
    }

    pub fn with_path_source_distinct_counts(
        mut self,
        path_source_distinct_counts: impl IntoIterator<Item = ((String, String, String), u64)>,
    ) -> Self {
        self.path_source_distinct_counts = path_source_distinct_counts.into_iter().collect();
        self
    }

    pub fn with_path_target_distinct_counts(
        mut self,
        path_target_distinct_counts: impl IntoIterator<Item = ((String, String, String), u64)>,
    ) -> Self {
        self.path_target_distinct_counts = path_target_distinct_counts.into_iter().collect();
        self
    }

    pub fn with_bounded_path_source_distinct_counts(
        mut self,
        bounded_path_source_distinct_counts: impl IntoIterator<
            Item = ((String, String, String, usize), u64),
        >,
    ) -> Self {
        self.bounded_path_source_distinct_counts =
            bounded_path_source_distinct_counts.into_iter().collect();
        self
    }

    pub fn with_bounded_path_target_distinct_counts(
        mut self,
        bounded_path_target_distinct_counts: impl IntoIterator<
            Item = ((String, String, String, usize), u64),
        >,
    ) -> Self {
        self.bounded_path_target_distinct_counts =
            bounded_path_target_distinct_counts.into_iter().collect();
        self
    }

    pub fn with_distributions(
        mut self,
        nodes: impl IntoIterator<Item = ((String, String), hawdb_core::CompressedHistogram)>,
        relationships: impl IntoIterator<Item = ((String, String), hawdb_core::CompressedHistogram)>,
    ) -> Self {
        self.property_distributions = std::sync::Arc::new(
            nodes
                .into_iter()
                .filter(|(_, histogram)| histogram.is_valid())
                .collect(),
        );
        self.rel_property_distributions = std::sync::Arc::new(
            relationships
                .into_iter()
                .filter(|(_, histogram)| histogram.is_valid())
                .collect(),
        );
        self
    }

    pub fn with_relationship_property_histograms(
        mut self,
        rel_property_histograms: impl IntoIterator<Item = ((String, String), Vec<Value>)>,
    ) -> Self {
        self.rel_property_histograms = rel_property_histograms.into_iter().collect();
        self
    }

    pub fn with_sampled_property_histograms(
        mut self,
        sampled_property_histograms: impl IntoIterator<Item = ((String, String), bool)>,
    ) -> Self {
        self.sampled_property_histograms = sampled_property_histograms.into_iter().collect();
        self
    }

    pub fn with_sampled_relationship_property_histograms(
        mut self,
        sampled_rel_property_histograms: impl IntoIterator<Item = ((String, String), bool)>,
    ) -> Self {
        self.sampled_rel_property_histograms =
            sampled_rel_property_histograms.into_iter().collect();
        self
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn graph_statistics_catalog_keeps_basic_counts_when_advanced_stats_are_incomplete() {
        let mut source_catalog = Catalog::default();
        let memory = source_catalog.get_or_create_label("Memory");
        let mut statistics = GraphStatistics {
            advanced_statistics_complete: false,
            bounded_path_complete_through_hop: Some(3),
            label_counts: BTreeMap::from([(memory, 64)]),
            property_distinct_counts: BTreeMap::from([((memory, "kind".to_string()), 4)]),
            property_histograms: BTreeMap::from([(
                (memory, "kind".to_string()),
                vec![Value::String("note".to_string())],
            )]),
            ..GraphStatistics::default()
        };

        let incomplete = optimizer_catalog_from_graph_statistics(&source_catalog, &statistics);
        assert_eq!(incomplete.label_count("Memory"), 64);
        assert_eq!(incomplete.known_distinct_count("Memory", "kind"), None);
        assert!(incomplete.property_histograms.is_empty());
        assert_eq!(incomplete.bounded_path_complete_through_hop, None);

        statistics.advanced_statistics_complete = true;
        let complete = optimizer_catalog_from_graph_statistics(&source_catalog, &statistics);
        assert_eq!(complete.label_count("Memory"), 64);
        assert_eq!(complete.bounded_path_complete_through_hop, Some(3));
        assert_eq!(complete.known_distinct_count("Memory", "kind"), Some(4));
        assert_eq!(
            complete.property_histograms,
            BTreeMap::from([(
                ("Memory".to_string(), "kind".to_string()),
                vec![Value::String("note".to_string())],
            )])
        );
    }

    #[test]
    fn range_cardinality_honors_half_open_histogram_bounds() {
        let catalog = OptimizerCatalog::new(
            OptimizerCatalogIndexes::default(),
            OptimizerCatalogStatistics::new(
                [("Memory".to_string(), 1_000)],
                [],
                [],
                [],
                [],
                [],
                [(
                    ("Memory".to_string(), "created_at".to_string()),
                    (0..100).map(Value::Int).collect::<Vec<_>>(),
                )],
            ),
        );

        assert_eq!(
            catalog.estimate_range_bounds_rows(
                "Memory",
                "created_at",
                Some(&(Value::Int(10), true)),
                Some(&(Value::Int(20), false)),
            ),
            100
        );
    }

    #[test]
    fn sampled_histograms_shrink_range_selectivity_toward_default() {
        let property_key = ("Memory".to_string(), "score".to_string());
        let rel_property_key = ("MENTIONS".to_string(), "score".to_string());
        let histogram = (0..100).map(Value::Int).collect::<Vec<_>>();
        let statistics = OptimizerCatalogStatistics::new(
            [("Memory".to_string(), 1_000)],
            [],
            [],
            [],
            [],
            [(property_key.clone(), 100)],
            [(property_key.clone(), histogram.clone())],
        )
        .with_relationship_property_histograms([(rel_property_key.clone(), histogram)]);
        let exhaustive =
            OptimizerCatalog::new(OptimizerCatalogIndexes::default(), statistics.clone());
        let sampled = OptimizerCatalog::new(
            OptimizerCatalogIndexes::default(),
            statistics
                .with_sampled_property_histograms([(property_key, true)])
                .with_sampled_relationship_property_histograms([(rel_property_key, true)]),
        );

        assert_eq!(
            exhaustive.estimate_range_rows("Memory", "score", ComparisonOp::Lt, &Value::Int(10)),
            100
        );
        assert_eq!(
            sampled.estimate_range_rows("Memory", "score", ComparisonOp::Lt, &Value::Int(10)),
            108
        );
        assert_eq!(
            sampled.estimate_property_range_rows(
                "Memory",
                "score",
                ComparisonOp::Lt,
                &Value::Int(10),
                1_000,
            ),
            108
        );
        assert_eq!(
            sampled.estimate_range_bounds_rows(
                "Memory",
                "score",
                None,
                Some(&(Value::Int(10), false)),
            ),
            108
        );
        assert_eq!(
            exhaustive.estimate_rel_property_range_rows(
                "MENTIONS",
                "score",
                ComparisonOp::Lt,
                &Value::Int(10),
                1_000,
            ),
            100
        );
        assert_eq!(
            sampled.estimate_rel_property_range_rows(
                "MENTIONS",
                "score",
                ComparisonOp::Lt,
                &Value::Int(10),
                1_000,
            ),
            108
        );
    }

    #[test]
    fn index_cardinality_uses_sparse_index_size_and_joint_ndv() {
        let statistics = OptimizerCatalogStatistics {
            label_counts: BTreeMap::from([("Memory".to_string(), 100)]),
            property_index_statistics: BTreeMap::from([(
                ("Memory".to_string(), "kind".to_string()),
                OptimizerIndexStatistics {
                    index_size: 10,
                    distinct_count: 2,
                },
            )]),
            composite_index_statistics: BTreeMap::from([(
                (
                    "Memory".to_string(),
                    vec!["kind".to_string(), "source_id".to_string()],
                ),
                OptimizerIndexStatistics {
                    index_size: 8,
                    distinct_count: 4,
                },
            )]),
            ..OptimizerCatalogStatistics::default()
        };
        let catalog = OptimizerCatalog::new(OptimizerCatalogIndexes::default(), statistics);

        assert_eq!(catalog.estimate_property_index_eq_rows("Memory", "kind"), 5);
        assert_eq!(
            catalog.estimate_property_index_in_rows("Memory", "kind", 10),
            10
        );
        assert_eq!(
            catalog.estimate_composite_property_index_rows(
                "Memory",
                &["kind".to_string(), "source_id".to_string()],
            ),
            2
        );
    }

    #[test]
    fn query_local_equality_counts_do_not_replace_whole_index_statistics() {
        let catalog = OptimizerCatalog::new(
            OptimizerCatalogIndexes::default(),
            OptimizerCatalogStatistics {
                label_counts: BTreeMap::from([("Item".into(), 100)]),
                property_index_statistics: BTreeMap::from([(
                    ("Item".into(), "id".into()),
                    OptimizerIndexStatistics {
                        index_size: 90,
                        distinct_count: 10,
                    },
                )]),
                ..OptimizerCatalogStatistics::default()
            },
        );
        let local = catalog
            .clone()
            .with_property_equality_row_count("Item".into(), "id".into(), 2);
        assert_eq!(catalog.estimate_property_index_eq_rows("Item", "id"), 9);
        assert_eq!(local.estimate_property_index_eq_rows("Item", "id"), 2);
        assert_eq!(local.estimate_property_eq_rows("Item", "id", 100), 2);
        assert_eq!(
            local.property_index_statistics,
            catalog.property_index_statistics
        );
        assert_eq!(
            local.estimate_property_index_eq_rows("Item", "other"),
            catalog.estimate_property_index_eq_rows("Item", "other")
        );
        let empty = catalog
            .clone()
            .with_property_equality_row_count("Item".into(), "id".into(), 0);
        assert_eq!(empty.estimate_property_index_eq_rows("Item", "id"), 1);
    }

    #[test]
    fn estimate_seeded_relationships_large_in_list_counts_distinct_non_null() {
        let catalog = OptimizerCatalog::new(
            OptimizerCatalogIndexes::default(),
            OptimizerCatalogStatistics {
                rel_type_counts: BTreeMap::from([("REL".into(), 10_000)]),
                ..OptimizerCatalogStatistics::default()
            },
        );
        let values: Vec<Value> = (0..128_i64)
            .map(|i| {
                if i % 8 == 0 {
                    Value::Null
                } else {
                    Value::Int(i % 64)
                }
            })
            .collect();
        let props = BTreeMap::new();
        let est = catalog.estimate_seeded_relationships("REL", &props, Some(("code", &values)));
        // 0..64 minus multiples of 8 (8 values) -> 56 distinct non-NULL values.
        let expected = 10_000_u64
            .div_ceil(catalog.rel_property_distinct_count("REL", "code").max(1))
            .max(1)
            .saturating_mul(56);
        assert_eq!(est, expected);
        assert_eq!(
            catalog.estimate_seeded_relationships("REL", &props, Some(("code", &[Value::Null]))),
            0
        );
        // Small-slice path (<= 16 values).
        let small = [Value::Int(1), Value::Null, Value::Int(1), Value::Int(2)];
        assert_eq!(
            catalog.estimate_seeded_relationships("REL", &props, Some(("code", &small))),
            10_000_u64
                .div_ceil(catalog.rel_property_distinct_count("REL", "code").max(1))
                .max(1)
                .saturating_mul(2)
        );
    }

    #[test]
    fn label_count_sums_distinct_known_labels_in_repeated_label_patterns() {
        let catalog = OptimizerCatalog::new(
            OptimizerCatalogIndexes::default(),
            OptimizerCatalogStatistics {
                label_counts: BTreeMap::from([
                    ("Post".into(), 200),
                    ("Comment".into(), 800),
                    ("Zero".into(), 0),
                    ("Huge".into(), u64::MAX),
                ]),
                ..OptimizerCatalogStatistics::default()
            },
        );

        assert_eq!(catalog.label_count("Post"), 200);
        assert_eq!(catalog.label_count("Post:Comment"), 1_000);
        assert_eq!(catalog.label_count("Comment:Post"), 1_000);
        assert_eq!(catalog.label_count("Post:Post:Comment"), 1_000);
        assert_eq!(catalog.label_count("Post:Missing"), 200);
        assert_eq!(catalog.label_count(":Post::Comment:"), 1_000);
        assert_eq!(catalog.label_count("MissingA:MissingB"), 1);
        assert_eq!(catalog.label_count("Zero:Missing"), 1);
        assert_eq!(catalog.label_count("::"), 1);
        assert_eq!(catalog.label_count("Huge:Post"), u64::MAX);
        assert_eq!(catalog.scan_population("Post:Comment"), 1_000);

        let mut capped = catalog.clone();
        capped.node_count = Some(900);
        assert_eq!(capped.label_count("Post:Comment"), 900);
        assert_eq!(capped.label_count("Post:Missing"), 200);
        assert_eq!(capped.scan_population("Post:Comment"), 900);

        capped.node_count = Some(0);
        assert_eq!(capped.label_count("Post:Comment"), 1);
    }
}
