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

//! Internal external-sort kernels for optimizer statistics refresh.
//!
//! Root storage owns graph traversal, user-option validation, epoch checks, and
//! publication. These kernels consume facts and return unpublished statistics.

use crate::file_io::{self as fs, File, OpenOptions};
use crate::text::{decode_string, decode_value, encode_string, encode_value};
use crate::{NodeId, NodeRecord};
use hawdb_core::{
    Catalog, GraphStatistics, HawDBError, IndexId, IndexStatisticsSample, LabelId, RelTypeId,
    Result, Value,
};
use std::cmp::Reverse;
use std::collections::{BTreeMap, BTreeSet, BinaryHeap};
use std::io::{BufRead, BufReader, BufWriter, Lines, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering as AtomicOrdering};
use std::sync::Arc;

mod policy;
pub use policy::{
    adaptive_histogram_sample_limit, node_property_supports_optimizer_statistics,
    relationship_property_supports_optimizer_statistics, sample_histogram_values,
    MAX_BOUNDED_PATH_STAT_HOPS, MAX_BOUNDED_PATH_STAT_VISITS, MAX_PROPERTY_HISTOGRAM_VALUES,
};

/// Resource limits for one external optimizer-statistics refresh.
///
/// The embedded facade supplies graph traversal and publication. Storage owns
/// the resource contract so every host uses the same validated bounds.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OptimizerStatisticsRefreshOptions {
    pub memory_budget_bytes: usize,
    pub max_spill_bytes: u64,
    pub max_spill_runs: usize,
    pub max_input_records: u64,
    pub max_generated_facts: u64,
    pub max_path_expansions: u64,
    pub spill_directory: PathBuf,
}

impl OptimizerStatisticsRefreshOptions {
    #[doc(hidden)]
    pub fn validate(&self) -> Result<()> {
        if self.memory_budget_bytes < 4096 {
            return Err(HawDBError::Semantic(
                "optimizer statistics refresh memory_budget_bytes must be at least 4096"
                    .to_string(),
            ));
        }
        for (name, value) in [
            ("max_spill_bytes", self.max_spill_bytes),
            ("max_spill_runs", self.max_spill_runs as u64),
            ("max_input_records", self.max_input_records),
            ("max_generated_facts", self.max_generated_facts),
            ("max_path_expansions", self.max_path_expansions),
        ] {
            if value == 0 {
                return Err(HawDBError::Semantic(format!(
                    "optimizer statistics refresh {name} must be greater than zero"
                )));
            }
        }
        Ok(())
    }
}

/// Completion evidence for one external optimizer-statistics refresh.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OptimizerStatisticsRefreshReport {
    pub source_commit_epoch: u64,
    pub node_records_read: u64,
    pub relationship_records_read: u64,
    pub path_expansions: u64,
    pub generated_facts: u64,
    pub spill_run_count: usize,
    pub spilled_bytes: u64,
    pub peak_buffer_bytes: usize,
    pub output_statistics_bytes: usize,
    pub property_group_count: usize,
    pub relationship_property_group_count: usize,
    pub excluded_property_group_count: usize,
    pub excluded_relationship_property_group_count: usize,
    pub index_sample_count: usize,
    pub path_group_count: usize,
    pub bounded_path_group_count: usize,
    /// True when `max_path_expansions` stopped bounded-path enumeration early.
    /// Truncated runs publish empty bounded-path maps: partial prefixes would
    /// be mistaken for exact counts, so consumers fall back to heuristic
    /// estimates instead.
    pub bounded_path_truncated: bool,
    pub checkpoint_persisted: bool,
}

impl OptimizerStatisticsRefreshReport {
    pub fn json(&self) -> serde_json::Value {
        serde_json::json!({
            "protocol": "hawdb-optimizer-statistics-refresh-v1",
            "protocol_version": 1,
            "source_commit_epoch": self.source_commit_epoch,
            "node_records_read": self.node_records_read,
            "relationship_records_read": self.relationship_records_read,
            "path_expansions": self.path_expansions,
            "generated_facts": self.generated_facts,
            "spill_run_count": self.spill_run_count,
            "spilled_bytes": self.spilled_bytes,
            "peak_buffer_bytes": self.peak_buffer_bytes,
            "output_statistics_bytes": self.output_statistics_bytes,
            "property_group_count": self.property_group_count,
            "relationship_property_group_count": self.relationship_property_group_count,
            "excluded_property_group_count": self.excluded_property_group_count,
            "excluded_relationship_property_group_count": self.excluded_relationship_property_group_count,
            "index_sample_count": self.index_sample_count,
            "path_group_count": self.path_group_count,
            "bounded_path_group_count": self.bounded_path_group_count,
            "bounded_path_truncated": self.bounded_path_truncated,
            "checkpoint_persisted": self.checkpoint_persisted,
        })
    }
}

/// Bounded input accounting shared by graph-storage refresh hosts.
#[doc(hidden)]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct OptimizerStatisticsRefreshWork {
    pub estimated_operations: usize,
    pub recent_delta_operations: usize,
    pub source_commit_lag: u64,
}

#[doc(hidden)]
pub struct OptimizerStatisticsRefreshAccounting<'a> {
    options: &'a OptimizerStatisticsRefreshOptions,
    node_records_read: u64,
    relationship_records_read: u64,
    path_expansions: u64,
    bounded_path_exhausted: bool,
}

impl<'a> OptimizerStatisticsRefreshAccounting<'a> {
    pub fn new(options: &'a OptimizerStatisticsRefreshOptions) -> Self {
        Self {
            options,
            node_records_read: 0,
            relationship_records_read: 0,
            path_expansions: 0,
            bounded_path_exhausted: false,
        }
    }

    pub fn read_node(&mut self) -> Result<()> {
        self.node_records_read = self.node_records_read.saturating_add(1);
        self.check_input_budget()
    }

    pub fn read_relationship(&mut self) -> Result<()> {
        self.relationship_records_read = self.relationship_records_read.saturating_add(1);
        self.check_input_budget()
    }

    /// Counts one bounded-path edge expansion. Exceeding
    /// `max_path_expansions` marks enumeration as exhausted instead of
    /// failing the refresh: bounded-path statistics are auxiliary, so a
    /// truncated run discards their maps and still publishes every other
    /// statistic. `max_input_records` remains the hard work bound.
    pub fn expand_path(&mut self) -> Result<()> {
        self.path_expansions = self.path_expansions.saturating_add(1);
        if self.path_expansions > self.options.max_path_expansions {
            self.bounded_path_exhausted = true;
        }
        Ok(())
    }

    pub const fn bounded_path_exhausted(&self) -> bool {
        self.bounded_path_exhausted
    }

    pub const fn node_records_read(&self) -> u64 {
        self.node_records_read
    }

    pub const fn relationship_records_read(&self) -> u64 {
        self.relationship_records_read
    }

    pub const fn path_expansions(&self) -> u64 {
        self.path_expansions
    }

    fn check_input_budget(&self) -> Result<()> {
        let input_records = self
            .node_records_read
            .saturating_add(self.relationship_records_read);
        if input_records > self.options.max_input_records {
            return Err(HawDBError::Execution(format!(
                "optimizer statistics refresh exceeded max_input_records {}",
                self.options.max_input_records
            )));
        }
        Ok(())
    }
}

static NEXT_REFRESH_ID: AtomicU64 = AtomicU64::new(1);
const INDEX_SAMPLE_OUTPUT_BYTES: usize = 96;

/// The unchanged sort/output limits copied from validated root options.
pub struct StatsRunOptions {
    pub memory_budget_bytes: usize,
    pub max_spill_bytes: u64,
    pub max_spill_runs: usize,
    pub max_generated_facts: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub enum StatsRecord {
    NodeProperty {
        label: LabelId,
        property: String,
        value: Value,
    },
    RelProperty {
        rel_type: RelTypeId,
        property: String,
        value: Value,
    },
    IndexEntry {
        index: IndexId,
        key: String,
    },
    RelSource {
        rel_type: RelTypeId,
        node: NodeId,
    },
    RelTarget {
        rel_type: RelTypeId,
        node: NodeId,
    },
    PathCount {
        source_label: LabelId,
        rel_type: RelTypeId,
        target_label: LabelId,
    },
    PathSource {
        source_label: LabelId,
        rel_type: RelTypeId,
        target_label: LabelId,
        node: NodeId,
    },
    PathTarget {
        source_label: LabelId,
        rel_type: RelTypeId,
        target_label: LabelId,
        node: NodeId,
    },
    BoundedPathCount {
        source_label: LabelId,
        rel_type: RelTypeId,
        target_label: LabelId,
        hop: usize,
    },
    BoundedPathSource {
        source_label: LabelId,
        rel_type: RelTypeId,
        target_label: LabelId,
        hop: usize,
        node: NodeId,
    },
    BoundedPathTarget {
        source_label: LabelId,
        rel_type: RelTypeId,
        target_label: LabelId,
        hop: usize,
        node: NodeId,
    },
}

impl StatsRecord {
    fn estimated_bytes(&self) -> usize {
        let fixed = 64usize;
        match self {
            Self::NodeProperty {
                property, value, ..
            }
            | Self::RelProperty {
                property, value, ..
            } => fixed
                .saturating_add(property.len())
                .saturating_add(encode_value(value).len()),
            Self::IndexEntry { key, .. } => fixed.saturating_add(key.len()),
            _ => fixed,
        }
    }

    fn encode(&self) -> String {
        match self {
            Self::NodeProperty {
                label,
                property,
                value,
            } => format!(
                "np\t{}\t{}\t{}",
                label.0,
                encode_string(property),
                encode_string(&encode_value(value))
            ),
            Self::RelProperty {
                rel_type,
                property,
                value,
            } => format!(
                "rp\t{}\t{}\t{}",
                rel_type.0,
                encode_string(property),
                encode_string(&encode_value(value))
            ),
            Self::IndexEntry { index, key } => {
                format!("ix\t{}\t{}", index.0, encode_string(key))
            }
            Self::RelSource { rel_type, node } => {
                format!("rs\t{}\t{}", rel_type.0, node.0)
            }
            Self::RelTarget { rel_type, node } => {
                format!("rt\t{}\t{}", rel_type.0, node.0)
            }
            Self::PathCount {
                source_label,
                rel_type,
                target_label,
            } => format!("pc\t{}\t{}\t{}", source_label.0, rel_type.0, target_label.0),
            Self::PathSource {
                source_label,
                rel_type,
                target_label,
                node,
            } => format!(
                "ps\t{}\t{}\t{}\t{}",
                source_label.0, rel_type.0, target_label.0, node.0
            ),
            Self::PathTarget {
                source_label,
                rel_type,
                target_label,
                node,
            } => format!(
                "pt\t{}\t{}\t{}\t{}",
                source_label.0, rel_type.0, target_label.0, node.0
            ),
            Self::BoundedPathCount {
                source_label,
                rel_type,
                target_label,
                hop,
            } => format!(
                "bc\t{}\t{}\t{}\t{}",
                source_label.0, rel_type.0, target_label.0, hop
            ),
            Self::BoundedPathSource {
                source_label,
                rel_type,
                target_label,
                hop,
                node,
            } => format!(
                "bs\t{}\t{}\t{}\t{}\t{}",
                source_label.0, rel_type.0, target_label.0, hop, node.0
            ),
            Self::BoundedPathTarget {
                source_label,
                rel_type,
                target_label,
                hop,
                node,
            } => format!(
                "bt\t{}\t{}\t{}\t{}\t{}",
                source_label.0, rel_type.0, target_label.0, hop, node.0
            ),
        }
    }

    fn decode(line: &str) -> Result<Self> {
        let fields = line.split('\t').collect::<Vec<_>>();
        match fields.as_slice() {
            ["np", label, property, value] => Ok(Self::NodeProperty {
                label: LabelId(parse_u32_field(label, "label id")?),
                property: decode_string(property)?,
                value: decode_value(&decode_string(value)?)?,
            }),
            ["rp", rel_type, property, value] => Ok(Self::RelProperty {
                rel_type: RelTypeId(parse_u32_field(rel_type, "relationship type id")?),
                property: decode_string(property)?,
                value: decode_value(&decode_string(value)?)?,
            }),
            ["ix", index, key] => Ok(Self::IndexEntry {
                index: IndexId(parse_u32_field(index, "index id")?),
                key: decode_string(key)?,
            }),
            ["rs", rel_type, node] => Ok(Self::RelSource {
                rel_type: RelTypeId(parse_u32_field(rel_type, "relationship type id")?),
                node: NodeId(parse_u64_field(node, "node id")?),
            }),
            ["rt", rel_type, node] => Ok(Self::RelTarget {
                rel_type: RelTypeId(parse_u32_field(rel_type, "relationship type id")?),
                node: NodeId(parse_u64_field(node, "node id")?),
            }),
            ["pc", source_label, rel_type, target_label] => Ok(Self::PathCount {
                source_label: LabelId(parse_u32_field(source_label, "source label id")?),
                rel_type: RelTypeId(parse_u32_field(rel_type, "relationship type id")?),
                target_label: LabelId(parse_u32_field(target_label, "target label id")?),
            }),
            ["ps", source_label, rel_type, target_label, node] => Ok(Self::PathSource {
                source_label: LabelId(parse_u32_field(source_label, "source label id")?),
                rel_type: RelTypeId(parse_u32_field(rel_type, "relationship type id")?),
                target_label: LabelId(parse_u32_field(target_label, "target label id")?),
                node: NodeId(parse_u64_field(node, "node id")?),
            }),
            ["pt", source_label, rel_type, target_label, node] => Ok(Self::PathTarget {
                source_label: LabelId(parse_u32_field(source_label, "source label id")?),
                rel_type: RelTypeId(parse_u32_field(rel_type, "relationship type id")?),
                target_label: LabelId(parse_u32_field(target_label, "target label id")?),
                node: NodeId(parse_u64_field(node, "node id")?),
            }),
            ["bc", source_label, rel_type, target_label, hop] => Ok(Self::BoundedPathCount {
                source_label: LabelId(parse_u32_field(source_label, "source label id")?),
                rel_type: RelTypeId(parse_u32_field(rel_type, "relationship type id")?),
                target_label: LabelId(parse_u32_field(target_label, "target label id")?),
                hop: parse_usize_field(hop, "path hop")?,
            }),
            ["bs", source_label, rel_type, target_label, hop, node] => {
                Ok(Self::BoundedPathSource {
                    source_label: LabelId(parse_u32_field(source_label, "source label id")?),
                    rel_type: RelTypeId(parse_u32_field(rel_type, "relationship type id")?),
                    target_label: LabelId(parse_u32_field(target_label, "target label id")?),
                    hop: parse_usize_field(hop, "path hop")?,
                    node: NodeId(parse_u64_field(node, "node id")?),
                })
            }
            ["bt", source_label, rel_type, target_label, hop, node] => {
                Ok(Self::BoundedPathTarget {
                    source_label: LabelId(parse_u32_field(source_label, "source label id")?),
                    rel_type: RelTypeId(parse_u32_field(rel_type, "relationship type id")?),
                    target_label: LabelId(parse_u32_field(target_label, "target label id")?),
                    hop: parse_usize_field(hop, "path hop")?,
                    node: NodeId(parse_u64_field(node, "node id")?),
                })
            }
            _ => Err(HawDBError::Storage(
                "invalid optimizer statistics spill record".to_string(),
            )),
        }
    }
}

fn parse_u32_field(raw: &str, name: &str) -> Result<u32> {
    raw.parse::<u32>().map_err(|error| {
        HawDBError::or_stop(&error, || {
            HawDBError::Storage(format!("invalid statistics {name}: {error}"))
        })
    })
}

fn parse_u64_field(raw: &str, name: &str) -> Result<u64> {
    raw.parse::<u64>().map_err(|error| {
        HawDBError::or_stop(&error, || {
            HawDBError::Storage(format!("invalid statistics {name}: {error}"))
        })
    })
}

fn parse_usize_field(raw: &str, name: &str) -> Result<usize> {
    raw.parse::<usize>().map_err(|error| {
        HawDBError::or_stop(&error, || {
            HawDBError::Storage(format!("invalid statistics {name}: {error}"))
        })
    })
}

// Refresh keys are transient and outer spill framing already escapes them. A
// length-prefixed encoding avoids the durable codec's hex expansion and lets
// admission reject an oversized key before allocating its buffer.
fn index_statistics_value_bytes(value: &Value) -> usize {
    match value {
        Value::Null => 1,
        Value::Bool(_) => 2,
        Value::Int(value) => 2usize.saturating_add(value.to_string().len()),
        Value::Float(value) => 2usize.saturating_add(value.to_bits().to_string().len()),
        Value::String(value) => 2usize
            .saturating_add(value.len().to_string().len())
            .saturating_add(value.len()),
        Value::Binary(value) => 2usize
            .saturating_add(value.len().to_string().len())
            .saturating_add(value.len().saturating_mul(2)),
        Value::Vector(value) => 2usize
            .saturating_add(value.encoded().len().to_string().len())
            .saturating_add(value.encoded().len().saturating_mul(2)),
        Value::Uuid(_) => 34,
        Value::Decimal(_) => 82,
        // `t`, a kind letter and the hex payload.
        Value::Date(_)
        | Value::LocalTime(_)
        | Value::LocalDateTime(_)
        | Value::DateTime(_)
        | Value::Duration(_) => {
            2 + 2 * hawdb_core::temporal::codec::TemporalValueKind::of(value)
                .expect("temporal value")
                .payload_len()
        }
        Value::List(values) => values.iter().fold(
            2usize.saturating_add(values.len().to_string().len()),
            |bytes, value| {
                let value_bytes = index_statistics_value_bytes(value);
                bytes
                    .saturating_add(value_bytes.to_string().len())
                    .saturating_add(1)
                    .saturating_add(value_bytes)
            },
        ),
        Value::Map(values) => values.iter().fold(
            2usize.saturating_add(values.len().to_string().len()),
            |bytes, (key, value)| {
                let value_bytes = index_statistics_value_bytes(value);
                bytes
                    .saturating_add(key.len().to_string().len())
                    .saturating_add(1)
                    .saturating_add(key.len())
                    .saturating_add(value_bytes.to_string().len())
                    .saturating_add(1)
                    .saturating_add(value_bytes)
            },
        ),
    }
}

fn append_index_statistics_value(encoded: &mut String, value: &Value) {
    match value {
        Value::Null => encoded.push('n'),
        Value::Bool(value) => encoded.push_str(if *value { "b1" } else { "b0" }),
        Value::Decimal(value) => {
            use std::fmt::Write as _;
            encoded.push('d');
            for byte in value.to_ordered_bytes() {
                write!(encoded, "{byte:02x}").expect("String writing cannot fail");
            }
            encoded.push(';');
        }
        Value::Int(value) => {
            encoded.push('i');
            encoded.push_str(&value.to_string());
            encoded.push(';');
        }
        Value::Float(value) => {
            encoded.push('f');
            encoded.push_str(&value.to_bits().to_string());
            encoded.push(';');
        }
        Value::String(value) => {
            encoded.push('s');
            encoded.push_str(&value.len().to_string());
            encoded.push(':');
            encoded.push_str(value);
        }
        Value::Binary(value) => {
            use std::fmt::Write as _;

            encoded.push('x');
            encoded.push_str(&value.len().to_string());
            encoded.push(':');
            for byte in value {
                write!(encoded, "{byte:02x}").expect("writing to a String cannot fail");
            }
        }
        Value::Vector(value) => {
            use std::fmt::Write as _;
            encoded.push('v');
            encoded.push_str(&value.encoded().len().to_string());
            encoded.push(':');
            for byte in value.encoded() {
                write!(encoded, "{byte:02x}").expect("writing to String cannot fail");
            }
        }
        Value::Uuid(value) => {
            encoded.push('u');
            encoded.push_str(&value.to_string());
        }
        Value::Date(_)
        | Value::LocalTime(_)
        | Value::LocalDateTime(_)
        | Value::DateTime(_)
        | Value::Duration(_) => {
            use std::fmt::Write as _;
            encoded.push('t');
            encoded.push(crate::text::temporal_text_tag(value).expect("temporal value"));
            for byte in hawdb_core::temporal::codec::payload(value).expect("temporal value") {
                write!(encoded, "{byte:02x}").expect("writing to String cannot fail");
            }
        }
        Value::List(values) => {
            encoded.push('l');
            encoded.push_str(&values.len().to_string());
            encoded.push(':');
            for value in values {
                let value_bytes = index_statistics_value_bytes(value);
                encoded.push_str(&value_bytes.to_string());
                encoded.push(':');
                append_index_statistics_value(encoded, value);
            }
        }
        Value::Map(values) => {
            encoded.push('m');
            encoded.push_str(&values.len().to_string());
            encoded.push(':');
            for (key, value) in values {
                encoded.push_str(&key.len().to_string());
                encoded.push(':');
                encoded.push_str(key);
                let value_bytes = index_statistics_value_bytes(value);
                encoded.push_str(&value_bytes.to_string());
                encoded.push(':');
                append_index_statistics_value(encoded, value);
            }
        }
    }
}

fn index_statistics_key_bytes(values: &[&Value]) -> usize {
    values.iter().fold(0usize, |bytes, value| {
        let value_bytes = index_statistics_value_bytes(value);
        bytes
            .saturating_add(value_bytes.to_string().len())
            .saturating_add(1)
            .saturating_add(value_bytes)
    })
}

fn encode_index_statistics_key(values: &[&Value], key_bytes: usize) -> String {
    let mut key = String::with_capacity(key_bytes);
    for value in values {
        let value_bytes = index_statistics_value_bytes(value);
        key.push_str(&value_bytes.to_string());
        key.push(':');
        append_index_statistics_value(&mut key, value);
    }
    debug_assert_eq!(key.len(), key_bytes);
    key
}

pub struct StatsRunWriter<'a> {
    directory: &'a Path,
    catalog: &'a Catalog,
    options: &'a StatsRunOptions,
    scalar_indexes_by_label: ScalarIndexesByLabel,
    composite_indexes_by_label: CompositeIndexesByLabel,
    index_ids: Vec<IndexId>,
    chunk: Vec<StatsRecord>,
    chunk_bytes: usize,
    excluded_property_groups: BTreeSet<PropertyGroupKey>,
    excluded_property_group_bytes: usize,
    peak_buffer_bytes: usize,
    generated_facts: u64,
    spilled_bytes: u64,
    runs: Vec<PathBuf>,
}

type ScalarIndexesByLabel = BTreeMap<LabelId, Arc<[(IndexId, String)]>>;
type CompositeIndexesByLabel = BTreeMap<LabelId, Arc<[(IndexId, Vec<String>)]>>;

impl<'a> StatsRunWriter<'a> {
    pub fn new(directory: &'a Path, catalog: &'a Catalog, options: &'a StatsRunOptions) -> Self {
        let mut scalar_indexes_by_label = BTreeMap::<LabelId, Vec<(IndexId, String)>>::new();
        let mut composite_indexes_by_label =
            BTreeMap::<LabelId, Vec<(IndexId, Vec<String>)>>::new();
        let mut index_ids = Vec::new();
        for index in catalog
            .property_indexes()
            .filter(|index| catalog.supports_index_statistics(index.id))
        {
            scalar_indexes_by_label
                .entry(index.label_id)
                .or_default()
                .push((index.id, index.property.clone()));
            index_ids.push(index.id);
        }
        for index in catalog
            .composite_property_indexes()
            .filter(|index| catalog.supports_index_statistics(index.id))
        {
            composite_indexes_by_label
                .entry(index.label_id)
                .or_default()
                .push((index.id, index.properties.clone()));
            index_ids.push(index.id);
        }
        let scalar_indexes_by_label = scalar_indexes_by_label
            .into_iter()
            .map(|(label, indexes)| (label, Arc::from(indexes)))
            .collect();
        let composite_indexes_by_label = composite_indexes_by_label
            .into_iter()
            .map(|(label, indexes)| (label, Arc::from(indexes)))
            .collect();
        index_ids.sort_unstable();
        Self {
            directory,
            catalog,
            options,
            scalar_indexes_by_label,
            composite_indexes_by_label,
            index_ids,
            chunk: Vec::new(),
            chunk_bytes: 0,
            excluded_property_groups: BTreeSet::new(),
            excluded_property_group_bytes: 0,
            peak_buffer_bytes: 0,
            generated_facts: 0,
            spilled_bytes: 0,
            runs: Vec::new(),
        }
    }

    pub fn push_node_property(
        &mut self,
        label: LabelId,
        property: &str,
        value: &Value,
    ) -> Result<()> {
        let key = PropertyGroupKey::Node(label, property.to_string());
        if !node_property_supports_optimizer_statistics(Some(self.catalog), label, property, value)
        {
            return self.exclude_property_group(key);
        }
        if self.excluded_property_groups.contains(&key) {
            return Ok(());
        }
        let PropertyGroupKey::Node(_, property) = key else {
            unreachable!("node property key changed variant")
        };
        self.push(StatsRecord::NodeProperty {
            label,
            property,
            value: value.clone(),
        })
    }

    pub fn push_relationship_property(
        &mut self,
        rel_type: RelTypeId,
        property: &str,
        value: &Value,
    ) -> Result<()> {
        let key = PropertyGroupKey::Relationship(rel_type, property.to_string());
        if !relationship_property_supports_optimizer_statistics(
            Some(self.catalog),
            rel_type,
            property,
            value,
        ) {
            return self.exclude_property_group(key);
        }
        if self.excluded_property_groups.contains(&key) {
            return Ok(());
        }
        let PropertyGroupKey::Relationship(_, property) = key else {
            unreachable!("relationship property key changed variant")
        };
        self.push(StatsRecord::RelProperty {
            rel_type,
            property,
            value: value.clone(),
        })
    }

    pub fn push_node_index_entries(&mut self, node: &NodeRecord) -> Result<()> {
        for label in &node.labels {
            if let Some(indexes) = self.scalar_indexes_by_label.get(label).cloned() {
                for (index, property) in indexes.iter() {
                    let Some(value) = node.properties.get(property) else {
                        continue;
                    };
                    self.push(StatsRecord::IndexEntry {
                        index: *index,
                        key: self.admit_and_encode_index_key(&[value])?,
                    })?;
                }
            }
            if let Some(indexes) = self.composite_indexes_by_label.get(label).cloned() {
                for (index, properties) in indexes.iter() {
                    let Some(values) = properties
                        .iter()
                        .map(|property| node.properties.get(property))
                        .collect::<Option<Vec<_>>>()
                    else {
                        continue;
                    };
                    self.push(StatsRecord::IndexEntry {
                        index: *index,
                        key: self.admit_and_encode_index_key(&values)?,
                    })?;
                }
            }
        }
        Ok(())
    }

    fn admit_and_encode_index_key(&self, values: &[&Value]) -> Result<String> {
        let key_bytes = index_statistics_key_bytes(values);
        let record_bytes = 64usize.saturating_add(key_bytes);
        if record_bytes.saturating_add(self.excluded_property_group_bytes)
            > self.options.memory_budget_bytes
        {
            return Err(HawDBError::Execution(format!(
                "optimizer statistics fact uses {record_bytes} bytes, exceeding memory_budget_bytes {}",
                self.options.memory_budget_bytes
            )));
        }
        Ok(encode_index_statistics_key(values, key_bytes))
    }

    fn exclude_property_group(&mut self, key: PropertyGroupKey) -> Result<()> {
        if self.excluded_property_groups.contains(&key) {
            return Ok(());
        }
        let key_bytes = key.estimated_bytes();
        if !self.chunk.is_empty()
            && self
                .excluded_property_group_bytes
                .saturating_add(key_bytes)
                .saturating_add(self.chunk_bytes)
                > self.options.memory_budget_bytes
        {
            self.flush()?;
        }
        let next_excluded_bytes = self.excluded_property_group_bytes.saturating_add(key_bytes);
        if next_excluded_bytes > self.options.memory_budget_bytes {
            return Err(HawDBError::Execution(format!(
                "optimizer statistics excluded-property state exceeds memory_budget_bytes {}",
                self.options.memory_budget_bytes
            )));
        }
        self.excluded_property_groups.insert(key);
        self.excluded_property_group_bytes = next_excluded_bytes;
        self.peak_buffer_bytes = self.peak_buffer_bytes.max(
            self.chunk_bytes
                .saturating_add(self.excluded_property_group_bytes),
        );
        Ok(())
    }

    pub fn push(&mut self, record: StatsRecord) -> Result<()> {
        self.generated_facts = self.generated_facts.saturating_add(1);
        if self.generated_facts > self.options.max_generated_facts {
            return Err(HawDBError::Execution(format!(
                "optimizer statistics refresh exceeded max_generated_facts {}",
                self.options.max_generated_facts
            )));
        }
        let record_bytes = record.estimated_bytes();
        if record_bytes.saturating_add(self.excluded_property_group_bytes)
            > self.options.memory_budget_bytes
        {
            return Err(HawDBError::Execution(format!(
                "optimizer statistics fact uses {record_bytes} bytes, exceeding memory_budget_bytes {}",
                self.options.memory_budget_bytes
            )));
        }
        if !self.chunk.is_empty()
            && self
                .chunk_bytes
                .saturating_add(record_bytes)
                .saturating_add(self.excluded_property_group_bytes)
                > self.options.memory_budget_bytes
        {
            self.flush()?;
        }
        self.chunk.push(record);
        self.chunk_bytes = self.chunk_bytes.saturating_add(record_bytes);
        self.peak_buffer_bytes = self.peak_buffer_bytes.max(
            self.chunk_bytes
                .saturating_add(self.excluded_property_group_bytes),
        );
        Ok(())
    }

    fn flush(&mut self) -> Result<()> {
        if self.chunk.is_empty() {
            return Ok(());
        }
        if self.runs.len() == self.options.max_spill_runs {
            return Err(HawDBError::Execution(format!(
                "optimizer statistics refresh exceeded max_spill_runs {}",
                self.options.max_spill_runs
            )));
        }
        self.chunk.sort_unstable();
        let path = self
            .directory
            .join(format!("run.{:08}.hawdb", self.runs.len()));
        let file = OpenOptions::new()
            .create_new(true)
            .write(true)
            .open(&path)
            .map_err(|error| {
                HawDBError::or_stop(&error, || {
                    HawDBError::Storage(format!(
                        "failed to create optimizer statistics spill run: {error}"
                    ))
                })
            })?;
        let mut output = BufWriter::new(file);
        let mut run_bytes = 0u64;
        for record in &self.chunk {
            let encoded = record.encode();
            let encoded_bytes = encoded.len().saturating_add(1) as u64;
            run_bytes = run_bytes.saturating_add(encoded_bytes);
            if self.spilled_bytes.saturating_add(run_bytes) > self.options.max_spill_bytes {
                return Err(HawDBError::Execution(format!(
                    "optimizer statistics refresh exceeded max_spill_bytes {}",
                    self.options.max_spill_bytes
                )));
            }
            output.write_all(encoded.as_bytes()).map_err(|error| {
                HawDBError::or_stop(&error, || {
                    HawDBError::Storage(format!(
                        "failed to write optimizer statistics spill run: {error}"
                    ))
                })
            })?;
            output.write_all(b"\n").map_err(|error| {
                HawDBError::or_stop(&error, || {
                    HawDBError::Storage(format!(
                        "failed to write optimizer statistics spill run: {error}"
                    ))
                })
            })?;
        }
        output.flush().map_err(|error| {
            HawDBError::or_stop(&error, || {
                HawDBError::Storage(format!(
                    "failed to flush optimizer statistics spill run: {error}"
                ))
            })
        })?;
        self.spilled_bytes = self.spilled_bytes.saturating_add(run_bytes);
        self.runs.push(path);
        self.chunk.clear();
        self.chunk_bytes = 0;
        Ok(())
    }

    pub fn finish(
        mut self,
        mut statistics: GraphStatistics,
    ) -> Result<(GraphStatistics, StatsMergeReport)> {
        self.flush()?;
        let mut readers = Vec::with_capacity(self.runs.len());
        for path in &self.runs {
            let file = File::open(path).map_err(|error| {
                HawDBError::or_stop(&error, || {
                    HawDBError::Storage(format!(
                        "failed to open optimizer statistics spill run: {error}"
                    ))
                })
            })?;
            readers.push(BufReader::new(file).lines());
        }
        let mut heap = BinaryHeap::new();
        for (run, reader) in readers.iter_mut().enumerate() {
            if let Some(record) = read_next_record(reader)? {
                heap.push(Reverse((record, run)));
            }
        }
        let excluded_property_group_count = self
            .excluded_property_groups
            .iter()
            .filter(|key| matches!(key, PropertyGroupKey::Node(_, _)))
            .count();
        let excluded_relationship_property_group_count = self
            .excluded_property_groups
            .len()
            .saturating_sub(excluded_property_group_count);
        let accumulator_memory_budget = self
            .options
            .memory_budget_bytes
            .saturating_sub(self.excluded_property_group_bytes);
        let index_sample_output_bytes = self
            .index_ids
            .len()
            .saturating_mul(INDEX_SAMPLE_OUTPUT_BYTES);
        if index_sample_output_bytes > accumulator_memory_budget {
            return Err(HawDBError::Execution(format!(
                "optimizer index statistics output state exceeds memory_budget_bytes {}",
                self.options.memory_budget_bytes
            )));
        }
        for index_id in &self.index_ids {
            statistics
                .index_samples
                .insert(*index_id, IndexStatisticsSample::exact(0, 0));
        }
        let mut accumulator = StatsAccumulator::new(
            statistics,
            accumulator_memory_budget,
            index_sample_output_bytes,
            self.excluded_property_groups,
        );
        while let Some(Reverse((record, run))) = heap.pop() {
            accumulator.consume(record)?;
            if let Some(next) = read_next_record(&mut readers[run])? {
                heap.push(Reverse((next, run)));
            }
        }
        let (statistics, output_statistics_bytes, accumulator_peak_bytes) = accumulator.finish()?;
        Ok((
            statistics,
            StatsMergeReport {
                generated_facts: self.generated_facts,
                spill_run_count: self.runs.len(),
                spilled_bytes: self.spilled_bytes,
                peak_buffer_bytes: self
                    .peak_buffer_bytes
                    .max(accumulator_peak_bytes.saturating_add(self.excluded_property_group_bytes)),
                output_statistics_bytes,
                excluded_property_group_count,
                excluded_relationship_property_group_count,
            },
        ))
    }
}

fn read_next_record(lines: &mut Lines<BufReader<File>>) -> Result<Option<StatsRecord>> {
    let Some(line) = lines.next() else {
        return Ok(None);
    };
    let line = line.map_err(|error| {
        HawDBError::or_stop(&error, || {
            HawDBError::Storage(format!(
                "failed to read optimizer statistics spill run: {error}"
            ))
        })
    })?;
    StatsRecord::decode(&line).map(Some)
}

pub struct StatsMergeReport {
    pub generated_facts: u64,
    pub spill_run_count: usize,
    pub spilled_bytes: u64,
    pub peak_buffer_bytes: usize,
    pub output_statistics_bytes: usize,
    pub excluded_property_group_count: usize,
    pub excluded_relationship_property_group_count: usize,
}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
enum PropertyGroupKey {
    Node(LabelId, String),
    Relationship(RelTypeId, String),
}

impl PropertyGroupKey {
    fn estimated_bytes(&self) -> usize {
        let property_bytes = match self {
            Self::Node(_, property) | Self::Relationship(_, property) => property.len(),
        };
        property_bytes.saturating_add(96)
    }
}

struct PropertyGroup {
    key: PropertyGroupKey,
    last_value: Option<Value>,
    distinct_count: u64,
    samples: BinaryHeap<(u64, Value)>,
    sample_bytes: usize,
    row_sample: crate::statistics::distribution::PropertyRowSample,
}

struct IndexGroup {
    index: IndexId,
    last_key: Option<String>,
    index_size: u64,
    unique_values: u64,
}

struct StatsAccumulator {
    statistics: GraphStatistics,
    memory_budget_bytes: usize,
    output_statistics_bytes: usize,
    peak_charged_bytes: usize,
    excluded_property_groups: BTreeSet<PropertyGroupKey>,
    current_property: Option<PropertyGroup>,
    current_index: Option<IndexGroup>,
    last_distinct_record: Option<StatsRecord>,
}

impl StatsAccumulator {
    fn new(
        statistics: GraphStatistics,
        memory_budget_bytes: usize,
        output_statistics_bytes: usize,
        excluded_property_groups: BTreeSet<PropertyGroupKey>,
    ) -> Self {
        Self {
            statistics,
            memory_budget_bytes,
            output_statistics_bytes,
            peak_charged_bytes: output_statistics_bytes,
            excluded_property_groups,
            current_property: None,
            current_index: None,
            last_distinct_record: None,
        }
    }

    fn consume(&mut self, record: StatsRecord) -> Result<()> {
        match record {
            StatsRecord::NodeProperty {
                label,
                property,
                value,
            } => self.consume_property(PropertyGroupKey::Node(label, property), value),
            StatsRecord::RelProperty {
                rel_type,
                property,
                value,
            } => self.consume_property(PropertyGroupKey::Relationship(rel_type, property), value),
            StatsRecord::IndexEntry { index, key } => {
                self.finish_property_group()?;
                self.consume_index(index, key)
            }
            record => {
                self.finish_property_group()?;
                self.finish_index_group();
                self.consume_non_property(record)
            }
        }
    }

    fn consume_property(&mut self, key: PropertyGroupKey, value: Value) -> Result<()> {
        if self.excluded_property_groups.contains(&key) {
            self.finish_property_group()?;
            return Ok(());
        }
        if self
            .current_property
            .as_ref()
            .is_some_and(|group| group.key != key)
        {
            self.finish_property_group()?;
        }
        let output_statistics_bytes = self.output_statistics_bytes;
        let memory_budget_bytes = self.memory_budget_bytes;
        let group = self.current_property.get_or_insert_with(|| PropertyGroup {
            key,
            last_value: None,
            distinct_count: 0,
            samples: BinaryHeap::new(),
            sample_bytes: 0,
            row_sample: crate::statistics::distribution::PropertyRowSample::default(),
        });
        group.row_sample.observe(
            &value,
            true,
            memory_budget_bytes
                .saturating_sub(output_statistics_bytes)
                .saturating_sub(group.sample_bytes)
                / 2,
        );
        self.peak_charged_bytes = self.peak_charged_bytes.max(
            output_statistics_bytes
                .saturating_add(group.sample_bytes)
                .saturating_add(group.row_sample.charged_bytes()),
        );
        if group.last_value.as_ref() == Some(&value) {
            return Ok(());
        }
        group.last_value = Some(value.clone());
        group.distinct_count = group.distinct_count.saturating_add(1);
        let encoded_bytes = encode_value(&value).len().saturating_add(32);
        let hash = stable_value_hash(&value);
        if group.samples.len() < MAX_PROPERTY_HISTOGRAM_VALUES {
            ensure_statistics_memory(
                output_statistics_bytes,
                group
                    .sample_bytes
                    .saturating_add(encoded_bytes)
                    .saturating_add(group.row_sample.charged_bytes()),
                memory_budget_bytes,
            )?;
            group.samples.push((hash, value));
            group.sample_bytes = group.sample_bytes.saturating_add(encoded_bytes);
        } else if group
            .samples
            .peek()
            .is_some_and(|candidate| hash < candidate.0)
        {
            let removed = group.samples.pop().expect("sample heap is non-empty");
            let removed_bytes = encode_value(&removed.1).len().saturating_add(32);
            let next_sample_bytes = group
                .sample_bytes
                .saturating_sub(removed_bytes)
                .saturating_add(encoded_bytes);
            ensure_statistics_memory(
                output_statistics_bytes,
                next_sample_bytes.saturating_add(group.row_sample.charged_bytes()),
                memory_budget_bytes,
            )?;
            group.samples.push((hash, value));
            group.sample_bytes = next_sample_bytes;
        }
        Ok(())
    }

    fn consume_index(&mut self, index: IndexId, key: String) -> Result<()> {
        if self
            .current_index
            .as_ref()
            .is_some_and(|group| group.index != index)
        {
            self.finish_index_group();
        }
        self.ensure_memory(key.len().saturating_add(64))?;
        let group = self.current_index.get_or_insert(IndexGroup {
            index,
            last_key: None,
            index_size: 0,
            unique_values: 0,
        });
        group.index_size = group.index_size.saturating_add(1);
        if group.last_key.as_ref() != Some(&key) {
            group.last_key = Some(key);
            group.unique_values = group.unique_values.saturating_add(1);
        }
        Ok(())
    }

    fn finish_index_group(&mut self) {
        let Some(group) = self.current_index.take() else {
            return;
        };
        self.statistics.index_samples.insert(
            group.index,
            IndexStatisticsSample::exact(group.index_size, group.unique_values),
        );
    }

    fn consume_non_property(&mut self, record: StatsRecord) -> Result<()> {
        let duplicate = self.last_distinct_record.as_ref() == Some(&record);
        match &record {
            StatsRecord::RelSource { rel_type, .. } if !duplicate => {
                reserve_counter_entry(
                    &mut self.statistics.rel_type_source_counts,
                    *rel_type,
                    &mut self.output_statistics_bytes,
                    self.memory_budget_bytes,
                )?;
            }
            StatsRecord::RelTarget { rel_type, .. } if !duplicate => {
                reserve_counter_entry(
                    &mut self.statistics.rel_type_target_counts,
                    *rel_type,
                    &mut self.output_statistics_bytes,
                    self.memory_budget_bytes,
                )?;
            }
            StatsRecord::PathCount {
                source_label,
                rel_type,
                target_label,
            } => {
                reserve_counter_entry(
                    &mut self.statistics.path_counts,
                    (*source_label, *rel_type, *target_label),
                    &mut self.output_statistics_bytes,
                    self.memory_budget_bytes,
                )?;
            }
            StatsRecord::PathSource {
                source_label,
                rel_type,
                target_label,
                ..
            } if !duplicate => {
                reserve_counter_entry(
                    &mut self.statistics.path_source_distinct_counts,
                    (*source_label, *rel_type, *target_label),
                    &mut self.output_statistics_bytes,
                    self.memory_budget_bytes,
                )?;
            }
            StatsRecord::PathTarget {
                source_label,
                rel_type,
                target_label,
                ..
            } if !duplicate => {
                reserve_counter_entry(
                    &mut self.statistics.path_target_distinct_counts,
                    (*source_label, *rel_type, *target_label),
                    &mut self.output_statistics_bytes,
                    self.memory_budget_bytes,
                )?;
            }
            StatsRecord::BoundedPathCount {
                source_label,
                rel_type,
                target_label,
                hop,
            } => {
                reserve_counter_entry(
                    &mut self.statistics.bounded_path_counts,
                    (*source_label, *rel_type, *target_label, *hop),
                    &mut self.output_statistics_bytes,
                    self.memory_budget_bytes,
                )?;
            }
            StatsRecord::BoundedPathSource {
                source_label,
                rel_type,
                target_label,
                hop,
                ..
            } if !duplicate => {
                reserve_counter_entry(
                    &mut self.statistics.bounded_path_source_distinct_counts,
                    (*source_label, *rel_type, *target_label, *hop),
                    &mut self.output_statistics_bytes,
                    self.memory_budget_bytes,
                )?;
            }
            StatsRecord::BoundedPathTarget {
                source_label,
                rel_type,
                target_label,
                hop,
                ..
            } if !duplicate => {
                reserve_counter_entry(
                    &mut self.statistics.bounded_path_target_distinct_counts,
                    (*source_label, *rel_type, *target_label, *hop),
                    &mut self.output_statistics_bytes,
                    self.memory_budget_bytes,
                )?;
            }
            _ => {}
        }
        self.last_distinct_record = Some(record);
        Ok(())
    }

    fn finish_property_group(&mut self) -> Result<()> {
        let Some(group) = self.current_property.take() else {
            return Ok(());
        };
        let distinct_count = usize::try_from(group.distinct_count).unwrap_or(usize::MAX);
        let sample_limit = adaptive_histogram_sample_limit(distinct_count);
        let mut samples = group
            .samples
            .into_iter()
            .map(|(_, value)| value)
            .collect::<Vec<_>>();
        samples.sort_unstable();
        if samples.len() > sample_limit {
            let len = samples.len();
            samples = (0..sample_limit)
                .map(|sample_index| {
                    let value_index = sample_index * (len - 1) / (sample_limit - 1);
                    samples[value_index].clone()
                })
                .collect();
        }
        let sampled = distinct_count > sample_limit;
        let population = match &group.key {
            PropertyGroupKey::Node(label, _) => self.statistics.label_counts.get(label),
            PropertyGroupKey::Relationship(rel_type, _) => {
                self.statistics.rel_type_counts.get(rel_type)
            }
        }
        .copied()
        .unwrap_or(0);
        let distribution = group.row_sample.finish(population);
        let histogram_bytes = samples.iter().fold(0usize, |total, value| {
            total.saturating_add(encode_value(value).len().saturating_add(32))
        });
        let key_bytes = match &group.key {
            PropertyGroupKey::Node(_, property) | PropertyGroupKey::Relationship(_, property) => {
                property.len().saturating_add(96)
            }
        };
        self.reserve_output(key_bytes.saturating_add(histogram_bytes))?;
        if let Some(distribution) = distribution {
            self.publish_distribution(group.key.clone(), distribution)?;
        }
        match group.key {
            PropertyGroupKey::Node(label, property) => {
                let key = (label, property);
                self.statistics
                    .property_distinct_counts
                    .insert(key.clone(), group.distinct_count);
                self.statistics
                    .property_histograms
                    .insert(key.clone(), samples);
                self.statistics
                    .sampled_property_histograms
                    .insert(key, sampled);
            }
            PropertyGroupKey::Relationship(rel_type, property) => {
                let key = (rel_type, property);
                self.statistics
                    .rel_property_distinct_counts
                    .insert(key.clone(), group.distinct_count);
                self.statistics
                    .rel_property_histograms
                    .insert(key.clone(), samples);
                self.statistics
                    .sampled_rel_property_histograms
                    .insert(key, sampled);
            }
        }
        Ok(())
    }

    fn finish(mut self) -> Result<(GraphStatistics, usize, usize)> {
        self.finish_property_group()?;
        self.finish_index_group();
        Ok((
            self.statistics,
            self.output_statistics_bytes,
            self.peak_charged_bytes.max(self.output_statistics_bytes),
        ))
    }

    fn publish_distribution(
        &mut self,
        key: PropertyGroupKey,
        distribution: hawdb_core::CompressedHistogram,
    ) -> Result<()> {
        use hawdb_core::RetainedHeapBytes;
        let Some(bytes) = distribution
            .retained_heap_bytes()
            .and_then(|bytes| bytes.checked_add(key.estimated_bytes()))
        else {
            return Ok(());
        };
        // A refused optional distribution leaves the previous NDV fallback intact.
        if self.output_statistics_bytes.saturating_add(bytes) > self.memory_budget_bytes {
            return Ok(());
        }
        self.reserve_output(bytes)?;
        match key {
            PropertyGroupKey::Node(label, property) => {
                self.statistics
                    .property_distributions
                    .insert((label, property), distribution);
            }
            PropertyGroupKey::Relationship(rel_type, property) => {
                self.statistics
                    .rel_property_distributions
                    .insert((rel_type, property), distribution);
            }
        }
        Ok(())
    }

    fn ensure_memory(&self, temporary_bytes: usize) -> Result<()> {
        if self.output_statistics_bytes.saturating_add(temporary_bytes) > self.memory_budget_bytes {
            return Err(HawDBError::Execution(format!(
                "optimizer statistics refresh output state exceeds memory_budget_bytes {}",
                self.memory_budget_bytes
            )));
        }
        Ok(())
    }

    fn reserve_output(&mut self, bytes: usize) -> Result<()> {
        self.ensure_memory(bytes)?;
        self.output_statistics_bytes = self.output_statistics_bytes.saturating_add(bytes);
        Ok(())
    }
}

fn reserve_counter_entry<K: Ord + Clone>(
    counts: &mut BTreeMap<K, u64>,
    key: K,
    output_bytes: &mut usize,
    memory_budget_bytes: usize,
) -> Result<()> {
    if let Some(count) = counts.get_mut(&key) {
        *count = count.saturating_add(1);
        return Ok(());
    }
    let entry_bytes = std::mem::size_of::<K>().saturating_add(48);
    if output_bytes.saturating_add(entry_bytes) > memory_budget_bytes {
        return Err(HawDBError::Execution(format!(
            "optimizer statistics refresh output state exceeds memory_budget_bytes {memory_budget_bytes}"
        )));
    }
    counts.insert(key, 1);
    *output_bytes = output_bytes.saturating_add(entry_bytes);
    Ok(())
}

fn ensure_statistics_memory(
    output_bytes: usize,
    temporary_bytes: usize,
    memory_budget_bytes: usize,
) -> Result<()> {
    if output_bytes.saturating_add(temporary_bytes) > memory_budget_bytes {
        return Err(HawDBError::Execution(format!(
            "optimizer statistics refresh output state exceeds memory_budget_bytes {memory_budget_bytes}"
        )));
    }
    Ok(())
}

fn stable_value_hash(value: &Value) -> u64 {
    let mut hash = 0xcbf29ce484222325u64;
    for byte in encode_value(value).as_bytes() {
        hash ^= u64::from(*byte);
        hash = hash.wrapping_mul(0x100000001b3);
    }
    hash
}

pub struct RefreshSpillDirectory {
    path: PathBuf,
}

impl RefreshSpillDirectory {
    pub fn create(root: &Path) -> Result<Self> {
        fs::create_dir_all(root).map_err(|error| {
            HawDBError::or_stop(&error, || {
                HawDBError::Storage(format!(
                    "failed to create optimizer statistics spill root: {error}"
                ))
            })
        })?;
        let id = NEXT_REFRESH_ID.fetch_add(1, AtomicOrdering::Relaxed);
        let path = root.join(format!(
            "hawdb-statistics-refresh-{}-{id}",
            std::process::id()
        ));
        fs::create_dir(&path).map_err(|error| {
            HawDBError::or_stop(&error, || {
                HawDBError::Storage(format!(
                    "failed to create optimizer statistics spill directory: {error}"
                ))
            })
        })?;
        Ok(Self { path })
    }

    pub fn path(&self) -> &Path {
        &self.path
    }
}

impl Drop for RefreshSpillDirectory {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.path);
    }
}

pub fn retain_valid_index_statistics_samples(statistics: &mut GraphStatistics, catalog: &Catalog) {
    statistics
        .index_samples
        .retain(|id, sample| catalog.supports_index_statistics(*id) && sample.is_valid());
}

pub fn retain_supported_property_statistics(
    statistics: &mut GraphStatistics,
    catalog: Option<&Catalog>,
) {
    // Hoist schema type lookups out of per-value loops so each
    // `(label/rel_type, property)` checks `Catalog` once instead of once per
    // histogram boundary or sample value (#2341/#1615/#2163).
    statistics
        .property_distributions
        .retain(|(label, property), histogram| {
            histogram.is_valid()
                && node_property_supports_optimizer_statistics(
                    catalog,
                    *label,
                    property,
                    &Value::Null,
                )
                && distribution_values(histogram).all(|value| {
                    node_property_supports_optimizer_statistics(None, *label, property, value)
                })
        });
    statistics
        .rel_property_distributions
        .retain(|(rel_type, property), histogram| {
            histogram.is_valid()
                && relationship_property_supports_optimizer_statistics(
                    catalog,
                    *rel_type,
                    property,
                    &Value::Null,
                )
                && distribution_values(histogram).all(|value| {
                    relationship_property_supports_optimizer_statistics(
                        None, *rel_type, property, value,
                    )
                })
        });
    retain_supported_property_statistics_group(
        &mut statistics.property_distinct_counts,
        &mut statistics.property_histograms,
        &mut statistics.sampled_property_histograms,
        |(label_id, property)| {
            node_property_supports_optimizer_statistics(catalog, *label_id, property, &Value::Null)
        },
        |(label_id, property), value| {
            node_property_supports_optimizer_statistics(None, *label_id, property, value)
        },
    );
    retain_supported_property_statistics_group(
        &mut statistics.rel_property_distinct_counts,
        &mut statistics.rel_property_histograms,
        &mut statistics.sampled_rel_property_histograms,
        |(rel_type_id, property)| {
            relationship_property_supports_optimizer_statistics(
                catalog,
                *rel_type_id,
                property,
                &Value::Null,
            )
        },
        |(rel_type_id, property), value| {
            relationship_property_supports_optimizer_statistics(None, *rel_type_id, property, value)
        },
    );
}

fn distribution_values(
    histogram: &hawdb_core::CompressedHistogram,
) -> impl Iterator<Item = &Value> {
    std::iter::once(&Value::Null)
        .chain(histogram.most_common.iter().map(|entry| &entry.value))
        .chain(
            histogram
                .buckets
                .iter()
                .flat_map(|bucket| [&bucket.lower, &bucket.upper]),
        )
}

fn retain_supported_property_statistics_group<K: Ord + Clone>(
    distinct_counts: &mut BTreeMap<K, u64>,
    histograms: &mut BTreeMap<K, Vec<Value>>,
    sampled_histograms: &mut BTreeMap<K, bool>,
    mut supports_key: impl FnMut(&K) -> bool,
    mut supports_value: impl FnMut(&K, &Value) -> bool,
) {
    let complete_groups = histograms
        .iter()
        .filter(|(key, values)| {
            distinct_counts.contains_key(*key)
                && sampled_histograms.contains_key(*key)
                && !values.is_empty()
                && supports_key(key)
                && values.iter().all(|value| supports_value(key, value))
        })
        .map(|(key, _)| key.clone())
        .collect::<BTreeSet<_>>();
    distinct_counts.retain(|key, _| complete_groups.contains(key));
    histograms.retain(|key, _| complete_groups.contains(key));
    sampled_histograms.retain(|key, _| complete_groups.contains(key));
}

#[cfg(test)]
mod retain_policy_tests {
    use super::*;
    use hawdb_core::{CompressedHistogram, HistogramBucket, PropertyType, TableKind};

    fn make_histogram(values: Vec<Value>) -> CompressedHistogram {
        let count = values.len() as u64;
        let buckets: Vec<HistogramBucket> = values
            .into_iter()
            .map(|value| HistogramBucket {
                lower: value.clone(),
                upper: value,
                sample_count: 1,
                sample_distinct_count: 1,
            })
            .collect();
        CompressedHistogram {
            population_count: count,
            non_null_count: count,
            null_count: 0,
            missing_count: 0,
            sample_size: count,
            most_common: Vec::new().into(),
            buckets: buckets.into(),
        }
    }

    #[test]
    fn retain_supported_property_statistics_matches_per_value_policy() {
        let mut catalog = Catalog::default();
        let label = catalog.get_or_create_label("User");
        let rel_type = catalog.get_or_create_rel_type("KNOWS");
        let node_table = catalog.get_or_create_table(TableKind::Node, "User");
        let rel_table = catalog.get_or_create_table(TableKind::Relationship, "KNOWS");
        catalog.get_or_create_property(node_table, "score", PropertyType::Int, true);
        catalog.get_or_create_property(node_table, "body", PropertyType::Text, true);
        catalog.get_or_create_property(rel_table, "weight", PropertyType::Int, true);
        catalog.get_or_create_property(rel_table, "tags", PropertyType::List, true);

        let mut stats = GraphStatistics::default();
        stats
            .property_distributions
            .insert((label, "score".into()), make_histogram(vec![Value::Int(1)]));
        stats
            .property_distributions
            .insert((label, "body".into()), make_histogram(vec![Value::Int(1)]));
        stats.property_distributions.insert(
            (label, "mixed".into()),
            make_histogram(vec![Value::Int(1), Value::Binary(vec![0])]),
        );
        stats.rel_property_distributions.insert(
            (rel_type, "weight".into()),
            make_histogram(vec![Value::Int(2)]),
        );
        stats.rel_property_distributions.insert(
            (rel_type, "tags".into()),
            make_histogram(vec![Value::Int(2)]),
        );
        for (k, vals) in [
            ((label, "score".into()), vec![Value::Int(1), Value::Int(2)]),
            ((label, "body".into()), vec![Value::Int(1)]),
            (
                (label, "bad".into()),
                vec![Value::Int(1), Value::Map(BTreeMap::new())],
            ),
        ] {
            stats.property_distinct_counts.insert(k.clone(), 2);
            stats.sampled_property_histograms.insert(k.clone(), false);
            stats.property_histograms.insert(k, vals);
        }

        let mut none_stats = stats.clone();
        retain_supported_property_statistics(&mut stats, Some(&catalog));
        assert!(stats
            .property_distributions
            .contains_key(&(label, "score".into())));
        assert!(!stats
            .property_distributions
            .contains_key(&(label, "body".into())));
        assert!(!stats
            .property_distributions
            .contains_key(&(label, "mixed".into())));
        assert!(stats
            .rel_property_distributions
            .contains_key(&(rel_type, "weight".into())));
        assert!(!stats
            .rel_property_distributions
            .contains_key(&(rel_type, "tags".into())));
        assert!(stats
            .property_histograms
            .contains_key(&(label, "score".into())));
        assert!(!stats
            .property_histograms
            .contains_key(&(label, "body".into())));
        assert!(!stats
            .property_histograms
            .contains_key(&(label, "bad".into())));

        // With `catalog = None`, declared Text/List types are unknown so only
        // value-level filtering applies (Binary/Map still rejected).
        retain_supported_property_statistics(&mut none_stats, None);
        assert!(none_stats
            .property_distributions
            .contains_key(&(label, "body".into())));
        assert!(!none_stats
            .property_distributions
            .contains_key(&(label, "mixed".into())));
        assert!(none_stats
            .rel_property_distributions
            .contains_key(&(rel_type, "tags".into())));
        assert!(!none_stats
            .property_histograms
            .contains_key(&(label, "bad".into())));
    }
}

#[cfg(test)]
mod tests;
