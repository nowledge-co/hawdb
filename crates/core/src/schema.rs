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

use crate::{LogicalType, Value};
use std::collections::BTreeMap;
use std::sync::Arc;

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct LabelId(pub u32);

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct RelTypeId(pub u32);

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct TableId(pub u32);

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Label {
    pub id: LabelId,
    pub name: String,
}

/// The lookup directory shares the immutable symbol rather than allocating a
/// second name. Ordering and borrowed lookup retain their string semantics.
#[derive(Debug, Clone)]
struct LabelNameKey(Arc<Label>);

impl std::borrow::Borrow<str> for LabelNameKey {
    fn borrow(&self) -> &str {
        &self.0.name
    }
}

impl PartialEq for LabelNameKey {
    fn eq(&self, other: &Self) -> bool {
        self.0.name == other.0.name
    }
}

impl Eq for LabelNameKey {}

impl PartialOrd for LabelNameKey {
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for LabelNameKey {
    fn cmp(&self, other: &Self) -> std::cmp::Ordering {
        self.0.name.cmp(&other.0.name)
    }
}

/// Admission token for a retained immutable symbol. Standalone callers remain
/// responsible for their allocation policy and complete backing capacity.
#[doc(hidden)]
pub trait RetainedLabelAllocation {
    fn bytes(&self) -> usize;
}

/// Own one admitted immutable symbol without retaining the catalog directory.
#[doc(hidden)]
#[derive(Debug)]
pub struct RetainedLabelName<A> {
    label: Arc<Label>,
    _allocation: A,
}

impl<A> RetainedLabelName<A> {
    pub fn id(&self) -> LabelId {
        self.label.id
    }

    pub fn name(&self) -> &str {
        &self.label.name
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RelType {
    pub id: RelTypeId,
    pub name: String,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct IndexId(pub u32);

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct ConstraintId(pub u32);

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct PropertyId(pub u32);

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum IndexKind {
    Equality,
    Range,
    FullText,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum ConstraintKind {
    NodePropertyUnique,
    NodePropertyExists,
    RelationshipPropertyUnique,
    RelationshipPropertyExists,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum ConstraintSubject {
    Node(LabelId),
    Relationship(RelTypeId),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum TableKind {
    Node,
    Relationship,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SchemaObjectState {
    DeleteOnly,
    WriteOnly,
    Backfill,
    Validating,
    Public,
    Gc,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum PropertyType {
    Any,
    Bool,
    Int,
    Float,
    /// Application string eligible for statistics; exposed as VARCHAR-like DDL.
    String,
    /// Unbounded text payload. Optimizer value statistics intentionally skip it.
    Text,
    List,
    Vector(crate::VectorDimension),
}

impl PropertyType {
    pub const fn logical_type(self) -> LogicalType {
        match self {
            Self::Any => LogicalType::Any,
            Self::Bool => LogicalType::Boolean,
            Self::Int => LogicalType::Int64,
            Self::Float => LogicalType::Float64,
            Self::String => LogicalType::String,
            Self::Text => LogicalType::Text,
            Self::List => LogicalType::List,
            Self::Vector(dimension) => LogicalType::Vector(dimension),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct IndexDescriptor {
    pub id: IndexId,
    pub label_id: LabelId,
    pub property: String,
    pub kind: IndexKind,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CompositeIndexDescriptor {
    pub id: IndexId,
    pub label_id: LabelId,
    pub properties: Vec<String>,
}

/// A compact, payload-free sample for one explicit property index.
///
/// `index_size`, `unique_values`, and `sample_size` describe one coherent
/// sampling epoch. Mutations after that epoch only advance
/// `updates_since_sample`; they never rewrite the sampled counters in place.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct IndexStatisticsSample {
    pub index_size: u64,
    pub unique_values: u64,
    pub sample_size: u64,
    pub updates_since_sample: u64,
}

impl IndexStatisticsSample {
    pub const STALE_UPDATE_PERCENT: u64 = 5;

    pub fn exact(index_size: u64, unique_values: u64) -> Self {
        Self {
            index_size,
            unique_values,
            sample_size: index_size,
            updates_since_sample: 0,
        }
    }

    pub fn is_valid(self) -> bool {
        self.sample_size <= self.index_size
            && self.unique_values <= self.sample_size
            && (self.sample_size != 0 || self.unique_values == 0)
    }

    pub fn max_fresh_updates(self) -> u64 {
        self.index_size
            .saturating_mul(Self::STALE_UPDATE_PERCENT)
            .div_ceil(100)
            .max(1)
    }

    pub fn is_stale(self) -> bool {
        self.updates_since_sample > self.max_fresh_updates()
    }

    pub fn estimated_unique_values(self) -> Option<u64> {
        if !self.is_valid() || self.is_stale() || self.sample_size == 0 {
            return None;
        }
        Some(
            self.unique_values
                .saturating_mul(self.index_size)
                .div_ceil(self.sample_size)
                .clamp(1, self.index_size.max(1)),
        )
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ConstraintDescriptor {
    pub id: ConstraintId,
    pub subject: ConstraintSubject,
    pub property: String,
    pub kind: ConstraintKind,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TableDescriptor {
    pub id: TableId,
    pub name: String,
    pub kind: TableKind,
    pub state: SchemaObjectState,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PropertyDescriptor {
    pub id: PropertyId,
    pub table_id: TableId,
    pub name: String,
    pub value_type: PropertyType,
    pub nullable: bool,
    pub state: SchemaObjectState,
    /// Value written when a record of this table is created without the
    /// property. `None` (the only state older catalogs can encode) means the
    /// property stays absent.
    pub default: Option<DeclaredPropertyDefault>,
}

/// A property default as declared by DDL.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DeclaredPropertyDefault {
    /// Applied to records created after the declaration.
    pub value: PropertyDefault,
    /// Written to records that already existed without the property when the
    /// default was declared. Resolved once at declaration time, so a
    /// `current_timestamp()` backfill writes one instant across every bounded
    /// maintenance run (Kùzu `ALTER TABLE ... ADD ... DEFAULT` semantics).
    pub backfill_value: Value,
}

/// One declared property descriptor, resolved to its table name, as exposed
/// by catalog introspection.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PropertySchema {
    pub table_kind: TableKind,
    pub table: String,
    pub property: String,
    pub value_type: PropertyType,
    pub nullable: bool,
    pub state: SchemaObjectState,
    /// The declared default, if any. Older catalogs report `None`.
    pub default: Option<DeclaredPropertyDefault>,
}

impl DeclaredPropertyDefault {
    /// Resolves `value` at the current creation clock for a new declaration.
    pub fn declare(value: PropertyDefault) -> Self {
        let backfill_value = value.resolve(PropertyDefault::creation_clock());
        Self {
            value,
            backfill_value,
        }
    }
}

/// A declared property default, applied only when a node or relationship is
/// created without the property. An explicit NULL in the creating write is
/// kept; the default never fills properties at read time.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PropertyDefault {
    /// A constant literal (bool, integer, float, string or list of those).
    Value(Value),
    /// `current_timestamp()`: the representation HawDB's own
    /// `current_timestamp()` produces (`Int` epoch nanoseconds), one value per
    /// writing transaction, truncated to whole milliseconds (Kùzu semantics).
    CurrentTimestamp,
}

impl PropertyDefault {
    /// Resolves the default for a record created by a transaction whose
    /// creation clock is `clock`.
    pub fn resolve(&self, clock: crate::temporal::PlainDateTime) -> Value {
        match self {
            Self::Value(value) => value.clone(),
            Self::CurrentTimestamp => Value::Int(
                crate::temporal::types::epoch_millis(clock.assume_utc())
                    .saturating_mul(1_000_000)
                    .max(0),
            ),
        }
    }

    /// The `current_timestamp()` creation clock: the statement clock truncated
    /// to whole milliseconds, as a timezone-naive UTC timestamp.
    pub fn creation_clock() -> crate::temporal::PlainDateTime {
        let now = crate::temporal::statement_now();
        let millis = crate::temporal::types::epoch_millis(now);
        crate::temporal::types::utc_datetime(
            crate::temporal::types::datetime_from_millis(millis).unwrap_or(now),
        )
    }

    /// Whether this descriptor state applies defaults to newly created records.
    pub const fn applies_in(state: SchemaObjectState) -> bool {
        matches!(
            state,
            SchemaObjectState::WriteOnly
                | SchemaObjectState::Backfill
                | SchemaObjectState::Validating
                | SchemaObjectState::Public
        )
    }
}

impl std::fmt::Display for PropertyDefault {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Value(value) => write!(f, "{value:?}"),
            Self::CurrentTimestamp => f.write_str("current_timestamp()"),
        }
    }
}

#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct BasicGraphStatistics {
    pub computed_at_commit_epoch: u64,
    pub node_count: u64,
    pub relationship_count: u64,
    pub label_counts: BTreeMap<LabelId, u64>,
    pub rel_type_counts: BTreeMap<RelTypeId, u64>,
}

/// Whether a complete advanced-statistics snapshot describes the current graph epoch.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AdvancedStatisticsFreshness {
    /// The snapshot is complete and was computed at the current graph epoch.
    Fresh,
    /// A complete snapshot exists, but it describes a different graph epoch.
    Stale,
    /// No complete advanced-statistics snapshot is available.
    Unavailable,
}

impl AdvancedStatisticsFreshness {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Fresh => "fresh",
            Self::Stale => "stale",
            Self::Unavailable => "unavailable",
        }
    }
}

#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct GraphStatistics {
    pub computed_at_commit_epoch: u64,
    pub advanced_statistics_complete: bool,
    pub histogram_sample_limit: usize,
    pub node_count: u64,
    pub relationship_count: u64,
    pub label_counts: BTreeMap<LabelId, u64>,
    pub rel_type_counts: BTreeMap<RelTypeId, u64>,
    pub rel_type_source_counts: BTreeMap<RelTypeId, u64>,
    pub rel_type_target_counts: BTreeMap<RelTypeId, u64>,
    pub path_counts: BTreeMap<(LabelId, RelTypeId, LabelId), u64>,
    pub path_source_distinct_counts: BTreeMap<(LabelId, RelTypeId, LabelId), u64>,
    pub path_target_distinct_counts: BTreeMap<(LabelId, RelTypeId, LabelId), u64>,
    pub bounded_path_counts: BTreeMap<(LabelId, RelTypeId, LabelId, usize), u64>,
    /// Complete enumeration of homogeneous directed walks through this hop.
    /// Missing tuples within 1..=hop are zero in this statistics snapshot. None means unavailable,
    /// truncated, or legacy statistics whose coverage is unknown.
    pub bounded_path_complete_through_hop: Option<usize>,
    pub bounded_path_source_distinct_counts: BTreeMap<(LabelId, RelTypeId, LabelId, usize), u64>,
    pub bounded_path_target_distinct_counts: BTreeMap<(LabelId, RelTypeId, LabelId, usize), u64>,
    pub index_samples: BTreeMap<IndexId, IndexStatisticsSample>,
    pub property_distinct_counts: BTreeMap<(LabelId, String), u64>,
    pub rel_property_distinct_counts: BTreeMap<(RelTypeId, String), u64>,
    pub property_histograms: BTreeMap<(LabelId, String), Vec<Value>>,
    pub rel_property_histograms: BTreeMap<(RelTypeId, String), Vec<Value>>,
    pub sampled_property_histograms: BTreeMap<(LabelId, String), bool>,
    pub sampled_rel_property_histograms: BTreeMap<(RelTypeId, String), bool>,
    pub property_distributions: BTreeMap<(LabelId, String), crate::CompressedHistogram>,
    pub rel_property_distributions: BTreeMap<(RelTypeId, String), crate::CompressedHistogram>,
}

impl GraphStatistics {
    /// Classifies only advanced statistics; basic counts may be newer than this snapshot.
    pub fn advanced_statistics_freshness(
        &self,
        current_commit_epoch: u64,
    ) -> AdvancedStatisticsFreshness {
        if !self.advanced_statistics_complete {
            AdvancedStatisticsFreshness::Unavailable
        } else if self.computed_at_commit_epoch == current_commit_epoch {
            AdvancedStatisticsFreshness::Fresh
        } else {
            AdvancedStatisticsFreshness::Stale
        }
    }

    /// Returns the observable lag without underflowing on an invalid future snapshot epoch.
    pub fn advanced_statistics_commit_lag(&self, current_commit_epoch: u64) -> u64 {
        current_commit_epoch.saturating_sub(self.computed_at_commit_epoch)
    }
}

mod snapshot;
#[cfg(test)]
mod snapshot_tests;

use std::sync::atomic::{AtomicU64, Ordering};

static NEXT_CATALOG_REVISION: AtomicU64 = AtomicU64::new(1);

fn next_catalog_revision() -> u64 {
    NEXT_CATALOG_REVISION.fetch_add(1, Ordering::Relaxed)
}

#[inline]
const fn table_kind_bucket(kind: TableKind) -> usize {
    match kind {
        TableKind::Node => 0,
        TableKind::Relationship => 1,
    }
}

#[derive(Debug, Default, Clone)]
pub struct Catalog {
    labels_by_name: snapshot::CatalogSnapshot<BTreeMap<LabelNameKey, LabelId>>,
    labels: snapshot::CatalogSnapshot<Vec<Arc<Label>>>,
    rel_types_by_name: snapshot::CatalogSnapshot<BTreeMap<String, RelTypeId>>,
    rel_types: snapshot::CatalogSnapshot<Vec<RelType>>,
    tables_by_key: snapshot::CatalogSnapshot<[BTreeMap<String, TableId>; 2]>,
    tables: snapshot::CatalogSnapshot<Vec<TableDescriptor>>,
    properties_by_key: snapshot::CatalogSnapshot<BTreeMap<TableId, BTreeMap<String, PropertyId>>>,
    properties: snapshot::CatalogSnapshot<Vec<PropertyDescriptor>>,
    /// Durable resume cursor (`last_record_id`) for in-progress property
    /// `DEFAULT` backfills. Present only while a property is in `Backfill`.
    property_backfill_cursors: snapshot::CatalogSnapshot<BTreeMap<PropertyId, u64>>,
    property_indexes_by_key:
        snapshot::CatalogSnapshot<BTreeMap<(LabelId, IndexKind), BTreeMap<String, IndexId>>>,
    property_indexes: snapshot::CatalogSnapshot<Vec<IndexDescriptor>>,
    composite_property_indexes_by_key:
        snapshot::CatalogSnapshot<BTreeMap<(LabelId, Vec<String>), IndexId>>,
    composite_property_indexes: snapshot::CatalogSnapshot<Vec<CompositeIndexDescriptor>>,
    composite_property_index_schemas: snapshot::CatalogSnapshot<Vec<Arc<[String]>>>,
    constraints_by_key: snapshot::CatalogSnapshot<
        BTreeMap<(ConstraintSubject, ConstraintKind), BTreeMap<String, ConstraintId>>,
    >,
    constraints: snapshot::CatalogSnapshot<Vec<ConstraintDescriptor>>,
    schema_revision: u64,
    lifecycle_revision: u64,
}

impl PartialEq for Catalog {
    fn eq(&self, other: &Self) -> bool {
        self.eq_excluding_indexes_and_constraints(other)
            && self.property_backfill_cursors == other.property_backfill_cursors
            && self.indexes_eq(other)
            && self.constraints_by_key == other.constraints_by_key
            && self.constraints == other.constraints
    }
}

impl Eq for Catalog {}

impl Catalog {
    /// Compares graph schema identity (labels, relationship types, tables, and
    /// property descriptors) while ignoring secondary property indexes and
    /// constraints. Canonical records, property spill, and adjacency depend
    /// only on this portion of the catalog.
    pub fn eq_excluding_indexes_and_constraints(&self, other: &Self) -> bool {
        self.labels_by_name == other.labels_by_name
            && self.labels == other.labels
            && self.rel_types_by_name == other.rel_types_by_name
            && self.rel_types == other.rel_types
            && self.tables_by_key == other.tables_by_key
            && self.tables == other.tables
            && self.properties_by_key == other.properties_by_key
            && self.properties == other.properties
    }

    /// Compares property index definitions (single-property and composite).
    pub fn indexes_eq(&self, other: &Self) -> bool {
        self.property_indexes_by_key == other.property_indexes_by_key
            && self.property_indexes == other.property_indexes
            && self.composite_property_indexes_by_key == other.composite_property_indexes_by_key
            && self.composite_property_indexes == other.composite_property_indexes
    }

    /// Compares graph schema and index definitions while ignoring constraints.
    /// Persistent property projections depend on indexes but not constraints.
    pub fn eq_excluding_constraints(&self, other: &Self) -> bool {
        self.eq_excluding_indexes_and_constraints(other) && self.indexes_eq(other)
    }

    /// Monotonic process-local revision incremented on structural catalog
    /// mutations (labels, relationship types, tables, property descriptors,
    /// indexes, and constraints). Preserved across `Clone` and unchanged by
    /// descriptor lifecycle-state transitions.
    pub fn schema_revision(&self) -> u64 {
        self.schema_revision
    }

    /// Monotonic process-local revision incremented when descriptor lifecycle
    /// states or defaults change without modifying structural schema identity.
    pub fn lifecycle_revision(&self) -> u64 {
        self.lifecycle_revision
    }

    fn bump_schema_revision(&mut self) {
        self.schema_revision = next_catalog_revision();
    }

    fn bump_lifecycle_revision(&mut self) {
        self.lifecycle_revision = next_catalog_revision();
    }
    pub fn is_empty(&self) -> bool {
        self.labels_by_name.is_empty()
            && self.rel_types_by_name.is_empty()
            && self.tables_by_key.iter().all(BTreeMap::is_empty)
            && self.properties_by_key.is_empty()
            && self.property_indexes_by_key.is_empty()
            && self.composite_property_indexes_by_key.is_empty()
            && self.constraints_by_key.is_empty()
    }

    pub fn get_or_create_label(&mut self, name: &str) -> LabelId {
        if let Some(id) = self.labels_by_name.get(name) {
            return *id;
        }
        let id = LabelId(self.labels.len() as u32);
        let label = Arc::new(Label {
            id,
            name: name.to_string(),
        });
        self.labels_by_name
            .insert(LabelNameKey(Arc::clone(&label)), id);
        self.labels.push(label);
        self.bump_schema_revision();
        id
    }

    pub fn label_id(&self, name: &str) -> Option<LabelId> {
        self.labels_by_name.get(name).copied()
    }

    pub fn label_name(&self, id: LabelId) -> Option<&str> {
        self.labels
            .get(id.0 as usize)
            .map(|label| label.name.as_str())
    }

    pub fn labels(&self) -> impl Iterator<Item = &Label> {
        self.labels.iter().map(Arc::as_ref)
    }

    /// Complete immutable symbol backing capacity, observed without capture.
    #[doc(hidden)]
    pub fn retained_label_name_capacity_bytes(&self, id: LabelId) -> crate::Result<Option<usize>> {
        self.labels
            .get(id.0 as usize)
            .map(|label| Self::label_name_capacity_bytes(label))
            .transpose()
    }

    fn label_name_capacity_bytes(label: &Label) -> crate::Result<usize> {
        std::mem::size_of::<Label>()
            .checked_add(2 * std::mem::size_of::<usize>())
            .and_then(|bytes| bytes.checked_add(label.name.capacity()))
            .ok_or_else(|| crate::HawDBError::Execution("label capacity overflow".into()))
    }

    /// Reserve a label's complete name capacity before retaining its immutable
    /// owner. Missing IDs do not invoke admission; host refusals stay typed.
    /// Container and adapter metadata require separate caller admission.
    #[doc(hidden)]
    pub fn retain_label_name_with_admission<A: RetainedLabelAllocation, E>(
        &self,
        id: LabelId,
        allocate: impl FnOnce(usize) -> std::result::Result<A, E>,
    ) -> std::result::Result<Option<RetainedLabelName<A>>, E>
    where
        E: From<crate::HawDBError>,
    {
        let Some(label) = self.labels.get(id.0 as usize) else {
            return Ok(None);
        };
        let bytes = Self::label_name_capacity_bytes(label)?;
        let allocation = allocate(bytes)?;
        if allocation.bytes() < bytes {
            return Err(crate::HawDBError::Execution(
                "retained label admission returned an insufficient allocation permit".into(),
            )
            .into());
        }
        Ok(Some(RetainedLabelName {
            label: Arc::clone(label),
            _allocation: allocation,
        }))
    }

    pub fn get_or_create_rel_type(&mut self, name: &str) -> RelTypeId {
        if let Some(id) = self.rel_types_by_name.get(name) {
            return *id;
        }
        let id = RelTypeId(self.rel_types.len() as u32);
        self.rel_types.push(RelType {
            id,
            name: name.to_string(),
        });
        self.rel_types_by_name.insert(name.to_string(), id);
        self.bump_schema_revision();
        id
    }

    pub fn rel_type_id(&self, name: &str) -> Option<RelTypeId> {
        self.rel_types_by_name.get(name).copied()
    }

    pub fn rel_type_name(&self, id: RelTypeId) -> Option<&str> {
        self.rel_types
            .get(id.0 as usize)
            .map(|rel_type| rel_type.name.as_str())
    }

    pub fn rel_types(&self) -> impl Iterator<Item = &RelType> {
        self.rel_types.iter()
    }

    pub fn get_or_create_table(&mut self, kind: TableKind, name: &str) -> TableId {
        let bucket = table_kind_bucket(kind);
        if let Some(id) = self.tables_by_key[bucket].get(name) {
            return *id;
        }
        let id = TableId(self.tables.len() as u32);
        let owned_name = name.to_string();
        self.tables.push(TableDescriptor {
            id,
            name: owned_name.clone(),
            kind,
            state: SchemaObjectState::Public,
        });
        self.tables_by_key[bucket].insert(owned_name, id);
        self.bump_schema_revision();
        id
    }

    pub fn table_id(&self, kind: TableKind, name: &str) -> Option<TableId> {
        self.tables_by_key[table_kind_bucket(kind)]
            .get(name)
            .copied()
    }

    pub fn table_descriptor(&self, id: TableId) -> Option<&TableDescriptor> {
        self.tables
            .get(id.0 as usize)
            .filter(|table| !table.name.is_empty())
    }

    pub fn set_table_state(&mut self, id: TableId, state: SchemaObjectState) -> bool {
        let Some(table) = self.tables.get_mut(id.0 as usize) else {
            return false;
        };
        if table.name.is_empty() {
            return false;
        }
        if table.state != state {
            table.state = state;
            self.bump_lifecycle_revision();
        }
        true
    }

    pub fn remove_table_descriptor(&mut self, id: TableId) -> bool {
        let Some(table) = self.tables.get_mut(id.0 as usize) else {
            return false;
        };
        if table.name.is_empty() {
            return false;
        }
        let bucket = table_kind_bucket(table.kind);
        let name = std::mem::take(&mut table.name);
        self.tables_by_key[bucket].remove(&name);

        let property_ids = self
            .properties
            .iter()
            .filter(|property| property.table_id == id && !property.name.is_empty())
            .map(|property| property.id)
            .collect::<Vec<_>>();
        for property_id in property_ids {
            self.remove_property_descriptor(property_id);
        }
        self.bump_schema_revision();
        true
    }

    pub fn import_table(
        &mut self,
        id: TableId,
        kind: TableKind,
        name: String,
        state: SchemaObjectState,
    ) {
        let index = id.0 as usize;
        while self.tables.len() <= index {
            let next = TableId(self.tables.len() as u32);
            self.tables.push(TableDescriptor {
                id: next,
                name: String::new(),
                kind: TableKind::Node,
                state: SchemaObjectState::Public,
            });
        }
        self.tables[index] = TableDescriptor {
            id,
            name: name.clone(),
            kind,
            state,
        };
        self.tables_by_key[table_kind_bucket(kind)].insert(name, id);
        self.bump_schema_revision();
    }

    pub fn table_descriptors(&self) -> impl Iterator<Item = &TableDescriptor> {
        self.tables.iter().filter(|table| !table.name.is_empty())
    }

    pub fn get_or_create_property(
        &mut self,
        table_id: TableId,
        name: &str,
        value_type: PropertyType,
        nullable: bool,
    ) -> PropertyId {
        self.get_or_create_property_with_default(
            table_id,
            name,
            value_type,
            nullable,
            None,
            SchemaObjectState::Public,
        )
    }

    /// Creates a descriptor with an optional creation-time default in the
    /// given initial state, or returns the existing descriptor unchanged.
    ///
    /// This is a low-level idempotent catalog insertion primitive used by WAL
    /// replay and tests; DDL entry points must validate conflicting
    /// re-declarations of `value_type`, `nullable`, or `default` before
    /// calling it.
    pub fn get_or_create_property_with_default(
        &mut self,
        table_id: TableId,
        name: &str,
        value_type: PropertyType,
        nullable: bool,
        default: Option<DeclaredPropertyDefault>,
        state: SchemaObjectState,
    ) -> PropertyId {
        if let Some(id) = self
            .properties_by_key
            .get(&table_id)
            .and_then(|props| props.get(name))
        {
            return *id;
        }
        let id = PropertyId(self.properties.len() as u32);
        let owned_name = name.to_string();
        self.properties.push(PropertyDescriptor {
            id,
            table_id,
            name: owned_name.clone(),
            value_type,
            nullable,
            state,
            default,
        });
        self.properties_by_key
            .entry(table_id)
            .or_default()
            .insert(owned_name, id);
        self.bump_schema_revision();
        id
    }

    pub fn property_descriptor_id(&self, table_id: TableId, name: &str) -> Option<PropertyId> {
        self.properties_by_key
            .get(&table_id)
            .and_then(|props| props.get(name))
            .copied()
    }

    pub fn import_property_descriptor(
        &mut self,
        id: PropertyId,
        table_id: TableId,
        name: String,
        value_type: PropertyType,
        nullable: bool,
        state: SchemaObjectState,
    ) {
        let index = id.0 as usize;
        while self.properties.len() <= index {
            let next = PropertyId(self.properties.len() as u32);
            self.properties.push(PropertyDescriptor {
                id: next,
                table_id: TableId(0),
                name: String::new(),
                value_type: PropertyType::Any,
                nullable: true,
                state: SchemaObjectState::Public,
                default: None,
            });
        }
        self.properties[index] = PropertyDescriptor {
            id,
            table_id,
            name: name.clone(),
            value_type,
            nullable,
            state,
            default: None,
        };
        self.properties_by_key
            .entry(table_id)
            .or_default()
            .insert(name, id);
        self.bump_schema_revision();
    }

    pub fn property_descriptors(&self) -> impl Iterator<Item = &PropertyDescriptor> {
        self.properties
            .iter()
            .filter(|property| !property.name.is_empty())
    }

    /// Borrows one table's live descriptors in property-name order.
    ///
    /// The existing key map bounds the visit to this table; callers can apply
    /// a small inspection limit without scanning unrelated schema objects.
    pub fn table_property_descriptors(
        &self,
        table_id: TableId,
    ) -> impl Iterator<Item = &PropertyDescriptor> {
        self.properties_by_key
            .get(&table_id)
            .into_iter()
            .flat_map(BTreeMap::values)
            .filter_map(|id| self.property_descriptor(*id))
    }

    pub fn property_descriptor(&self, id: PropertyId) -> Option<&PropertyDescriptor> {
        self.properties
            .get(id.0 as usize)
            .filter(|property| !property.name.is_empty())
    }

    /// Restores a persisted default on an imported descriptor.
    pub fn set_property_default(
        &mut self,
        id: PropertyId,
        default: Option<DeclaredPropertyDefault>,
    ) -> bool {
        let Some(property) = self.properties.get_mut(id.0 as usize) else {
            return false;
        };
        if property.name.is_empty() {
            return false;
        }
        property.default = default;
        self.bump_lifecycle_revision();
        true
    }

    /// Returns the durable resume cursor (`last_record_id`) for an in-progress
    /// property `DEFAULT` backfill, if one has been persisted.
    pub fn property_backfill_cursor(&self, id: PropertyId) -> Option<u64> {
        self.property_backfill_cursors.get(&id).copied()
    }

    /// Iterates persisted backfill resume cursors in deterministic `PropertyId` order.
    pub fn property_backfill_cursors(&self) -> impl Iterator<Item = (PropertyId, u64)> + '_ {
        self.property_backfill_cursors
            .iter()
            .map(|(id, cursor)| (*id, *cursor))
    }

    /// Sets or clears the backfill resume cursor for a live descriptor.
    /// Non-`None` cursors are accepted only while the descriptor is in `Backfill`.
    pub fn set_property_backfill_cursor(&mut self, id: PropertyId, cursor: Option<u64>) -> bool {
        let Some(property) = self.properties.get(id.0 as usize) else {
            return false;
        };
        if property.name.is_empty() {
            return false;
        }
        match cursor {
            Some(last_record_id) => {
                if property.state != SchemaObjectState::Backfill {
                    return false;
                }
                if self.property_backfill_cursors.get(&id) != Some(&last_record_id) {
                    self.property_backfill_cursors.insert(id, last_record_id);
                    self.bump_lifecycle_revision();
                }
            }
            None => {
                if self.property_backfill_cursors.remove(&id).is_some() {
                    self.bump_lifecycle_revision();
                }
            }
        }
        true
    }

    /// Every live property descriptor with its table, ordered by table kind,
    /// table name and property name.
    pub fn property_schemas(&self) -> Vec<PropertySchema> {
        let mut schemas = self
            .property_descriptors()
            .filter_map(|property| {
                let table = self.table_descriptor(property.table_id)?;
                Some(PropertySchema {
                    table_kind: table.kind,
                    table: table.name.clone(),
                    property: property.name.clone(),
                    value_type: property.value_type,
                    nullable: property.nullable,
                    state: property.state,
                    default: property.default.clone(),
                })
            })
            .collect::<Vec<_>>();
        schemas.sort_by(|left, right| {
            (left.table_kind, &left.table, &left.property).cmp(&(
                right.table_kind,
                &right.table,
                &right.property,
            ))
        });
        schemas
    }

    /// Whether any live descriptor declares a default.
    pub fn has_property_defaults(&self) -> bool {
        self.property_descriptors()
            .any(|property| property.default.is_some())
    }

    /// Defaults to apply to a record of `kind` table `name` created now:
    /// descriptors whose state admits writes and that declare a default.
    pub fn creation_defaults(
        &self,
        kind: TableKind,
        name: &str,
    ) -> impl Iterator<Item = (&str, &PropertyDefault)> {
        self.table_id(kind, name)
            .into_iter()
            .flat_map(move |table_id| self.table_property_descriptors(table_id))
            .filter(|property| PropertyDefault::applies_in(property.state))
            .filter_map(|property| {
                property
                    .default
                    .as_ref()
                    .map(|default| (property.name.as_str(), &default.value))
            })
    }

    /// Inserts every applicable default whose key is absent from
    /// `properties`. Present keys, including explicit NULLs, are kept.
    pub fn fill_creation_defaults(
        &self,
        kind: TableKind,
        name: &str,
        properties: &mut BTreeMap<String, Value>,
        clock: &mut impl FnMut() -> crate::temporal::PlainDateTime,
    ) {
        for (property, default) in self.creation_defaults(kind, name) {
            if !properties.contains_key(property) {
                properties.insert(property.to_string(), default.resolve(clock()));
            }
        }
    }

    pub fn set_property_state(&mut self, id: PropertyId, state: SchemaObjectState) -> bool {
        let Some(property) = self.properties.get_mut(id.0 as usize) else {
            return false;
        };
        if property.name.is_empty() {
            return false;
        }
        let mut changed = false;
        if property.state != state {
            property.state = state;
            changed = true;
        }
        if state != SchemaObjectState::Backfill
            && self.property_backfill_cursors.remove(&id).is_some()
        {
            changed = true;
        }
        if changed {
            self.bump_lifecycle_revision();
        }
        true
    }

    pub fn remove_property_descriptor(&mut self, id: PropertyId) -> bool {
        let Some(property) = self.properties.get_mut(id.0 as usize) else {
            return false;
        };
        if property.name.is_empty() {
            return false;
        }
        let table_id = property.table_id;
        let name = std::mem::take(&mut property.name);
        if let Some(props) = self.properties_by_key.get_mut(&table_id) {
            props.remove(&name);
            if props.is_empty() {
                self.properties_by_key.remove(&table_id);
            }
        }
        self.property_backfill_cursors.remove(&id);
        self.bump_schema_revision();
        true
    }

    pub fn get_or_create_property_index(&mut self, label_id: LabelId, property: &str) -> IndexId {
        self.get_or_create_property_index_with_kind(label_id, property, IndexKind::Equality)
    }

    pub fn get_or_create_property_index_with_kind(
        &mut self,
        label_id: LabelId,
        property: &str,
        kind: IndexKind,
    ) -> IndexId {
        if let Some(id) = self
            .property_indexes_by_key
            .get(&(label_id, kind))
            .and_then(|props| props.get(property))
        {
            return *id;
        }
        let id = self.next_index_id();
        let owned_property = property.to_string();
        self.property_indexes.push(IndexDescriptor {
            id,
            label_id,
            property: owned_property.clone(),
            kind,
        });
        self.property_indexes_by_key
            .entry((label_id, kind))
            .or_default()
            .insert(owned_property, id);
        self.bump_schema_revision();
        id
    }

    pub fn property_index_id(&self, label_id: LabelId, property: &str) -> Option<IndexId> {
        self.property_index_id_with_kind(label_id, property, IndexKind::Equality)
    }

    pub fn property_index_id_with_kind(
        &self,
        label_id: LabelId,
        property: &str,
        kind: IndexKind,
    ) -> Option<IndexId> {
        self.property_indexes_by_key
            .get(&(label_id, kind))
            .and_then(|props| props.get(property))
            .copied()
    }

    pub fn import_property_index(&mut self, id: IndexId, label_id: LabelId, property: String) {
        self.import_property_index_with_kind(id, label_id, property, IndexKind::Equality);
    }

    pub fn import_property_index_with_kind(
        &mut self,
        id: IndexId,
        label_id: LabelId,
        property: String,
        kind: IndexKind,
    ) {
        let index = id.0 as usize;
        while self.property_indexes.len() <= index {
            let next = IndexId(self.property_indexes.len() as u32);
            self.property_indexes.push(IndexDescriptor {
                id: next,
                label_id: LabelId(0),
                property: String::new(),
                kind: IndexKind::Equality,
            });
        }
        self.property_indexes[index] = IndexDescriptor {
            id,
            label_id,
            property: property.clone(),
            kind,
        };
        self.property_indexes_by_key
            .entry((label_id, kind))
            .or_default()
            .insert(property, id);
        self.bump_schema_revision();
    }

    pub fn property_indexes(&self) -> impl Iterator<Item = &IndexDescriptor> {
        self.property_indexes
            .iter()
            .filter(|index| !index.property.is_empty())
    }

    pub fn property_index_descriptor(&self, id: IndexId) -> Option<&IndexDescriptor> {
        self.property_indexes().find(|index| index.id == id)
    }

    pub fn get_or_create_composite_property_index(
        &mut self,
        label_id: LabelId,
        properties: &[String],
    ) -> IndexId {
        let key = (label_id, properties.to_vec());
        if let Some(id) = self.composite_property_indexes_by_key.get(&key) {
            return *id;
        }
        let id = self.next_index_id();
        self.composite_property_indexes
            .push(CompositeIndexDescriptor {
                id,
                label_id,
                properties: properties.to_vec(),
            });
        self.composite_property_index_schemas
            .push(Arc::<[String]>::from(properties));
        self.composite_property_indexes_by_key.insert(key, id);
        self.bump_schema_revision();
        id
    }

    pub fn composite_property_index_id(
        &self,
        label_id: LabelId,
        properties: &[String],
    ) -> Option<IndexId> {
        self.composite_property_indexes_by_key
            .get(&(label_id, properties.to_vec()))
            .copied()
    }

    pub fn import_composite_property_index(
        &mut self,
        id: IndexId,
        label_id: LabelId,
        properties: Vec<String>,
    ) {
        self.composite_property_index_schemas
            .push(Arc::<[String]>::from(properties.as_slice()));
        self.composite_property_indexes
            .push(CompositeIndexDescriptor {
                id,
                label_id,
                properties: properties.clone(),
            });
        self.composite_property_indexes_by_key
            .insert((label_id, properties), id);
        self.bump_schema_revision();
    }

    pub fn composite_property_indexes(&self) -> impl Iterator<Item = &CompositeIndexDescriptor> {
        self.composite_property_indexes
            .iter()
            .filter(|index| !index.properties.is_empty())
    }

    pub fn composite_property_indexes_with_schemas(
        &self,
    ) -> impl Iterator<Item = (&CompositeIndexDescriptor, &Arc<[String]>)> {
        self.composite_property_indexes
            .iter()
            .zip(self.composite_property_index_schemas.iter())
            .filter(|(index, _)| !index.properties.is_empty())
    }

    pub fn composite_property_index_descriptor(
        &self,
        id: IndexId,
    ) -> Option<&CompositeIndexDescriptor> {
        self.composite_property_indexes()
            .find(|index| index.id == id)
    }

    pub fn has_scalar_property_index(&self, label_id: LabelId, property: &str) -> bool {
        [IndexKind::Equality, IndexKind::Range]
            .into_iter()
            .any(|kind| {
                self.property_index_id_with_kind(label_id, property, kind)
                    .is_some()
            })
    }

    pub fn supports_index_statistics(&self, id: IndexId) -> bool {
        match (
            self.property_index_descriptor(id),
            self.composite_property_index_descriptor(id),
        ) {
            (Some(index), None) => index.kind != IndexKind::FullText,
            (None, Some(_)) => true,
            _ => false,
        }
    }

    fn next_index_id(&self) -> IndexId {
        let next = self
            .property_indexes()
            .map(|index| index.id.0)
            .chain(self.composite_property_indexes().map(|index| index.id.0))
            .max()
            .map_or(0, |id| {
                id.checked_add(1)
                    .expect("schema index identifier space is exhausted")
            });
        IndexId(next)
    }

    pub fn get_or_create_unique_constraint(
        &mut self,
        label_id: LabelId,
        property: &str,
    ) -> ConstraintId {
        self.get_or_create_constraint(
            ConstraintSubject::Node(label_id),
            property,
            ConstraintKind::NodePropertyUnique,
        )
    }

    pub fn unique_constraint_id(&self, label_id: LabelId, property: &str) -> Option<ConstraintId> {
        self.constraint_id(
            ConstraintSubject::Node(label_id),
            property,
            ConstraintKind::NodePropertyUnique,
        )
    }

    pub fn get_or_create_node_property_exists_constraint(
        &mut self,
        label_id: LabelId,
        property: &str,
    ) -> ConstraintId {
        self.get_or_create_constraint(
            ConstraintSubject::Node(label_id),
            property,
            ConstraintKind::NodePropertyExists,
        )
    }

    pub fn node_property_exists_constraint_id(
        &self,
        label_id: LabelId,
        property: &str,
    ) -> Option<ConstraintId> {
        self.constraint_id(
            ConstraintSubject::Node(label_id),
            property,
            ConstraintKind::NodePropertyExists,
        )
    }

    pub fn get_or_create_relationship_property_exists_constraint(
        &mut self,
        rel_type_id: RelTypeId,
        property: &str,
    ) -> ConstraintId {
        self.get_or_create_constraint(
            ConstraintSubject::Relationship(rel_type_id),
            property,
            ConstraintKind::RelationshipPropertyExists,
        )
    }

    pub fn relationship_property_exists_constraint_id(
        &self,
        rel_type_id: RelTypeId,
        property: &str,
    ) -> Option<ConstraintId> {
        self.constraint_id(
            ConstraintSubject::Relationship(rel_type_id),
            property,
            ConstraintKind::RelationshipPropertyExists,
        )
    }

    pub fn get_or_create_relationship_unique_constraint(
        &mut self,
        rel_type_id: RelTypeId,
        property: &str,
    ) -> ConstraintId {
        self.get_or_create_constraint(
            ConstraintSubject::Relationship(rel_type_id),
            property,
            ConstraintKind::RelationshipPropertyUnique,
        )
    }

    pub fn relationship_unique_constraint_id(
        &self,
        rel_type_id: RelTypeId,
        property: &str,
    ) -> Option<ConstraintId> {
        self.constraint_id(
            ConstraintSubject::Relationship(rel_type_id),
            property,
            ConstraintKind::RelationshipPropertyUnique,
        )
    }

    pub fn import_unique_constraint(
        &mut self,
        id: ConstraintId,
        label_id: LabelId,
        property: String,
    ) {
        self.import_constraint(
            id,
            ConstraintSubject::Node(label_id),
            property,
            ConstraintKind::NodePropertyUnique,
        );
    }

    pub fn import_node_property_exists_constraint(
        &mut self,
        id: ConstraintId,
        label_id: LabelId,
        property: String,
    ) {
        self.import_constraint(
            id,
            ConstraintSubject::Node(label_id),
            property,
            ConstraintKind::NodePropertyExists,
        );
    }

    pub fn import_relationship_property_exists_constraint(
        &mut self,
        id: ConstraintId,
        rel_type_id: RelTypeId,
        property: String,
    ) {
        self.import_constraint(
            id,
            ConstraintSubject::Relationship(rel_type_id),
            property,
            ConstraintKind::RelationshipPropertyExists,
        );
    }

    pub fn import_relationship_unique_constraint(
        &mut self,
        id: ConstraintId,
        rel_type_id: RelTypeId,
        property: String,
    ) {
        self.import_constraint(
            id,
            ConstraintSubject::Relationship(rel_type_id),
            property,
            ConstraintKind::RelationshipPropertyUnique,
        );
    }

    fn get_or_create_constraint(
        &mut self,
        subject: ConstraintSubject,
        property: &str,
        kind: ConstraintKind,
    ) -> ConstraintId {
        if let Some(id) = self
            .constraints_by_key
            .get(&(subject, kind))
            .and_then(|props| props.get(property))
        {
            return *id;
        }
        let id = ConstraintId(self.constraints.len() as u32);
        let owned_property = property.to_string();
        self.constraints.push(ConstraintDescriptor {
            id,
            subject,
            property: owned_property.clone(),
            kind,
        });
        self.constraints_by_key
            .entry((subject, kind))
            .or_default()
            .insert(owned_property, id);
        self.bump_schema_revision();
        id
    }

    fn constraint_id(
        &self,
        subject: ConstraintSubject,
        property: &str,
        kind: ConstraintKind,
    ) -> Option<ConstraintId> {
        self.constraints_by_key
            .get(&(subject, kind))
            .and_then(|props| props.get(property))
            .copied()
    }

    fn import_constraint(
        &mut self,
        id: ConstraintId,
        subject: ConstraintSubject,
        property: String,
        kind: ConstraintKind,
    ) {
        let index = id.0 as usize;
        while self.constraints.len() <= index {
            let next = ConstraintId(self.constraints.len() as u32);
            self.constraints.push(ConstraintDescriptor {
                id: next,
                subject,
                property: String::new(),
                kind,
            });
        }
        self.constraints[index] = ConstraintDescriptor {
            id,
            subject,
            property: property.clone(),
            kind,
        };
        self.constraints_by_key
            .entry((subject, kind))
            .or_default()
            .insert(property, id);
        self.bump_schema_revision();
    }

    pub fn unique_constraints(&self) -> impl Iterator<Item = &ConstraintDescriptor> {
        self.constraints.iter().filter(|constraint| {
            !constraint.property.is_empty() && constraint.kind == ConstraintKind::NodePropertyUnique
        })
    }

    pub fn node_property_exists_constraints(&self) -> impl Iterator<Item = &ConstraintDescriptor> {
        self.constraints.iter().filter(|constraint| {
            !constraint.property.is_empty() && constraint.kind == ConstraintKind::NodePropertyExists
        })
    }

    pub fn relationship_property_exists_constraints(
        &self,
    ) -> impl Iterator<Item = &ConstraintDescriptor> {
        self.constraints.iter().filter(|constraint| {
            !constraint.property.is_empty()
                && constraint.kind == ConstraintKind::RelationshipPropertyExists
        })
    }

    pub fn relationship_unique_constraints(&self) -> impl Iterator<Item = &ConstraintDescriptor> {
        self.constraints.iter().filter(|constraint| {
            !constraint.property.is_empty()
                && constraint.kind == ConstraintKind::RelationshipPropertyUnique
        })
    }

    pub fn import_label(&mut self, id: LabelId, name: String) {
        let index = id.0 as usize;
        while self.labels.len() <= index {
            let next = LabelId(self.labels.len() as u32);
            self.labels.push(Arc::new(Label {
                id: next,
                name: String::new(),
            }));
        }
        let previous = self.labels[index].name.as_str();
        if self.labels_by_name.get(previous).copied() == Some(id) {
            self.labels_by_name.remove(previous);
        }
        self.labels_by_name.remove(name.as_str());
        let label = Arc::new(Label { id, name });
        self.labels_by_name
            .insert(LabelNameKey(Arc::clone(&label)), id);
        self.labels[index] = label;
        self.bump_schema_revision();
    }

    pub fn import_rel_type(&mut self, id: RelTypeId, name: String) {
        let index = id.0 as usize;
        while self.rel_types.len() <= index {
            let next = RelTypeId(self.rel_types.len() as u32);
            self.rel_types.push(RelType {
                id: next,
                name: String::new(),
            });
        }
        self.rel_types[index] = RelType {
            id,
            name: name.clone(),
        };
        self.rel_types_by_name.insert(name, id);
        self.bump_schema_revision();
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[derive(Debug)]
    struct LabelAllocation {
        bytes: usize,
        source_on_release: Option<std::sync::Weak<Label>>,
    }

    impl RetainedLabelAllocation for LabelAllocation {
        fn bytes(&self) -> usize {
            self.bytes
        }
    }

    impl Drop for LabelAllocation {
        fn drop(&mut self) {
            if let Some(source) = &self.source_on_release {
                assert_eq!(source.strong_count(), 0, "symbol must drop before permit");
            }
        }
    }

    #[test]
    fn retained_label_name_preserves_source_and_snapshot_without_catalog_pin() {
        let mut catalog = Catalog::default();
        let id = LabelId(0);
        let mut name = String::with_capacity(16 * 1024);
        name.push_str("original");
        catalog.import_label(id, name);
        let other = catalog.get_or_create_label("unrelated");
        let capacity = catalog.labels[id.0 as usize].name.capacity();
        let snapshot = catalog.clone();
        assert_eq!(
            snapshot.label_name(id).unwrap().as_ptr(),
            catalog.label_name(id).unwrap().as_ptr()
        );
        drop(snapshot);
        let original = Arc::downgrade(&catalog.labels[id.0 as usize]);
        let unrelated = Arc::downgrade(&catalog.labels[other.0 as usize]);
        let address = catalog.label_name(id).unwrap().as_ptr() as usize;
        let preflight = catalog
            .retained_label_name_capacity_bytes(id)
            .unwrap()
            .unwrap();
        let source = catalog
            .retain_label_name_with_admission(id, |bytes| -> crate::Result<_> {
                assert_eq!(original.strong_count(), 2);
                assert_eq!(bytes, preflight);
                assert!(
                    bytes
                        >= std::mem::size_of::<Label>()
                            + 2 * std::mem::size_of::<usize>()
                            + capacity
                );
                Ok(LabelAllocation {
                    bytes,
                    source_on_release: Some(original.clone()),
                })
            })
            .unwrap()
            .unwrap();
        catalog.import_label(id, "replacement".into());
        assert_eq!(catalog.label_name(id), Some("replacement"));
        assert_eq!(catalog.label_id("original"), None);
        assert_eq!(catalog.label_id("replacement"), Some(id));
        assert_eq!(
            original.strong_count(),
            1,
            "only the retained name survives"
        );
        drop(catalog);
        assert_eq!(unrelated.strong_count(), 0);
        assert_eq!(source.id(), id);
        assert_eq!(source.name(), "original");
        assert_eq!(source.name().as_ptr() as usize, address);
        drop(source);
        assert_eq!(original.strong_count(), 0);
    }

    #[test]
    fn import_label_removes_only_its_own_previous_name_mapping() {
        let mut catalog = Catalog::default();
        let original = catalog.get_or_create_label("original");
        let snapshot = catalog.clone();
        catalog.import_label(original, "replacement".into());
        assert_eq!(catalog.label_id("original"), None);
        assert_eq!(snapshot.label_id("original"), Some(original));
        assert_eq!(snapshot.label_id("replacement"), None);
        let renamed = catalog.get_or_create_label("original");
        assert_ne!(renamed, original);
        catalog.import_label(original, "original".into());
        assert_eq!(catalog.label_id("original"), Some(original));
        catalog.import_label(renamed, "third".into());
        assert_eq!(catalog.label_id("original"), Some(original));
        assert_eq!(catalog.label_id("replacement"), None);
        assert_eq!(catalog.label_id("third"), Some(renamed));
    }

    #[test]
    fn label_admission_refusal_and_missing_do_not_retain_source() {
        let mut catalog = Catalog::default();
        let id = catalog.get_or_create_label("Item");
        let source = &catalog.labels[id.0 as usize];
        let owners = Arc::strong_count(source);
        let result =
            catalog.retain_label_name_with_admission(id, |_| -> crate::Result<LabelAllocation> {
                assert_eq!(Arc::strong_count(source), owners);
                Err(crate::HawDBError::Execution(
                    "label admission sentinel".into(),
                ))
            });
        assert!(
            matches!(result, Err(crate::HawDBError::Execution(reason)) if reason == "label admission sentinel")
        );
        assert_eq!(Arc::strong_count(source), owners);
        let result = catalog.retain_label_name_with_admission(id, |_| -> crate::Result<_> {
            Ok(LabelAllocation {
                bytes: 0,
                source_on_release: None,
            })
        });
        assert!(
            matches!(result, Err(crate::HawDBError::Execution(reason)) if reason.contains("insufficient allocation permit"))
        );
        assert_eq!(Arc::strong_count(source), owners);
        assert!(catalog
            .retain_label_name_with_admission(
                LabelId(u32::MAX),
                |_| -> crate::Result<LabelAllocation> {
                    panic!("missing label must skip admission");
                }
            )
            .unwrap()
            .is_none());
    }

    #[test]
    fn label_admission_preserves_typed_host_refusal() {
        #[derive(Debug)]
        enum HostError {
            Refused { retryable: bool, identity: Arc<()> },
            Storage(crate::HawDBError),
        }
        impl From<crate::HawDBError> for HostError {
            fn from(error: crate::HawDBError) -> Self {
                Self::Storage(error)
            }
        }
        let mut catalog = Catalog::default();
        let id = catalog.get_or_create_label("Item");
        for retryable in [true, false] {
            let identity = Arc::new(());
            let result = catalog.retain_label_name_with_admission(
                id,
                |_| -> std::result::Result<LabelAllocation, HostError> {
                    Err(HostError::Refused {
                        retryable,
                        identity: Arc::clone(&identity),
                    })
                },
            );
            match result {
                Err(HostError::Refused {
                    retryable: observed,
                    identity: observed_identity,
                }) => {
                    assert_eq!(observed, retryable);
                    assert!(Arc::ptr_eq(&identity, &observed_identity));
                }
                Err(HostError::Storage(error)) => panic!("host error was converted: {error}"),
                Ok(_) => panic!("host refusal was ignored"),
            }
            assert_eq!(Arc::strong_count(&catalog.labels[id.0 as usize]), 2);
        }
    }

    #[test]
    fn label_directory_shares_names_and_preserves_borrowed_lookup_order() {
        let mut catalog = Catalog::default();
        for name in ["zeta", "alpha", "beta"] {
            let id = catalog.get_or_create_label(name);
            let (key, indexed_id) = catalog.labels_by_name.get_key_value(name).unwrap();
            assert_eq!(*indexed_id, id);
            assert!(Arc::ptr_eq(&key.0, &catalog.labels[id.0 as usize]));
        }
        assert_eq!(
            catalog
                .labels_by_name
                .keys()
                .map(|key| key.0.name.as_str())
                .collect::<Vec<_>>(),
            ["alpha", "beta", "zeta"]
        );
        let id = catalog.label_id("alpha").unwrap();
        catalog.import_label(id, "alpha".into());
        let (key, indexed_id) = catalog.labels_by_name.get_key_value("alpha").unwrap();
        assert_eq!(*indexed_id, id);
        assert!(Arc::ptr_eq(&key.0, &catalog.labels[id.0 as usize]));
        assert_eq!(catalog.get_or_create_label("alpha"), id);
    }

    #[test]
    fn advanced_statistics_freshness_requires_complete_current_epoch_data() {
        let unavailable = GraphStatistics {
            computed_at_commit_epoch: 7,
            advanced_statistics_complete: false,
            ..GraphStatistics::default()
        };
        assert_eq!(
            unavailable.advanced_statistics_freshness(7),
            AdvancedStatisticsFreshness::Unavailable
        );

        let complete = GraphStatistics {
            advanced_statistics_complete: true,
            ..unavailable
        };
        assert_eq!(
            complete.advanced_statistics_freshness(7),
            AdvancedStatisticsFreshness::Fresh
        );
        assert_eq!(
            complete.advanced_statistics_freshness(8),
            AdvancedStatisticsFreshness::Stale
        );
        assert_eq!(complete.advanced_statistics_commit_lag(9), 2);
    }

    #[test]
    fn property_types_map_to_shared_logical_types() {
        assert_eq!(PropertyType::Bool.logical_type(), LogicalType::Boolean);
        assert_eq!(PropertyType::Int.logical_type(), LogicalType::Int64);
        assert_eq!(PropertyType::Float.logical_type(), LogicalType::Float64);
        assert_eq!(PropertyType::String.logical_type(), LogicalType::String);
        assert_eq!(PropertyType::Text.logical_type(), LogicalType::Text);
        assert_eq!(PropertyType::List.logical_type(), LogicalType::List);
        assert_eq!(PropertyType::Any.logical_type(), LogicalType::Any);
    }

    #[test]
    fn index_identifiers_are_unique_across_descriptor_kinds() {
        let mut catalog = Catalog::default();
        let label = catalog.get_or_create_label("Memory");
        let composite = catalog.get_or_create_composite_property_index(
            label,
            &["space_id".to_string(), "external_id".to_string()],
        );
        let equality = catalog.get_or_create_property_index(label, "id");
        let range =
            catalog.get_or_create_property_index_with_kind(label, "created_at", IndexKind::Range);

        assert_ne!(composite, equality);
        assert_ne!(composite, range);
        assert_ne!(equality, range);
    }

    #[test]
    fn imported_identifier_collision_disables_ambiguous_statistics() {
        let mut catalog = Catalog::default();
        let label = catalog.get_or_create_label("Memory");
        let id = catalog.get_or_create_property_index(label, "id");
        catalog.import_composite_property_index(
            id,
            label,
            vec!["space_id".to_string(), "external_id".to_string()],
        );

        assert!(!catalog.supports_index_statistics(id));
    }

    #[test]
    fn index_sample_estimate_is_bounded_and_rejects_stale_churn() {
        let sampled = IndexStatisticsSample {
            index_size: 1_000,
            unique_values: 40,
            sample_size: 100,
            updates_since_sample: 50,
        };
        assert_eq!(sampled.estimated_unique_values(), Some(400));

        let stale = IndexStatisticsSample {
            updates_since_sample: 51,
            ..sampled
        };
        assert!(stale.is_stale());
        assert_eq!(stale.estimated_unique_values(), None);

        let invalid = IndexStatisticsSample {
            index_size: 10,
            unique_values: 11,
            sample_size: 10,
            updates_since_sample: 0,
        };
        assert!(!invalid.is_valid());
        assert_eq!(invalid.estimated_unique_values(), None);
    }

    #[test]
    fn catalog_revisions_distinguish_structural_and_lifecycle_mutations() {
        let mut catalog = Catalog::default();
        assert_eq!(catalog.schema_revision(), 0);
        assert_eq!(catalog.lifecycle_revision(), 0);

        let label = catalog.get_or_create_label("Memory");
        let after_label = catalog.schema_revision();
        assert_ne!(after_label, 0);
        assert_eq!(catalog.lifecycle_revision(), 0);

        // Idempotent get_or_create does not advance revisions.
        assert_eq!(catalog.get_or_create_label("Memory"), label);
        assert_eq!(catalog.schema_revision(), after_label);

        let table = catalog.get_or_create_table(TableKind::Node, "Memory");
        let property = catalog.get_or_create_property(table, "body", PropertyType::String, true);
        let after_schema = catalog.schema_revision();
        assert_ne!(after_schema, after_label);

        // Clone preserves both revisions; lifecycle transition advances only lifecycle_revision.
        let mut cloned = catalog.clone();
        assert_eq!(cloned.schema_revision(), after_schema);
        assert_eq!(cloned.lifecycle_revision(), 0);
        assert!(cloned.set_property_state(property, SchemaObjectState::Backfill));
        assert_eq!(cloned.schema_revision(), after_schema);
        assert_ne!(cloned.lifecycle_revision(), 0);

        // Semantic PartialEq ignores revision stamps.
        let mut independent = Catalog::default();
        independent.get_or_create_label("Memory");
        let t2 = independent.get_or_create_table(TableKind::Node, "Memory");
        independent.get_or_create_property(t2, "body", PropertyType::String, true);
        assert_eq!(catalog, independent);
        assert_ne!(catalog.schema_revision(), independent.schema_revision());
    }

    #[test]
    fn catalog_lookup_bucket_equality_pruning_and_cow_snapshots() {
        let mut catalog = Catalog::default();
        assert!(catalog.is_empty());

        let node_label = catalog.get_or_create_label("User");
        let node_table = catalog.get_or_create_table(TableKind::Node, "User");
        let rel_table = catalog.get_or_create_table(TableKind::Relationship, "KNOWS");
        let prop_a = catalog.get_or_create_property(node_table, "alpha", PropertyType::Int, true);
        let prop_b = catalog.get_or_create_property(node_table, "beta", PropertyType::String, true);
        let rel_prop = catalog.get_or_create_property(rel_table, "w", PropertyType::Int, true);
        let idx_eq = catalog.get_or_create_property_index(node_label, "alpha");
        let idx_vec =
            catalog.get_or_create_property_index_with_kind(node_label, "beta", IndexKind::Range);
        let c_unique = catalog.get_or_create_unique_constraint(node_label, "alpha");

        assert_eq!(catalog.table_id(TableKind::Node, "User"), Some(node_table));
        assert_eq!(
            catalog.table_id(TableKind::Relationship, "KNOWS"),
            Some(rel_table)
        );
        assert_eq!(catalog.table_id(TableKind::Relationship, "User"), None);
        assert_eq!(
            catalog.property_descriptor_id(node_table, "alpha"),
            Some(prop_a)
        );
        assert_eq!(
            catalog.property_descriptor_id(rel_table, "w"),
            Some(rel_prop)
        );
        assert_eq!(catalog.property_descriptor_id(rel_table, "alpha"), None);
        assert_eq!(catalog.property_index_id(node_label, "alpha"), Some(idx_eq));
        assert_eq!(
            catalog.property_index_id_with_kind(node_label, "beta", IndexKind::Range),
            Some(idx_vec)
        );
        assert_eq!(
            catalog.constraint_id(
                ConstraintSubject::Node(node_label),
                "alpha",
                ConstraintKind::NodePropertyUnique
            ),
            Some(c_unique)
        );

        let desc_names: Vec<&str> = catalog
            .table_property_descriptors(node_table)
            .map(|d| d.name.as_str())
            .collect();
        assert_eq!(desc_names, vec!["alpha", "beta"]);

        // Snapshot CoW isolation + empty inner-map pruning on removal.
        let snapshot = catalog.clone();
        assert_eq!(catalog, snapshot);
        assert!(catalog.remove_property_descriptor(rel_prop));
        assert!(
            !catalog.properties_by_key.contains_key(&rel_table),
            "removing the last property of a table must prune its empty inner map"
        );
        assert!(catalog.remove_property_descriptor(prop_b));
        assert_ne!(catalog, snapshot);
        assert_eq!(
            snapshot.property_descriptor_id(rel_table, "w"),
            Some(rel_prop)
        );
        assert_eq!(catalog.property_descriptor_id(rel_table, "w"), None);
        assert!(catalog.remove_table_descriptor(rel_table));
        assert!(catalog.tables_by_key[table_kind_bucket(TableKind::Relationship)].is_empty());
        assert_eq!(
            snapshot.table_id(TableKind::Relationship, "KNOWS"),
            Some(rel_table)
        );

        // Removing remaining properties leaves `properties_by_key` empty and
        // preserves `eq_excluding_indexes_and_constraints` and `indexes_eq`.
        assert!(catalog.remove_property_descriptor(prop_a));
        assert!(catalog.properties_by_key.is_empty());
        assert!(catalog.remove_table_descriptor(node_table));
        assert!(catalog.tables_by_key.iter().all(BTreeMap::is_empty));
        let mut rebuilt = Catalog::default();
        rebuilt.get_or_create_label("User");
        assert_eq!(catalog.tables_by_key, rebuilt.tables_by_key);
        assert_eq!(catalog.properties_by_key, rebuilt.properties_by_key);
        assert!(catalog.indexes_eq(&snapshot));
        assert!(!catalog.is_empty()); // label + index + constraint still live
    }
}
