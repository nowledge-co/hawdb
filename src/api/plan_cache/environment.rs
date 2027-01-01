// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

use super::*;

// Lifecycle and existence constraints affect semantic proofs, while the
// existing statistics identity intentionally ignores lifecycle churn. Track
// this identity only for logical shapes on which proof rewrites can run.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub(super) struct ProofSchemaKey {
    pub(super) public_tables: Vec<hawdb_core::TableId>,
    pub(super) public_properties: Vec<hawdb_core::PropertyId>,
    pub(super) exists: Vec<(hawdb_core::ConstraintSubject, String)>,
}
impl ProofSchemaKey {
    pub(super) fn from_catalog(catalog: &Catalog) -> Self {
        Self {
            public_tables: catalog
                .table_descriptors()
                .filter(|table| table.state == hawdb_core::SchemaObjectState::Public)
                .map(|table| table.id)
                .collect(),
            public_properties: catalog
                .property_descriptors()
                .filter(|property| property.state == hawdb_core::SchemaObjectState::Public)
                .map(|property| property.id)
                .collect(),
            exists: catalog
                .node_property_exists_constraints()
                .map(|constraint| (constraint.subject, constraint.property.clone()))
                .collect(),
        }
    }
}

#[derive(Debug)]
pub(super) struct OptimizerEnvironmentData {
    pub(super) schema: Arc<OptimizerSchemaKey>,
    pub(super) proof_schema: Option<Arc<ProofSchemaKey>>,
    // Query-local point estimates do not depend on published advanced statistics.
    pub(super) statistics_generation: Option<u64>,
    pub(super) ordered_range_indexes: Arc<Vec<(String, String)>>,
    // None is an unrelated query; Some(empty) still tracks capability gains.
    pub(super) ordered_composite_indexes: Option<Arc<Vec<OrderedCompositeCapability>>>,
    pub(super) node_index_size_classes: Arc<Vec<(LabelId, bool)>>,
    // Deterministic hash of the six semantic fields above for O(1) PlanCache lookup.
    pub(super) precomputed_hash: u64,
    // Optional process-local fast-path stamps; excluded from semantic equality/ordering/hash.
    pub(super) schema_revision: Option<u64>,
    pub(super) lifecycle_revision: Option<u64>,
    pub(super) capability_stamp: Option<u64>,
}

#[derive(Debug, Clone, Copy, Default)]
pub(super) struct OptimizerEnvironmentStamps {
    pub(super) schema_revision: Option<u64>,
    pub(super) lifecycle_revision: Option<u64>,
    pub(super) capability_stamp: Option<u64>,
}

impl OptimizerEnvironmentData {
    pub(super) fn new(
        schema: Arc<OptimizerSchemaKey>,
        proof_schema: Option<Arc<ProofSchemaKey>>,
        statistics_generation: Option<u64>,
        ordered_range_indexes: Arc<Vec<(String, String)>>,
        ordered_composite_indexes: Option<Arc<Vec<OrderedCompositeCapability>>>,
        node_index_size_classes: Arc<Vec<(LabelId, bool)>>,
        stamps: OptimizerEnvironmentStamps,
    ) -> Self {
        let mut hasher = DefaultHasher::new();
        schema.hash(&mut hasher);
        proof_schema.hash(&mut hasher);
        statistics_generation.hash(&mut hasher);
        ordered_range_indexes.hash(&mut hasher);
        ordered_composite_indexes.hash(&mut hasher);
        node_index_size_classes.hash(&mut hasher);
        let precomputed_hash = hasher.finish();
        Self {
            schema,
            proof_schema,
            statistics_generation,
            ordered_range_indexes,
            ordered_composite_indexes,
            node_index_size_classes,
            precomputed_hash,
            schema_revision: stamps.schema_revision,
            lifecycle_revision: stamps.lifecycle_revision,
            capability_stamp: stamps.capability_stamp,
        }
    }
}

impl PartialEq for OptimizerEnvironmentData {
    fn eq(&self, other: &Self) -> bool {
        self.precomputed_hash == other.precomputed_hash
            && self.statistics_generation == other.statistics_generation
            && (Arc::ptr_eq(&self.schema, &other.schema) || self.schema == other.schema)
            && self.proof_schema == other.proof_schema
            && (Arc::ptr_eq(&self.ordered_range_indexes, &other.ordered_range_indexes)
                || self.ordered_range_indexes == other.ordered_range_indexes)
            && self.ordered_composite_indexes == other.ordered_composite_indexes
            && (Arc::ptr_eq(
                &self.node_index_size_classes,
                &other.node_index_size_classes,
            ) || self.node_index_size_classes == other.node_index_size_classes)
    }
}

impl Eq for OptimizerEnvironmentData {}

impl PartialOrd for OptimizerEnvironmentData {
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for OptimizerEnvironmentData {
    fn cmp(&self, other: &Self) -> std::cmp::Ordering {
        self.schema
            .cmp(&other.schema)
            .then_with(|| self.proof_schema.cmp(&other.proof_schema))
            .then_with(|| self.statistics_generation.cmp(&other.statistics_generation))
            .then_with(|| self.ordered_range_indexes.cmp(&other.ordered_range_indexes))
            .then_with(|| {
                self.ordered_composite_indexes
                    .cmp(&other.ordered_composite_indexes)
            })
            .then_with(|| {
                self.node_index_size_classes
                    .cmp(&other.node_index_size_classes)
            })
    }
}

/// Shared, cheaply cloneable optimizer environment identity.
#[derive(Debug, Clone)]
pub(in crate::api) struct OptimizerEnvironmentKey(pub(super) Arc<OptimizerEnvironmentData>);

impl PartialEq for OptimizerEnvironmentKey {
    fn eq(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.0, &other.0) || *self.0 == *other.0
    }
}

impl Eq for OptimizerEnvironmentKey {}

impl PartialOrd for OptimizerEnvironmentKey {
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for OptimizerEnvironmentKey {
    fn cmp(&self, other: &Self) -> std::cmp::Ordering {
        if Arc::ptr_eq(&self.0, &other.0) {
            std::cmp::Ordering::Equal
        } else {
            self.0.cmp(&other.0)
        }
    }
}

impl Hash for OptimizerEnvironmentKey {
    fn hash<H: Hasher>(&self, state: &mut H) {
        state.write_u64(self.0.precomputed_hash);
    }
}

pub(super) fn indexed_node_labels(catalog: &Catalog) -> Arc<[LabelId]> {
    let mut labels = catalog
        .property_indexes()
        .filter(|index| matches!(index.kind, IndexKind::Equality | IndexKind::Range))
        .map(|index| index.label_id)
        .chain(
            catalog
                .composite_property_indexes()
                .map(|index| index.label_id),
        )
        .collect::<Vec<_>>();
    labels.sort_unstable();
    labels.dedup();
    Arc::from(labels)
}

#[cfg(test)]
pub(super) fn node_index_size_classes<R: hawdb_storage::graph_engine::GraphReadEngine>(
    catalog: &Catalog,
    store: &R,
) -> Vec<(LabelId, bool)> {
    let labels = indexed_node_labels(catalog);
    node_index_size_classes_for_labels(&labels, store)
}

pub(super) fn node_index_size_classes_for_labels<
    R: hawdb_storage::graph_engine::GraphReadEngine,
>(
    labels: &[LabelId],
    store: &R,
) -> Vec<(LabelId, bool)> {
    if labels.is_empty() {
        return Vec::new();
    }
    labels
        .iter()
        .copied()
        .map(|label| {
            let count = store.label_node_count(label);
            (label, count > NODE_INDEX_SMALL_LABEL_SCAN_THRESHOLD)
        })
        .collect()
}

pub(super) fn size_classes_match_store<R: hawdb_storage::graph_engine::GraphReadEngine>(
    size_classes: &[(LabelId, bool)],
    store: &R,
) -> bool {
    size_classes.iter().all(|&(label, is_large)| {
        (store.label_node_count(label) > NODE_INDEX_SMALL_LABEL_SCAN_THRESHOLD) == is_large
    })
}

pub(super) type OrderedRangeIndexes = Arc<Vec<(String, String)>>;
pub(super) type OrderedCompositeCapability = (String, Vec<(String, PropertyType)>);
pub(super) type OrderedCompositeIndexes = Arc<Vec<OrderedCompositeCapability>>;

pub(super) fn ordered_composite_indexes<R: hawdb_storage::graph_engine::GraphReadEngine>(
    catalog: &Catalog,
    store: &R,
) -> Vec<OrderedCompositeCapability> {
    catalog
        .composite_property_indexes()
        .filter_map(|index| {
            if index.properties.len() < 3
                || !store.supports_ordered_node_composite(index.label_id, &index.properties)
            {
                return None;
            }
            let label = catalog.label_name(index.label_id)?;
            let table_id = catalog.table_id(TableKind::Node, label)?;
            let table = catalog.table_descriptor(table_id)?;
            if table.state != hawdb_core::SchemaObjectState::Public
                || catalog
                    .unique_constraint_id(index.label_id, index.properties.last()?)
                    .is_none()
            {
                return None;
            }
            let suffix_start = index.properties.len() - 2;
            let columns = index
                .properties
                .iter()
                .enumerate()
                .map(|(position, property)| {
                    let descriptor = catalog
                        .property_descriptor_id(table_id, property)
                        .and_then(|id| catalog.property_descriptor(id));
                    let active = descriptor.filter(|descriptor| {
                        descriptor.state == hawdb_core::SchemaObjectState::Public
                    });
                    if position >= suffix_start {
                        let descriptor = active?;
                        if descriptor.nullable
                            || !matches!(
                                descriptor.value_type,
                                PropertyType::Int | PropertyType::String
                            )
                        {
                            return None;
                        }
                        Some((property.clone(), descriptor.value_type))
                    } else {
                        // Equality supplies prefix presence. Keep declared types for
                        // the initial conservative numeric-prefix opt-in.
                        Some((
                            property.clone(),
                            active.map_or(PropertyType::Any, |descriptor| descriptor.value_type),
                        ))
                    }
                })
                .collect::<Option<Vec<_>>>()?;
            Some((label.to_owned(), columns))
        })
        .collect()
}

pub(super) fn ordered_range_indexes<R: hawdb_storage::graph_engine::GraphReadEngine>(
    catalog: &Catalog,
    store: &R,
) -> Vec<(String, String)> {
    catalog
        .property_indexes()
        .filter_map(|index| {
            (index.kind == IndexKind::Range
                && store.supports_ordered_node_range(index.label_id, &index.property))
            .then(|| {
                catalog
                    .label_name(index.label_id)
                    .map(|label| (label.to_string(), index.property.clone()))
            })
            .flatten()
        })
        .collect()
}

#[derive(Debug, Clone)]
pub(super) struct CachedOptimizerCatalog {
    pub(super) environment: OptimizerEnvironmentKey,
    pub(super) catalog: Arc<OptimizerCatalog>,
}

/// Identity of a published advanced-statistics snapshot.
///
/// Live basic counts may change while this identity remains stable. Those changes
/// rebuild the optimizer catalog without invalidating otherwise reusable plans.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct StatisticsPublicationKey {
    pub(super) computed_at_commit_epoch: u64,
    pub(super) advanced_statistics_complete: bool,
}

impl From<&GraphStatistics> for StatisticsPublicationKey {
    fn from(statistics: &GraphStatistics) -> Self {
        Self {
            computed_at_commit_epoch: statistics.computed_at_commit_epoch,
            advanced_statistics_complete: statistics.advanced_statistics_complete,
        }
    }
}

#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub(super) struct StatisticsCacheRefresh {
    pub(super) snapshot_refreshed: bool,
    pub(super) publication_changed: bool,
}

#[derive(Debug, Clone)]
pub(super) struct CachedSchemaSnapshot {
    pub(super) schema_revision: u64,
    pub(super) schema: Arc<OptimizerSchemaKey>,
    pub(super) indexed_labels: Arc<[LabelId]>,
}

#[derive(Debug, Clone)]
pub(super) struct CachedProofSnapshot {
    pub(super) schema_revision: u64,
    pub(super) lifecycle_revision: u64,
    pub(super) proof_schema: Arc<ProofSchemaKey>,
}

#[derive(Debug, Clone)]
pub(super) struct CachedOrderedCapabilities {
    pub(super) schema_revision: u64,
    pub(super) lifecycle_revision: u64,
    pub(super) capability_stamp: u64,
    pub(super) ordered_range_indexes: Arc<Vec<(String, String)>>,
    pub(super) ordered_composite_indexes: Arc<Vec<OrderedCompositeCapability>>,
}

#[derive(Debug, Clone)]
pub(super) struct CachedEnvironmentEntry {
    pub(super) schema_revision: u64,
    pub(super) lifecycle_revision: u64,
    pub(super) capability_stamp: u64,
    pub(super) statistics_generation: Option<u64>,
    pub(super) environment: OptimizerEnvironmentKey,
}

const MAX_QUERY_IDENTITY_CACHE_BYTES: usize = 2 * 1024 * 1024;
pub(super) const MAX_QUERY_IDENTITY_ENTRY_BYTES: usize = 64 * 1024;

#[derive(Debug, Clone)]
pub(super) struct CachedQueryIdentity {
    identity: hawdb_query::QueryIdentity,
    plan_cache_key: Arc<str>,
}

#[derive(Debug, Clone)]
pub(super) struct QueryIdentityCache {
    max_entries: Option<usize>,
    pub(super) entries: LfuCache<String, CachedQueryIdentity>,
}

impl QueryIdentityCache {
    fn new(max_entries: Option<usize>) -> Self {
        Self {
            max_entries,
            entries: LfuCache::with_byte_limits(
                max_entries,
                Some(MAX_QUERY_IDENTITY_CACHE_BYTES),
                Some(MAX_QUERY_IDENTITY_ENTRY_BYTES),
            ),
        }
    }

    fn heap_charge(key: &String, entry: &CachedQueryIdentity) -> Option<usize> {
        let arc_headers = 4usize.checked_mul(2 * std::mem::size_of::<usize>())?;
        key.capacity()
            .checked_add(entry.identity.normalized_query().len())?
            .checked_add(entry.identity.query_digest().len())?
            .checked_add(entry.identity.query_text_hash().len())?
            .checked_add(entry.plan_cache_key.len())?
            .checked_add(arc_headers)
    }
}

#[derive(Debug, Clone, Default)]
pub(in crate::api) struct OptimizerPlanningCache {
    pub(super) query_identities: Option<QueryIdentityCache>,
    pub(super) parameter_bindings: Option<ParameterBindingCache>,
    pub(super) statistics: Option<Arc<GraphStatistics>>,
    pub(super) statistics_schema: Option<Arc<OptimizerSchemaKey>>,
    pub(super) statistics_schema_revision: Option<u64>,
    pub(super) statistics_source_graph_commit_epoch: Option<u64>,
    pub(super) statistics_publication: Option<StatisticsPublicationKey>,
    pub(super) statistics_generation: u64,
    pub(super) catalog: Option<CachedOptimizerCatalog>,
    pub(super) cached_schema: Option<CachedSchemaSnapshot>,
    pub(super) cached_proof: Option<CachedProofSnapshot>,
    pub(super) cached_ordered_capabilities: Option<CachedOrderedCapabilities>,
    pub(super) cached_environments: [Option<CachedEnvironmentEntry>; 4],
}

pub(super) struct OptimizerCatalogAccess {
    pub(super) environment: OptimizerEnvironmentKey,
    pub(super) catalog: Arc<OptimizerCatalog>,
    pub(super) decisions: Vec<String>,
}

impl OptimizerEnvironmentKey {
    pub(super) fn ordered_range_indexes(&self) -> &[(String, String)] {
        self.0.ordered_range_indexes.as_slice()
    }

    pub(super) fn has_ordered_composite_indexes(&self) -> bool {
        self.0
            .ordered_composite_indexes
            .as_ref()
            .is_some_and(|proofs| !proofs.is_empty())
    }

    pub(super) fn ordered_composite_proofs(
        &self,
    ) -> impl Iterator<Item = OrderedCompositeCapability> + '_ {
        self.0
            .ordered_composite_indexes
            .iter()
            .flat_map(|proofs| proofs.iter())
            .cloned()
    }

    /// A prepared query may reuse a physical plan across data and statistics
    /// generations because those affect cost only. Schema and runtime ordering
    /// capabilities affect legality and therefore require re-planning.
    pub(in crate::api) fn is_execution_compatible<
        R: hawdb_storage::graph_engine::GraphReadEngine,
    >(
        &self,
        catalog: &Catalog,
        store: &R,
    ) -> bool {
        let data = &self.0;
        let schema_matches = data.schema_revision == Some(catalog.schema_revision());
        let lifecycle_matches = data.lifecycle_revision == Some(catalog.lifecycle_revision());
        let capability_matches = data.capability_stamp.is_some()
            && data.capability_stamp == store.ordered_index_capability_stamp();
        if schema_matches
            && capability_matches
            && (lifecycle_matches
                || (data.proof_schema.is_none() && data.ordered_composite_indexes.is_none()))
        {
            return true;
        }
        *data.schema == OptimizerSchemaKey::from_catalog(catalog)
            && data
                .proof_schema
                .as_ref()
                .is_none_or(|proof| proof.as_ref() == &ProofSchemaKey::from_catalog(catalog))
            && *data.ordered_range_indexes == ordered_range_indexes(catalog, store)
            && data
                .ordered_composite_indexes
                .as_ref()
                .is_none_or(|proofs| proofs.as_ref() == &ordered_composite_indexes(catalog, store))
    }
}

impl OptimizerPlanningCache {
    pub(in crate::api) fn invalidate(&mut self) {
        self.query_identities = None;
        self.parameter_bindings = None;
        self.cached_schema = None;
        self.cached_proof = None;
        self.cached_ordered_capabilities = None;
        self.invalidate_statistics();
    }

    // Identity and logical binding depend only on query text and parameters.
    // Schema, proof and ordered capability snapshots validate their own stamps.
    pub(in crate::api) fn invalidate_statistics(&mut self) {
        self.statistics = None;
        self.statistics_schema = None;
        self.statistics_schema_revision = None;
        self.statistics_source_graph_commit_epoch = None;
        self.statistics_publication = None;
        // In-flight snapshots can still publish plans after invalidation. Keep
        // generations monotonic so a refreshed environment cannot reuse their key.
        self.catalog = None;
        self.cached_environments = [None, None, None, None];
    }

    pub(super) fn query_identity_and_plan_cache_key(
        shared: &SharedState<Self>,
        cypher_text: &str,
        max_entries: Option<usize>,
    ) -> (hawdb_query::QueryIdentity, Arc<str>) {
        if max_entries == Some(0) {
            let (identity, plan_cache_key) =
                hawdb_query::QueryIdentity::new_with_plan_cache_key("cypher", cypher_text);
            return (identity, Arc::from(plan_cache_key));
        }
        let cached = shared
            .borrow_mut()
            .query_identity_cache(max_entries)
            .entries
            .get(cypher_text);
        if let Some(cached) = cached {
            return (cached.identity, cached.plan_cache_key);
        }
        // Normalize and hash outside the shared planning-cache borrow.
        let (identity, plan_cache_key) =
            hawdb_query::QueryIdentity::new_with_plan_cache_key("cypher", cypher_text);
        let plan_cache_key: Arc<str> = Arc::from(plan_cache_key);
        // Reject oversized queries before allocating an owned cache key.
        if cypher_text.len() <= MAX_QUERY_IDENTITY_ENTRY_BYTES {
            let key = cypher_text.to_owned();
            let entry = CachedQueryIdentity {
                identity: identity.clone(),
                plan_cache_key: Arc::clone(&plan_cache_key),
            };
            if let Some(charge) = QueryIdentityCache::heap_charge(&key, &entry) {
                shared
                    .borrow_mut()
                    .query_identity_cache(max_entries)
                    .entries
                    .insert_weighted(key, entry, charge);
            }
        }
        (identity, plan_cache_key)
    }

    fn query_identity_cache(&mut self, max_entries: Option<usize>) -> &mut QueryIdentityCache {
        if self
            .query_identities
            .as_ref()
            .is_none_or(|cache| cache.max_entries != max_entries)
        {
            self.query_identities = Some(QueryIdentityCache::new(max_entries));
        }
        self.query_identities
            .as_mut()
            .expect("query identity cache initialized above")
    }

    pub(super) fn parameterized(
        shared: &SharedState<Self>,
        normalized_query: &str,
        statement: &cypher::Statement,
        parameters: &BTreeMap<String, Value>,
        max_entries: Option<usize>,
        max_bytes: usize,
    ) -> Result<(ParameterizedLogicalPlan, bool)> {
        let config = ParameterBindingCacheConfig {
            max_entries,
            max_bytes,
        };
        let fingerprint = ParameterBindingCache::fingerprint(parameters);
        let cached = shared
            .borrow_mut()
            .parameter_binding_cache(config)
            .lookup_borrowed(normalized_query, fingerprint);
        // Template validation and planning stay outside the shared lock.
        if let Some(template) = cached
            && let Some(plan) = template.reuse(parameters)
        {
            return Ok((plan, true));
        }
        let plan = parameterize_logical_plan(statement, parameters)?;
        let key = (normalized_query.to_owned(), fingerprint);
        if let Some(candidate) = ParameterBindingCache::prepare_admission(key, &plan, parameters) {
            shared
                .borrow_mut()
                .parameter_binding_cache(config)
                .admit(candidate);
        }
        Ok((plan, false))
    }

    pub(super) fn parameter_binding_cache(
        &mut self,
        config: ParameterBindingCacheConfig,
    ) -> &mut ParameterBindingCache {
        if self
            .parameter_bindings
            .as_ref()
            .is_none_or(|cache| cache.config() != config)
        {
            self.parameter_bindings = Some(ParameterBindingCache::new(config));
        }
        self.parameter_bindings
            .as_mut()
            .expect("binding cache initialized above")
    }

    pub(super) fn cached_schema_for(
        &mut self,
        catalog: &Catalog,
    ) -> (Arc<OptimizerSchemaKey>, Arc<[LabelId]>) {
        let schema_revision = catalog.schema_revision();
        if let Some(cached) = &self.cached_schema
            && cached.schema_revision == schema_revision
        {
            return (
                Arc::clone(&cached.schema),
                Arc::clone(&cached.indexed_labels),
            );
        }
        let schema = Arc::new(OptimizerSchemaKey::from_catalog(catalog));
        let indexed_labels = indexed_node_labels(catalog);
        self.cached_schema = Some(CachedSchemaSnapshot {
            schema_revision,
            schema: Arc::clone(&schema),
            indexed_labels: Arc::clone(&indexed_labels),
        });
        (schema, indexed_labels)
    }

    pub(super) fn cached_proof_for(&mut self, catalog: &Catalog) -> Arc<ProofSchemaKey> {
        let schema_revision = catalog.schema_revision();
        let lifecycle_revision = catalog.lifecycle_revision();
        if let Some(cached) = &self.cached_proof
            && cached.schema_revision == schema_revision
            && cached.lifecycle_revision == lifecycle_revision
        {
            return Arc::clone(&cached.proof_schema);
        }
        let proof_schema = Arc::new(ProofSchemaKey::from_catalog(catalog));
        self.cached_proof = Some(CachedProofSnapshot {
            schema_revision,
            lifecycle_revision,
            proof_schema: Arc::clone(&proof_schema),
        });
        proof_schema
    }

    pub(super) fn cached_ordered_capabilities_for<
        R: hawdb_storage::graph_engine::GraphReadEngine,
    >(
        &mut self,
        catalog: &Catalog,
        store: &R,
        tracks_properties: bool,
    ) -> (OrderedRangeIndexes, Option<OrderedCompositeIndexes>) {
        let schema_revision = catalog.schema_revision();
        let lifecycle_revision = catalog.lifecycle_revision();
        if let Some(capability_stamp) = store.ordered_index_capability_stamp() {
            if let Some(cached) = &self.cached_ordered_capabilities
                && cached.schema_revision == schema_revision
                && cached.lifecycle_revision == lifecycle_revision
                && cached.capability_stamp == capability_stamp
            {
                return (
                    Arc::clone(&cached.ordered_range_indexes),
                    tracks_properties.then(|| Arc::clone(&cached.ordered_composite_indexes)),
                );
            }
            let range = Arc::new(ordered_range_indexes(catalog, store));
            let composite = Arc::new(ordered_composite_indexes(catalog, store));
            self.cached_ordered_capabilities = Some(CachedOrderedCapabilities {
                schema_revision,
                lifecycle_revision,
                capability_stamp,
                ordered_range_indexes: Arc::clone(&range),
                ordered_composite_indexes: Arc::clone(&composite),
            });
            return (range, tracks_properties.then_some(composite));
        }
        (
            Arc::new(ordered_range_indexes(catalog, store)),
            tracks_properties.then(|| Arc::new(ordered_composite_indexes(catalog, store))),
        )
    }

    pub(super) fn build_environment<R: hawdb_storage::graph_engine::GraphReadEngine>(
        &mut self,
        catalog: &Catalog,
        store: &R,
        skip_advanced_statistics: bool,
        tracks_properties: bool,
    ) -> OptimizerEnvironmentKey {
        let schema_revision = catalog.schema_revision();
        let lifecycle_revision = catalog.lifecycle_revision();
        let capability_stamp = store.ordered_index_capability_stamp();
        let statistics_generation =
            (!skip_advanced_statistics).then_some(self.statistics_generation);
        let slot = usize::from(skip_advanced_statistics) * 2 + usize::from(tracks_properties);
        if let Some(stamp) = capability_stamp
            && let Some(entry) = &self.cached_environments[slot]
            && entry.schema_revision == schema_revision
            && entry.lifecycle_revision == lifecycle_revision
            && entry.capability_stamp == stamp
            && entry.statistics_generation == statistics_generation
            && size_classes_match_store(&entry.environment.0.node_index_size_classes, store)
        {
            return entry.environment.clone();
        }
        let (schema, indexed_labels) = self.cached_schema_for(catalog);
        let proof_schema = tracks_properties.then(|| self.cached_proof_for(catalog));
        let (ordered_range_indexes, ordered_composite_indexes) =
            self.cached_ordered_capabilities_for(catalog, store, tracks_properties);
        let node_index_size_classes =
            Arc::new(node_index_size_classes_for_labels(&indexed_labels, store));
        let environment = OptimizerEnvironmentKey(Arc::new(OptimizerEnvironmentData::new(
            schema,
            proof_schema,
            statistics_generation,
            ordered_range_indexes,
            ordered_composite_indexes,
            node_index_size_classes,
            OptimizerEnvironmentStamps {
                schema_revision: Some(schema_revision),
                lifecycle_revision: Some(lifecycle_revision),
                capability_stamp,
            },
        )));
        if let Some(stamp) = capability_stamp {
            self.cached_environments[slot] = Some(CachedEnvironmentEntry {
                schema_revision,
                lifecycle_revision,
                capability_stamp: stamp,
                statistics_generation,
                environment: environment.clone(),
            });
        }
        environment
    }

    pub(super) fn environment_without_size_classes<
        R: hawdb_storage::graph_engine::GraphReadEngine,
    >(
        &mut self,
        catalog: &Catalog,
        store: &R,
    ) -> OptimizerEnvironmentKey {
        let (schema, _) = self.cached_schema_for(catalog);
        let (ordered_range_indexes, _) =
            self.cached_ordered_capabilities_for(catalog, store, false);
        OptimizerEnvironmentKey(Arc::new(OptimizerEnvironmentData::new(
            schema,
            None,
            Some(self.statistics_generation),
            ordered_range_indexes,
            None,
            Arc::new(Vec::new()),
            OptimizerEnvironmentStamps {
                schema_revision: Some(catalog.schema_revision()),
                lifecycle_revision: Some(catalog.lifecycle_revision()),
                capability_stamp: store.ordered_index_capability_stamp(),
            },
        )))
    }

    pub(super) fn environment_hint<R: hawdb_storage::graph_engine::GraphReadEngine>(
        &mut self,
        catalog: &Catalog,
        store: &R,
        skip_advanced_statistics: bool,
        tracks_properties: bool,
    ) -> OptimizerEnvironmentKey {
        // A cache lookup must retain the last published statistics generation:
        // ordinary data commits do not make a physical plan illegal. A cache
        // miss refreshes the snapshot before choosing a new plan instead.
        // Maintained index-size classes prevent a tiny-label scan from staying
        // cached across the existing scan/index cost boundary. Point plans use
        // snapshot-local candidate counts instead of advanced statistics, so a
        // diagnostic publication must not invalidate their warmed variants.
        // Fixed-cost graph-algorithm leaves also need no advanced statistics.
        if !skip_advanced_statistics {
            self.ensure_statistics(catalog, store, false, None);
        }
        self.build_environment(catalog, store, skip_advanced_statistics, tracks_properties)
    }

    pub(super) fn ensure_statistics<R: hawdb_storage::graph_engine::GraphReadEngine>(
        &mut self,
        catalog: &Catalog,
        store: &R,
        refresh_for_data_change: bool,
        max_commit_lag: Option<u64>,
    ) -> StatisticsCacheRefresh {
        let schema_revision = catalog.schema_revision();
        if !refresh_for_data_change
            && self.statistics.is_some()
            && self.statistics_schema_revision == Some(schema_revision)
        {
            return StatisticsCacheRefresh::default();
        }
        let schema = if self.statistics_schema_revision == Some(schema_revision) {
            self.statistics_schema.clone()
        } else {
            Some(self.cached_schema_for(catalog).0)
        };
        let schema_changed = match (&self.statistics_schema, &schema) {
            (Some(current), Some(candidate)) => {
                !Arc::ptr_eq(current, candidate) && current.as_ref() != candidate.as_ref()
            }
            _ => true,
        };
        let source_graph_commit_epoch = store.commit_epoch();
        let statistics_epoch = self.statistics_source_graph_commit_epoch;
        let commit_lag = source_graph_commit_epoch.saturating_sub(statistics_epoch.unwrap_or(0));
        // A backwards move means this call plans against an older retained
        // snapshot than the cached statistics were computed from (the planning
        // cache is shared across snapshots). Refresh regardless of the lag so
        // the snapshot sees statistics computed from its own graph state —
        // saturating_sub alone would report zero lag and skip the refresh.
        let epoch_regressed =
            statistics_epoch.is_some_and(|epoch| source_graph_commit_epoch < epoch);
        let refresh_statistics = self.statistics.is_none()
            || schema_changed
            || (refresh_for_data_change
                && (epoch_regressed || commit_lag > max_commit_lag.unwrap_or(0)));
        if !refresh_statistics {
            self.statistics_schema_revision = Some(schema_revision);
            return StatisticsCacheRefresh::default();
        }

        let schema = schema.unwrap_or_else(|| self.cached_schema_for(catalog).0);
        let statistics = Arc::new(store.statistics(catalog));
        let publication = StatisticsPublicationKey::from(statistics.as_ref());
        let publication_changed = self.statistics_publication != Some(publication);
        self.statistics = Some(statistics);
        self.statistics_schema = Some(schema);
        self.statistics_schema_revision = Some(schema_revision);
        self.statistics_source_graph_commit_epoch = Some(source_graph_commit_epoch);
        self.statistics_publication = Some(publication);
        if publication_changed {
            self.statistics_generation = self.statistics_generation.saturating_add(1);
        }
        self.catalog = None;
        StatisticsCacheRefresh {
            snapshot_refreshed: true,
            publication_changed,
        }
    }

    pub(super) fn optimizer_catalog<R: hawdb_storage::graph_engine::GraphReadEngine>(
        &mut self,
        catalog: &Catalog,
        store: &R,
        statistics_commit_lag: Option<u64>,
        tracks_properties: bool,
    ) -> OptimizerCatalogAccess {
        let mut decisions = Vec::new();
        // This path is reached only after the physical-plan cache missed or
        // was intentionally bypassed, so cost-based planning must observe the
        // latest committed graph statistics, bounded by the configured lag.
        let refresh = self.ensure_statistics(catalog, store, true, statistics_commit_lag);
        if refresh.snapshot_refreshed {
            let statistics = self
                .statistics
                .as_ref()
                .expect("statistics exist after refresh")
                .clone();
            decisions.push(format!(
                "optimizer statistics cache refresh: statistics_epoch={} statistics_generation={} graph_commit_epoch={} publication_changed={}",
                statistics.computed_at_commit_epoch,
                self.statistics_generation,
                store.commit_epoch(),
                refresh.publication_changed
            ));
        } else if let Some(statistics) = &self.statistics {
            decisions.push(format!(
                "optimizer statistics cache hit: statistics_epoch={} statistics_generation={} graph_commit_epoch={}",
                statistics.computed_at_commit_epoch,
                self.statistics_generation,
                store.commit_epoch()
            ));
        }

        let statistics = self
            .statistics
            .as_ref()
            .expect("optimizer statistics exist after refresh check")
            .clone();
        let freshness = statistics.advanced_statistics_freshness(store.commit_epoch());
        decisions.push(format!(
            "optimizer advanced statistics freshness: status={} statistics_epoch={} graph_commit_epoch={} commit_lag={} usable={}",
            freshness.as_str(),
            statistics.computed_at_commit_epoch,
            store.commit_epoch(),
            statistics.advanced_statistics_commit_lag(store.commit_epoch()),
            statistics.advanced_statistics_complete
        ));
        let environment = self.build_environment(catalog, store, false, tracks_properties);
        // The catalog depends on runtime capabilities as well as schema and
        // published statistics, all captured by `environment` (statistics_generation
        // bumps whenever the published snapshot changes). Comparing against
        // the live commit epoch would miss on every unrelated commit even
        // though the inputs are unchanged.
        if let Some(cached) = &self.catalog
            && cached.environment == environment
        {
            decisions.push(format!(
                "optimizer catalog cache hit: statistics_epoch={} statistics_generation={} graph_commit_epoch={}",
                statistics.computed_at_commit_epoch,
                self.statistics_generation,
                store.commit_epoch()
            ));
            return OptimizerCatalogAccess {
                environment,
                catalog: cached.catalog.clone(),
                decisions,
            };
        }

        let optimized = Arc::new(
            optimizer_catalog_from_graph_statistics(catalog, &statistics)
                .with_ordered_range_indexes(environment.ordered_range_indexes().to_vec())
                .with_ordered_composite_indexes(environment.ordered_composite_proofs()),
        );
        decisions.push(format!(
            "optimizer catalog cache refresh: statistics_epoch={} statistics_generation={} graph_commit_epoch={}",
            statistics.computed_at_commit_epoch,
            self.statistics_generation,
            store.commit_epoch()
        ));
        self.catalog = Some(CachedOptimizerCatalog {
            environment: environment.clone(),
            catalog: optimized.clone(),
        });
        OptimizerCatalogAccess {
            environment,
            catalog: optimized,
            decisions,
        }
    }
}

// Retained query ownership: ProofSchemaKey.
hawdb_core::impl_retained_heap_for_struct!(ProofSchemaKey {
    public_tables,
    public_properties,
    exists
});

hawdb_core::impl_retained_heap_for_struct!(OptimizerEnvironmentData {
    schema,
    proof_schema,
    statistics_generation,
    ordered_range_indexes,
    ordered_composite_indexes,
    node_index_size_classes,
    precomputed_hash,
    schema_revision,
    lifecycle_revision,
    capability_stamp
});

impl hawdb_core::RetainedHeapBytes for OptimizerEnvironmentKey {
    fn retained_heap_bytes(&self) -> Option<usize> {
        self.0.retained_heap_bytes()
    }
}
