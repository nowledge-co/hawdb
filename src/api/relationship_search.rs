// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

//! Relationship-to-search document mapping and dual-endpoint canonical ACL recheck.

use super::{restrictive_query_limit, DatabaseReadTransaction, QueryAccessControlContext};
use crate::error::{HawDBError, ReadBudgetResource, Result};
use crate::schema::RelTypeId;
use crate::search::{SearchDocument, SearchHit};
use crate::store::{RelId, RelRecord};
use crate::value::Value;
use std::collections::{BTreeMap, BTreeSet};

const RELATIONSHIP_DOCUMENT_PREFIX: &str = "relationship:";
const RELATIONSHIP_ENTITY_CLASS: &str = "relationship";
const MAX_REBIND_RESOLVED_BYTES: usize = 64 * 1024 * 1024;

/// Parses `"relationship:<rel_type>:<external_id>"`.
///
/// Both segments must be non-empty, non-whitespace-only, and free of control
/// characters. `rel_type` cannot contain `:`; `external_id` may contain `:`.
pub fn parse_relationship_document_id(document_id: &str) -> Option<(&str, &str)> {
    let rest = document_id.strip_prefix(RELATIONSHIP_DOCUMENT_PREFIX)?;
    let (rel_type, external_id) = rest.split_once(':')?;
    if rel_type.trim().is_empty()
        || rel_type.chars().any(char::is_control)
        || external_id.trim().is_empty()
        || external_id.chars().any(char::is_control)
    {
        return None;
    }
    Some((rel_type, external_id))
}

fn scalar_or_temporal_string(value: &Value) -> Option<String> {
    match value {
        Value::Null | Value::List(_) | Value::Map(_) | Value::Vector(_) | Value::Binary(_) => None,
        Value::Bool(v) => Some(v.to_string()),
        Value::Int(v) => Some(v.to_string()),
        Value::Decimal(v) => Some(v.to_string()),
        Value::Float(v) => Some(v.to_string()),
        Value::String(v) => Some(v.clone()),
        Value::Uuid(v) => Some(v.to_string()),
        Value::Date(_)
        | Value::LocalTime(_)
        | Value::LocalDateTime(_)
        | Value::DateTime(_)
        | Value::Duration(_) => Some(value.to_string()),
    }
}

fn value_payload_bytes(value: &Value) -> usize {
    match value {
        Value::Null => 0,
        Value::Bool(_) => 1,
        Value::Int(_) | Value::Float(_) => 8,
        Value::Decimal(_) | Value::Uuid(_) => 16,
        Value::String(v) => v.len(),
        Value::Binary(v) => v.len(),
        Value::Vector(v) => {
            (v.dimension().get() as usize).saturating_mul(std::mem::size_of::<f32>())
        }
        Value::Date(_)
        | Value::LocalTime(_)
        | Value::LocalDateTime(_)
        | Value::DateTime(_)
        | Value::Duration(_) => value.to_string().len(),
        Value::List(values) => values
            .iter()
            .fold(0usize, |acc, v| acc.saturating_add(value_payload_bytes(v))),
        Value::Map(values) => values.iter().fold(0usize, |acc, (k, v)| {
            acc.saturating_add(k.len())
                .saturating_add(value_payload_bytes(v))
        }),
    }
}

/// Canonical endpoint external identifiers attached to a relationship document.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct RelationshipEndpoints<'a> {
    pub source_external_id: Option<&'a str>,
    pub target_external_id: Option<&'a str>,
}

/// Builds a [`SearchDocument`] for a canonical relationship.
///
/// Fails closed when neither `properties["id"]` nor `stable_id` yields a
/// non-empty scalar/temporal external identifier (never falls back to
/// ephemeral physical [`RelId`]). Changefeed capture and
/// [`DatabaseReadTransaction::rebind_relationship_search_hits`] resolve
/// relationships by `properties["id"]` and fall back to persisted
/// `StoreStableIdMapping` relationship `stable_id`s; documents keyed solely by
/// an unpersisted host-only `stable_id` still require host-side reverse
/// mapping for incremental deletes and rebind.
pub fn build_relationship_search_document(
    rel_type: &str,
    properties: &BTreeMap<String, Value>,
    stable_id: Option<&Value>,
    endpoints: RelationshipEndpoints<'_>,
    title: impl Into<String>,
    content: impl Into<String>,
    embedding: Option<Vec<f32>>,
) -> Result<SearchDocument> {
    let RelationshipEndpoints {
        source_external_id,
        target_external_id,
    } = endpoints;
    let id = hawdb_storage::projection::projection_document_id_for_rel_type_and_properties(
        rel_type, properties, stable_id,
    )
    .ok_or_else(|| {
        HawDBError::Semantic(
            "relationship search document requires a non-empty `id` property or `stable_id`".into(),
        )
    })?;
    let (_, external_id) = parse_relationship_document_id(&id).ok_or_else(|| {
        HawDBError::Semantic(
            "relationship search document id must contain non-empty segments".into(),
        )
    })?;

    let mut metadata = BTreeMap::new();
    for (key, value) in properties {
        if let Some(rendered) = scalar_or_temporal_string(value) {
            metadata.insert(key.clone(), rendered);
        }
    }
    // Reserved identity and routing keys always reflect canonical values.
    metadata.insert(
        "entity_class".to_string(),
        RELATIONSHIP_ENTITY_CLASS.to_string(),
    );
    metadata.insert("kind".to_string(), RELATIONSHIP_ENTITY_CLASS.to_string());
    metadata.insert("rel_type".to_string(), rel_type.to_string());
    metadata.insert("external_id".to_string(), external_id.to_string());
    match source_external_id.filter(|v| !v.is_empty()) {
        Some(source) => {
            metadata.insert("source_external_id".to_string(), source.to_string());
            metadata.insert("source_id".to_string(), source.to_string());
        }
        None => {
            metadata.remove("source_external_id");
            metadata.remove("source_id");
        }
    }
    match target_external_id.filter(|v| !v.is_empty()) {
        Some(target) => {
            metadata.insert("target_external_id".to_string(), target.to_string());
        }
        None => {
            metadata.remove("target_external_id");
        }
    }
    match properties
        .get("space_id")
        .and_then(scalar_or_temporal_string)
        .filter(|v| !v.is_empty())
    {
        Some(space_id) => {
            metadata.insert("space_id".to_string(), space_id);
        }
        None => {
            metadata.remove("space_id");
        }
    }

    Ok(SearchDocument {
        id,
        title: title.into(),
        content: content.into(),
        embedding,
        metadata,
    })
}

/// Canonicalized relationship hit verified against one pinned snapshot.
#[derive(Debug, Clone, PartialEq)]
pub struct ReboundRelationshipSearchHit {
    pub hit: SearchHit,
    pub rel_type: String,
    pub external_id: String,
    pub source_external_id: Option<String>,
    pub target_external_id: Option<String>,
    pub space_id: Option<String>,
    pub properties: BTreeMap<String, Value>,
}

/// Exact disposition counts for one relationship hit rebind pass.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct RelationshipSearchRebindReport {
    pub input_hits: usize,
    pub returned_hits: usize,
    pub dropped_invalid_id: usize,
    pub dropped_missing: usize,
    pub dropped_ambiguous: usize,
    pub dropped_stale_metadata: usize,
    pub dropped_unauthorized_relationship: usize,
    pub dropped_unauthorized_endpoint: usize,
    pub output_payload_bytes: usize,
}

/// Surviving hits and disposition counts from one pinned rebind pass.
#[derive(Debug, Clone, PartialEq)]
pub struct RelationshipSearchRebindOutput {
    pub hits: Vec<ReboundRelationshipSearchHit>,
    pub report: RelationshipSearchRebindReport,
}

enum LookupEntry {
    Found(RelRecord),
    Ambiguous,
}

fn visibility_allowed(
    properties: &BTreeMap<String, Value>,
    access_control: &QueryAccessControlContext,
) -> bool {
    matches!(
        properties.get(access_control.visibility_property()),
        Some(Value::String(value)) if access_control.allowed_visibility_values().contains(value)
    )
}

fn hit_payload_bytes(entry: &ReboundRelationshipSearchHit) -> usize {
    let props_bytes = entry.properties.iter().fold(0usize, |acc, (k, v)| {
        acc.saturating_add(k.len())
            .saturating_add(value_payload_bytes(v))
    });
    entry
        .hit
        .id
        .len()
        .saturating_add(entry.hit.kind.as_ref().map_or(0, String::len))
        .saturating_add(entry.hit.external_id.as_ref().map_or(0, String::len))
        .saturating_add(entry.hit.source_id.as_ref().map_or(0, String::len))
        .saturating_add(entry.rel_type.len())
        .saturating_add(entry.external_id.len())
        .saturating_add(entry.source_external_id.as_ref().map_or(0, String::len))
        .saturating_add(entry.target_external_id.as_ref().map_or(0, String::len))
        .saturating_add(entry.space_id.as_ref().map_or(0, String::len))
        .saturating_add(props_bytes)
}

impl DatabaseReadTransaction {
    /// Verifies relationship search hits against canonical relationships and
    /// both endpoints on this pinned snapshot, enforcing dual-endpoint ACL
    /// visibility when `access_control` is supplied.
    pub fn rebind_relationship_search_hits(
        &mut self,
        hits: &[SearchHit],
        access_control: Option<&QueryAccessControlContext>,
        max_rows: usize,
    ) -> Result<RelationshipSearchRebindOutput> {
        self.rebind_relationship_search_hits_with_limits(hits, access_control, max_rows, None)
    }

    pub(in crate::api) fn rebind_relationship_search_hits_with_limits(
        &mut self,
        hits: &[SearchHit],
        access_control: Option<&QueryAccessControlContext>,
        max_rows: usize,
        max_payload_bytes: Option<usize>,
    ) -> Result<RelationshipSearchRebindOutput> {
        if max_rows == 0 {
            return Err(HawDBError::Execution(
                "relationship search rebind requires max_rows greater than zero".into(),
            ));
        }
        let effective_max_rows =
            restrictive_query_limit(self.read_result_row_limit(), Some(max_rows))
                .unwrap_or(max_rows);
        let effective_max_payload_bytes =
            restrictive_query_limit(self.config.max_read_result_payload_bytes, max_payload_bytes);

        if let Some(ac) = access_control {
            self.config
                .runtime_capabilities
                .require(hawdb_core::RuntimeCapability::AccessControl)?;
            ac.validate()?;
        }

        let mut requested_by_type: BTreeMap<RelTypeId, BTreeSet<String>> = BTreeMap::new();
        for hit in hits {
            if let Some((rel_type, external_id)) = parse_relationship_document_id(&hit.id)
                && let Some(rel_type_id) = self.catalog.rel_type_id(rel_type)
            {
                requested_by_type
                    .entry(rel_type_id)
                    .or_default()
                    .insert(external_id.to_string());
            }
        }

        let mut resolved: BTreeMap<(RelTypeId, String), LookupEntry> = BTreeMap::new();
        let mut seen_rel_ids: BTreeMap<(RelTypeId, String), RelId> = BTreeMap::new();
        let mut resolved_bytes: usize = 0;
        for (rel_type_id, wanted_ids) in requested_by_type {
            let mut stopped_error: Option<HawDBError> = None;
            let mut visited: usize = 0;
            self.store
                .visit_relationships_owned(Some(rel_type_id), |record: RelRecord| {
                    if let Some(task) = self.task_context.as_ref()
                        && visited & 1023 == 0
                        && let Err(reason) = task.checkpoint()
                    {
                        stopped_error = Some(HawDBError::RuntimeTaskStopped(reason));
                        return hawdb_storage::store::GraphScanControl::Stop;
                    }
                    visited = visited.saturating_add(1);
                    let ext_id = record
                        .properties
                        .get("id")
                        .and_then(scalar_or_temporal_string)
                        .filter(|id| !id.trim().is_empty())
                        .or_else(|| match self.store.lookup_relationship_stable_id(record.id) {
                            Ok(Some(value)) => scalar_or_temporal_string(&value)
                                .filter(|id| !id.trim().is_empty()),
                            Ok(None) => None,
                            Err(error) => {
                                stopped_error = Some(error);
                                None
                            }
                        });
                    if stopped_error.is_some() {
                        return hawdb_storage::store::GraphScanControl::Stop;
                    }
                    if let Some(ext_id) = ext_id.filter(|id| wanted_ids.contains(id)) {
                        let key = (rel_type_id, ext_id);
                        match seen_rel_ids.get(&key).copied() {
                            None => {
                                let entry_bytes = key.1.len().saturating_add(
                                    record.properties.iter().fold(64usize, |acc, (k, v)| {
                                        acc.saturating_add(k.len())
                                            .saturating_add(value_payload_bytes(v))
                                    }),
                                );
                                resolved_bytes = resolved_bytes.saturating_add(entry_bytes);
                                if resolved_bytes > MAX_REBIND_RESOLVED_BYTES {
                                    stopped_error = Some(HawDBError::read_budget_exceeded(
                                        ReadBudgetResource::PayloadBytes,
                                        MAX_REBIND_RESOLVED_BYTES,
                                        "relationship search rebind intermediate state exceeded limit",
                                    ));
                                    return hawdb_storage::store::GraphScanControl::Stop;
                                }
                                seen_rel_ids.insert(key.clone(), record.id);
                                resolved.insert(key, LookupEntry::Found(record));
                            }
                            Some(existing) if existing != record.id => {
                                resolved.insert(key, LookupEntry::Ambiguous);
                            }
                            Some(_) => {}
                        }
                    }
                    hawdb_storage::store::GraphScanControl::Continue
                })?;
            if let Some(error) = stopped_error {
                return Err(error);
            }
        }

        let mut report = RelationshipSearchRebindReport {
            input_hits: hits.len(),
            ..Default::default()
        };
        let mut rebound = Vec::new();

        for hit in hits {
            if let Some(task) = self.task_context.as_ref() {
                task.checkpoint().map_err(HawDBError::RuntimeTaskStopped)?;
            }
            let Some((rel_type, external_id)) = parse_relationship_document_id(&hit.id) else {
                report.dropped_invalid_id = report.dropped_invalid_id.saturating_add(1);
                continue;
            };
            let Some(rel_type_id) = self.catalog.rel_type_id(rel_type) else {
                report.dropped_missing = report.dropped_missing.saturating_add(1);
                continue;
            };
            let rel = match resolved.get(&(rel_type_id, external_id.to_string())) {
                None => {
                    report.dropped_missing = report.dropped_missing.saturating_add(1);
                    continue;
                }
                Some(LookupEntry::Ambiguous) => {
                    report.dropped_ambiguous = report.dropped_ambiguous.saturating_add(1);
                    continue;
                }
                Some(LookupEntry::Found(record)) => record,
            };
            let (Some(source), Some(target)) = (
                self.store.node_owned(rel.source)?,
                self.store.node_owned(rel.target)?,
            ) else {
                report.dropped_missing = report.dropped_missing.saturating_add(1);
                continue;
            };

            // Enforce dual-endpoint ACL before inspecting hit metadata so
            // unauthorized callers cannot probe `source_id` via disposition counts.
            if let Some(ac) = access_control {
                if !visibility_allowed(&rel.properties, ac) {
                    report.dropped_unauthorized_relationship =
                        report.dropped_unauthorized_relationship.saturating_add(1);
                    continue;
                }
                if !visibility_allowed(&source.properties, ac)
                    || !visibility_allowed(&target.properties, ac)
                {
                    report.dropped_unauthorized_endpoint =
                        report.dropped_unauthorized_endpoint.saturating_add(1);
                    continue;
                }
            }

            let source_external_id = source
                .properties
                .get("id")
                .and_then(scalar_or_temporal_string)
                .filter(|v| !v.is_empty());
            let target_external_id = target
                .properties
                .get("id")
                .and_then(scalar_or_temporal_string)
                .filter(|v| !v.is_empty());

            let stale = hit
                .kind
                .as_deref()
                .is_some_and(|kind| kind != RELATIONSHIP_ENTITY_CLASS)
                || hit
                    .external_id
                    .as_deref()
                    .is_some_and(|ext| ext != external_id)
                || hit
                    .source_id
                    .as_deref()
                    .is_some_and(|sid| source_external_id.as_deref() != Some(sid));
            if stale {
                report.dropped_stale_metadata = report.dropped_stale_metadata.saturating_add(1);
                continue;
            }

            if rebound.len() >= effective_max_rows {
                return Err(HawDBError::read_budget_exceeded(
                    ReadBudgetResource::Rows,
                    effective_max_rows,
                    "relationship search rebind exceeded max_rows",
                ));
            }

            let space_id = rel
                .properties
                .get("space_id")
                .and_then(scalar_or_temporal_string)
                .filter(|v| !v.is_empty());
            let entry = ReboundRelationshipSearchHit {
                hit: hit.clone(),
                rel_type: rel_type.to_string(),
                external_id: external_id.to_string(),
                source_external_id,
                target_external_id,
                space_id,
                properties: rel.properties.clone(),
            };
            let next_bytes = report
                .output_payload_bytes
                .saturating_add(hit_payload_bytes(&entry));
            if let Some(cap) = effective_max_payload_bytes
                && next_bytes > cap
            {
                return Err(HawDBError::read_budget_exceeded(
                    ReadBudgetResource::PayloadBytes,
                    cap,
                    "relationship search rebind exceeded max_payload_bytes",
                ));
            }
            report.output_payload_bytes = next_bytes;
            rebound.push(entry);
        }

        report.returned_hits = rebound.len();
        Ok(RelationshipSearchRebindOutput {
            hits: rebound,
            report,
        })
    }
}
