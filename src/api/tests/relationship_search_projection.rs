// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

use super::*;
#[cfg(feature = "nowledge-integration")]
use crate::embedded_store::{
    EmbeddedGraph, EmbeddedReadSnapshotBudget, EmbeddedStore, EmbeddedStoreHandle, GraphMode,
};
use crate::search::{
    IntervalBoundMode, MissingStartPolicy, SearchHit, SearchProjectionFreshness,
    SearchQueryOptions, TypedSearchPredicate, TypedSearchPredicateSet,
};
use crate::{
    build_relationship_search_document, parse_relationship_document_id, ProjectionDomainSpec,
    ProjectionSourceScope, QueryAccessControlContext, ReadBudgetResource, RelationshipEndpoints,
    RuntimeCapabilities, RuntimeCapability, SearchProjectionConsumerId,
    SearchProjectionConsumerOptions, SearchProjectionDefinition,
};
use std::num::NonZeroU64;

fn noop_init(_: &mut DatabaseReadTransaction, _: &mut SearchIndex) -> Result<()> {
    Ok(())
}

fn noop_delta(
    _: &mut crate::ProjectionMappingContext<'_, '_, '_>,
    _: crate::ProjectionMappingInput<'_>,
    _: &[u8],
) -> Result<crate::ProjectionMappingStatus> {
    Ok(crate::ProjectionMappingStatus::Done)
}

fn noop_full(
    _: &mut crate::ProjectionBaselineMappingContext<'_, '_>,
    _: crate::ProjectionFullSourceItem<'_>,
) -> Result<Option<SearchDocument>> {
    Ok(None)
}

fn fake_hit(
    id: &str,
    kind: Option<&str>,
    external_id: Option<&str>,
    source_id: Option<&str>,
) -> SearchHit {
    SearchHit {
        id: id.to_string(),
        score: 1.0,
        vector_score: 0.0,
        text_score: 1.0,
        rrf_score: 0.0,
        vector_rrf_score: 0.0,
        text_rrf_score: 0.0,
        vector_rank: None,
        text_rank: Some(1),
        kind: kind.map(str::to_string),
        external_id: external_id.map(str::to_string),
        source_id: source_id.map(str::to_string),
        matched_terms: Vec::new(),
        matched_spans: Vec::new(),
        fallback_reason_codes: Vec::new(),
        fallback_reasons: Vec::new(),
        projection_freshness: SearchProjectionFreshness {
            document_count: 0,
            import_source_graph_commit_epoch: None,
            source_graph_commit_epoch: None,
            durable_source_graph_commit_epoch: None,
            has_uncheckpointed_changes: false,
            full_reindex_needed: false,
            full_reindex_reasons: Vec::new(),
            metadata_repair_needed: false,
            metadata_repair_reasons: Vec::new(),
            embedding_model: None,
            embedding_version: None,
            embedding_dimension: None,
        },
    }
}

fn test_governor() -> hawdb_qos::RuntimeGovernor {
    use hawdb_qos::{RuntimeMemorySnapshot, RuntimeResourceBudget, RuntimeResourceSnapshot};
    hawdb_qos::RuntimeGovernor::new(
        hawdb_qos::RuntimeGovernorConfig::shared_host(),
        RuntimeResourceSnapshot::from_parts(
            RuntimeResourceBudget::from_limits(NonZeroUsize::new(8).unwrap(), None, None),
            RuntimeMemorySnapshot::from_limits(Some(8 << 30), Some(8 << 30), None, None, None),
        ),
        hawdb_qos::IoConcurrencyBudget::new(8, 2),
    )
}

#[test]
fn projection_domain_spec_preserves_v1_hash_and_auto_enables_relationship_capture() {
    let name = SearchProjectionConsumerId::new("rel-search-fixture").unwrap();
    let version = NonZeroU64::new(1).unwrap();

    let v1 = SearchProjectionDefinition::new(
        name.clone(),
        version,
        ProjectionSourceScope::Domains {
            node_labels: vec!["Entity".into()],
            relational_tables: vec!["notes".into()],
        },
        noop_init,
        noop_delta,
        noop_full,
    )
    .unwrap();
    let from_domains_empty_rels = SearchProjectionDefinition::from_domains(
        name.clone(),
        version,
        ProjectionDomainSpec {
            node_labels: vec!["Entity".into(), "Entity".into()],
            relational_tables: vec!["notes".into()],
            relationship_types: Vec::new(),
        },
        noop_init,
        noop_delta,
        noop_full,
    )
    .unwrap();
    assert_eq!(
        v1.consumer_id(),
        from_domains_empty_rels.consumer_id(),
        "empty relationship_types must keep v1 definition hash"
    );
    assert!(from_domains_empty_rels.relationship_types().is_empty());

    let db_def = SearchProjectionDefinition::new(
        name.clone(),
        version,
        ProjectionSourceScope::Database,
        noop_init,
        noop_delta,
        noop_full,
    )
    .unwrap();
    assert!(db_def.domains().is_none());

    let v2 = SearchProjectionDefinition::from_domains(
        name.clone(),
        version,
        ProjectionDomainSpec {
            node_labels: vec!["Entity".into()],
            relational_tables: Vec::new(),
            relationship_types: vec!["WORKS_AT".into(), "KNOWS".into(), "KNOWS".into()],
        },
        noop_init,
        noop_delta,
        noop_full,
    )
    .unwrap();
    assert_ne!(v1.consumer_id(), v2.consumer_id());
    assert_eq!(v2.relationship_types(), &["KNOWS", "WORKS_AT"]);
    assert_eq!(
        v2.domains(),
        Some(ProjectionDomainSpec {
            node_labels: vec!["Entity".into()],
            relational_tables: Vec::new(),
            relationship_types: vec!["KNOWS".into(), "WORKS_AT".into()],
        })
    );

    assert!(SearchProjectionDefinition::from_domains(
        name,
        version,
        ProjectionDomainSpec {
            node_labels: Vec::new(),
            relational_tables: Vec::new(),
            relationship_types: vec![String::new()],
        },
        noop_init,
        noop_delta,
        noop_full,
    )
    .is_err());

    let root = unique_test_dir("hawdb_rel_domain_auto_capture");
    let projection_dir = root.join("projection");
    {
        let mut db = Database::open(&root).unwrap();
        assert!(
            !db.search_projection_relationship_changefeed_status()
                .unwrap()
                .enabled
        );
        let options = SearchProjectionConsumerOptions::new(NonZeroU64::new(1000).unwrap());
        let _consumer = db
            .open_or_create_defined_search_projection_consumer(&v2, &projection_dir, options)
            .unwrap();
        assert!(
            db.search_projection_relationship_changefeed_status()
                .unwrap()
                .enabled,
            "opening a relationship-domain consumer must enable relationship changefeed capture"
        );
    }
    let _ = std::fs::remove_dir_all(&root);
}

#[test]
fn relationship_document_builder_and_interval_overlaps_filter() {
    assert_eq!(
        parse_relationship_document_id("relationship:WORKS_AT:rel:42"),
        Some(("WORKS_AT", "rel:42"))
    );
    assert_eq!(parse_relationship_document_id("memory:m1"), None);
    assert_eq!(parse_relationship_document_id("relationship::id"), None);
    assert_eq!(parse_relationship_document_id("relationship:LINKS:"), None);
    assert_eq!(parse_relationship_document_id("relationship: : "), None);
    assert_eq!(
        parse_relationship_document_id("relationship:LINKS:\t\n"),
        None
    );
    assert!(build_relationship_search_document(
        "BAD:TYPE",
        &BTreeMap::from([("id".into(), Value::String("e1".into()))]),
        None,
        RelationshipEndpoints::default(),
        "bad",
        "bad",
        None,
    )
    .is_err());
    assert!(build_relationship_search_document(
        "LINKS",
        &BTreeMap::from([("id".into(), Value::List(vec![Value::Int(1)]))]),
        None,
        RelationshipEndpoints::default(),
        "bad",
        "bad",
        None,
    )
    .is_err());

    // Fails closed without `id` or `stable_id`.
    let err = build_relationship_search_document(
        "WORKS_AT",
        &BTreeMap::new(),
        None,
        RelationshipEndpoints::default(),
        "empty",
        "no identity",
        None,
    )
    .unwrap_err();
    assert!(matches!(err, HawDBError::Semantic(_)));

    // Falls back to explicit `stable_id` when `properties["id"]` is absent.
    let mut stable_props = BTreeMap::new();
    stable_props.insert("space_id".into(), Value::String("team-a".into()));
    stable_props.insert("valid_from".into(), Value::Int(100));
    stable_props.insert("valid_to".into(), Value::Int(200));
    stable_props.insert("entity_class".into(), Value::String("spoofed".into()));
    let stable_doc = build_relationship_search_document(
        "WORKS_AT",
        &stable_props,
        Some(&Value::String("rel:stable:1".into())),
        RelationshipEndpoints {
            source_external_id: Some("person:1"),
            target_external_id: Some("org:1"),
        },
        "Alice at Acme",
        "temporal edge alice acme",
        None,
    )
    .unwrap();
    assert_eq!(stable_doc.id, "relationship:WORKS_AT:rel:stable:1");
    assert_eq!(
        stable_doc.metadata.get("entity_class").map(String::as_str),
        Some("relationship")
    );
    assert_eq!(
        stable_doc.metadata.get("rel_type").map(String::as_str),
        Some("WORKS_AT")
    );
    assert_eq!(
        stable_doc
            .metadata
            .get("source_external_id")
            .map(String::as_str),
        Some("person:1")
    );
    assert_eq!(
        stable_doc
            .metadata
            .get("target_external_id")
            .map(String::as_str),
        Some("org:1")
    );
    assert_eq!(
        stable_doc.metadata.get("space_id").map(String::as_str),
        Some("team-a")
    );

    // Non-overlapping relationship document.
    let mut late_props = BTreeMap::new();
    late_props.insert("id".into(), Value::String("rel-2".into()));
    late_props.insert("valid_from".into(), Value::Int(500));
    late_props.insert("valid_to".into(), Value::Int(600));
    let late_doc = build_relationship_search_document(
        "WORKS_AT",
        &late_props,
        None,
        RelationshipEndpoints {
            source_external_id: Some("person:2"),
            target_external_id: Some("org:2"),
        },
        "Bob at Beta",
        "temporal edge bob beta",
        None,
    )
    .unwrap();

    let mut index = SearchIndex::default();
    index.upsert(stable_doc).unwrap();
    index.upsert(late_doc).unwrap();

    // Sub-minute offset and extended-year TIMESTAMPTZ metadata must round-trip
    // cleanly through IntervalOverlaps (PostgreSQL TIMESTAMPTZ compatibility).
    let submin_start =
        hawdb_core::temporal::parse_datetime("2026-01-01T00:00:00+02:00:30").unwrap();
    let submin_end = hawdb_core::temporal::parse_datetime("2026-01-01T01:00:00+02:00:30").unwrap();
    let submin_start_ms = submin_start.unix_timestamp_nanos().div_euclid(1_000_000) as i64;
    let submin_end_ms = submin_end.unix_timestamp_nanos().div_euclid(1_000_000) as i64;
    let mut submin_props = BTreeMap::new();
    submin_props.insert("id".into(), Value::String("submin-1".into()));
    submin_props.insert("valid_from".into(), Value::DateTime(submin_start));
    submin_props.insert("valid_to".into(), Value::DateTime(submin_end));
    let submin_doc = build_relationship_search_document(
        "WORKS_AT",
        &submin_props,
        None,
        RelationshipEndpoints::default(),
        "Subminute Offset",
        "pg timestamptz edge",
        None,
    )
    .unwrap();
    let ext_start = hawdb_core::temporal::parse_datetime("+10000-01-01T00:00:00Z").unwrap();
    let ext_end = hawdb_core::temporal::parse_datetime("+10000-01-02T00:00:00Z").unwrap();
    let ext_start_ms = ext_start.unix_timestamp_nanos().div_euclid(1_000_000) as i64;
    let mut ext_props = BTreeMap::new();
    ext_props.insert("id".into(), Value::String("ext-10000".into()));
    ext_props.insert("valid_from".into(), Value::DateTime(ext_start));
    ext_props.insert("valid_to".into(), Value::DateTime(ext_end));
    let ext_doc = build_relationship_search_document(
        "WORKS_AT",
        &ext_props,
        None,
        RelationshipEndpoints::default(),
        "Extended Year",
        "pg timestamptz edge",
        None,
    )
    .unwrap();
    assert!(
        hawdb_core::temporal::parse_metadata_millis(&submin_doc.metadata["valid_from"]).is_some(),
        "sub-minute offset DateTime metadata must parse"
    );
    assert!(
        hawdb_core::temporal::parse_metadata_millis(&ext_doc.metadata["valid_from"]).is_some(),
        "extended-year DateTime metadata must parse"
    );
    index.upsert(submin_doc).unwrap();
    index.upsert(ext_doc).unwrap();

    assert_eq!(index.document_count(), 4);
    if !cfg!(feature = "full-text-search") {
        return;
    }
    let submin_hits = index
        .search_with_typed_options(
            "pg timestamptz",
            None,
            SearchMode::Text,
            SearchQueryOptions {
                limit: 10,
                offset: 0,
                rank_window: None,
                fusion_weights: SearchFusionWeights::default(),
                metadata_filters: BTreeMap::new(),
                policy_epoch: None,
            }
            .with_typed_predicates(TypedSearchPredicateSet::new(vec![
                TypedSearchPredicate::interval_overlaps(
                    "valid_from",
                    "valid_to",
                    Some(submin_start_ms),
                    Some(submin_end_ms),
                    IntervalBoundMode::HalfOpen,
                    MissingStartPolicy::Exclude,
                ),
            ])),
        )
        .unwrap();
    assert_eq!(
        submin_hits
            .hits
            .iter()
            .map(|h| h.id.as_str())
            .collect::<Vec<_>>(),
        vec!["relationship:WORKS_AT:submin-1"]
    );
    let ext_hits = index
        .search_with_typed_options(
            "pg timestamptz",
            None,
            SearchMode::Text,
            SearchQueryOptions {
                limit: 10,
                offset: 0,
                rank_window: None,
                fusion_weights: SearchFusionWeights::default(),
                metadata_filters: BTreeMap::new(),
                policy_epoch: None,
            }
            .with_typed_predicates(TypedSearchPredicateSet::new(vec![
                TypedSearchPredicate::interval_overlaps(
                    "valid_from",
                    "valid_to",
                    Some(ext_start_ms),
                    Some(ext_start_ms + 3_600_000),
                    IntervalBoundMode::HalfOpen,
                    MissingStartPolicy::Exclude,
                ),
            ])),
        )
        .unwrap();
    assert_eq!(
        ext_hits
            .hits
            .iter()
            .map(|h| h.id.as_str())
            .collect::<Vec<_>>(),
        vec!["relationship:WORKS_AT:ext-10000"]
    );

    let results = index
        .search_with_typed_options(
            "temporal edge",
            None,
            SearchMode::Text,
            SearchQueryOptions {
                limit: 10,
                offset: 0,
                rank_window: None,
                fusion_weights: SearchFusionWeights::default(),
                metadata_filters: BTreeMap::new(),
                policy_epoch: None,
            }
            .with_typed_predicates(TypedSearchPredicateSet::new(vec![
                TypedSearchPredicate::interval_overlaps(
                    "valid_from",
                    "valid_to",
                    Some(150),
                    Some(250),
                    IntervalBoundMode::HalfOpen,
                    MissingStartPolicy::Exclude,
                ),
            ])),
        )
        .unwrap();
    assert_eq!(
        results
            .hits
            .iter()
            .map(|h| h.id.as_str())
            .collect::<Vec<_>>(),
        vec!["relationship:WORKS_AT:rel:stable:1"]
    );
}

#[cfg(feature = "nowledge-integration")]
#[test]
fn relationship_rebind_drops_invalid_missing_ambiguous_and_stale_and_enforces_budgets() {
    let mut db = Database::new_with_config(DatabaseConfig {
        max_read_result_rows: Some(10),
        max_read_result_payload_bytes: Some(1024 * 1024),
        ..Default::default()
    });
    db.query("CREATE (:Entity {id: 's1', space_id: 'a'})-[:LINKS {id: 'ok', space_id: 'a'}]->(:Entity {id: 't1', space_id: 'a'})")
        .unwrap();
    db.query("CREATE (:Entity {id: 's2', space_id: 'a'})-[:LINKS {id: 'dup', space_id: 'a'}]->(:Entity {id: 't2', space_id: 'a'})")
        .unwrap();
    db.query("CREATE (:Entity {id: 's3', space_id: 'a'})-[:LINKS {id: 'dup', space_id: 'a'}]->(:Entity {id: 't3', space_id: 'a'})")
        .unwrap();
    db.query("CREATE (:Entity {id: 's4', space_id: 'a'})-[:LINKS {id: 'gone', space_id: 'a'}]->(:Entity {id: 't4', space_id: 'a'})")
        .unwrap();
    db.query("MATCH ()-[r:LINKS {id: 'gone'}]->() DELETE r")
        .unwrap();

    let hits = vec![
        fake_hit("memory:not-a-rel", Some("memory"), Some("not-a-rel"), None),
        fake_hit(
            "relationship:LINKS:gone",
            Some("relationship"),
            Some("gone"),
            Some("s4"),
        ),
        fake_hit(
            "relationship:LINKS:dup",
            Some("relationship"),
            Some("dup"),
            Some("s2"),
        ),
        fake_hit(
            "relationship:LINKS:ok",
            Some("entity"),
            Some("ok"),
            Some("s1"),
        ),
        fake_hit(
            "relationship:LINKS:ok",
            Some("relationship"),
            Some("wrong-ext"),
            Some("s1"),
        ),
        fake_hit(
            "relationship:LINKS:ok",
            Some("relationship"),
            Some("ok"),
            Some("wrong-src"),
        ),
        fake_hit(
            "relationship:LINKS:ok",
            Some("relationship"),
            Some("ok"),
            Some("s1"),
        ),
    ];

    let mut read = db.begin_read_transaction().unwrap();
    let out = read
        .rebind_relationship_search_hits(&hits, None, 10)
        .unwrap();
    assert_eq!(out.hits.len(), 1);
    assert_eq!(out.hits[0].external_id, "ok");
    assert_eq!(out.hits[0].source_external_id.as_deref(), Some("s1"));
    assert_eq!(out.hits[0].target_external_id.as_deref(), Some("t1"));
    assert_eq!(out.hits[0].space_id.as_deref(), Some("a"));
    assert_eq!(out.report.input_hits, 7);
    assert_eq!(out.report.returned_hits, 1);
    assert_eq!(out.report.dropped_invalid_id, 1);
    assert_eq!(out.report.dropped_missing, 1);
    assert_eq!(out.report.dropped_ambiguous, 1);
    assert_eq!(out.report.dropped_stale_metadata, 3);

    // Zero max_rows fails closed.
    assert!(read
        .rebind_relationship_search_hits(&hits, None, 0)
        .is_err());

    // Passing ACL when capability is disabled fails closed.
    let disabled_ac = QueryAccessControlContext::visibility_scope(1, "space_id", "a");
    let no_acl_db = Database::new_with_config(DatabaseConfig {
        runtime_capabilities: RuntimeCapabilities::default()
            .with(RuntimeCapability::AccessControl, false),
        ..Default::default()
    });
    let mut no_acl_read = no_acl_db.begin_read_transaction().unwrap();
    let cap_err = no_acl_read
        .rebind_relationship_search_hits(&hits[6..], Some(&disabled_ac), 10)
        .unwrap_err();
    assert_eq!(
        cap_err,
        HawDBError::CapabilityUnavailable {
            capability: RuntimeCapability::AccessControl
        }
    );

    // Row budget overflow fails closed instead of silently truncating.
    let two_ok = vec![hits[6].clone(), hits[6].clone()];
    let row_err = read
        .rebind_relationship_search_hits(&two_ok, None, 1)
        .unwrap_err();
    assert!(matches!(
        row_err,
        HawDBError::ReadBudgetExceeded(err) if err.resource == ReadBudgetResource::Rows
    ));

    // Payload budget overflow fails closed.
    let payload_err = read
        .rebind_relationship_search_hits_with_limits(&two_ok, None, 10, Some(8))
        .unwrap_err();
    assert!(matches!(
        payload_err,
        HawDBError::ReadBudgetExceeded(err) if err.resource == ReadBudgetResource::PayloadBytes
    ));
    drop(read);

    // EmbeddedReadSnapshot charges cumulative output rows across calls.
    let store = EmbeddedStore::new(
        EmbeddedGraph::from_database_with_runtime_governor(
            db,
            GraphMode::ShadowReadOnly,
            test_governor(),
        ),
        None,
    );
    let handle = EmbeddedStoreHandle::new(store).unwrap();
    let budget = EmbeddedReadSnapshotBudget {
        max_rows: 1,
        max_payload_bytes: 16 * 1024,
    };
    let err = handle
        .with_bounded_read_snapshot(budget, |snapshot| {
            let first = snapshot.rebind_relationship_search_hits(&hits[6..], None, 1)?;
            assert_eq!(first.hits.len(), 1);
            snapshot.rebind_relationship_search_hits(&hits[6..], None, 1)
        })
        .unwrap_err();
    assert!(matches!(
        err,
        HawDBError::ReadBudgetExceeded(err) if err.resource == ReadBudgetResource::Rows
    ));
}

#[cfg(feature = "acl")]
#[test]
fn relationship_rebind_enforces_dual_endpoint_canonical_acl() {
    let mut db = Database::new_with_config(DatabaseConfig {
        runtime_capabilities: RuntimeCapabilities::default()
            .with(RuntimeCapability::AccessControl, true),
        ..Default::default()
    });
    // Allowed edge + allowed endpoints.
    db.query("CREATE (:Entity {id: 's_ok', space_id: 'allow'})-[:LINKS {id: 'e_ok', space_id: 'allow'}]->(:Entity {id: 't_ok', space_id: 'allow'})")
        .unwrap();
    // Denied edge + allowed endpoints.
    db.query("CREATE (:Entity {id: 's_de', space_id: 'allow'})-[:LINKS {id: 'e_deny', space_id: 'deny'}]->(:Entity {id: 't_de', space_id: 'allow'})")
        .unwrap();
    // Edge missing space_id + allowed endpoints.
    db.query("CREATE (:Entity {id: 's_ms', space_id: 'allow'})-[:LINKS {id: 'e_missing_space'}]->(:Entity {id: 't_ms', space_id: 'allow'})")
        .unwrap();
    // Allowed edge + denied source.
    db.query("CREATE (:Entity {id: 's_deny', space_id: 'deny'})-[:LINKS {id: 'e_bad_src', space_id: 'allow'}]->(:Entity {id: 't_bs', space_id: 'allow'})")
        .unwrap();
    // Allowed edge + denied target.
    db.query("CREATE (:Entity {id: 's_bt', space_id: 'allow'})-[:LINKS {id: 'e_bad_tgt', space_id: 'allow'}]->(:Entity {id: 't_deny', space_id: 'deny'})")
        .unwrap();

    let hits = vec![
        fake_hit(
            "relationship:LINKS:e_ok",
            Some("relationship"),
            Some("e_ok"),
            Some("s_ok"),
        ),
        fake_hit(
            "relationship:LINKS:e_deny",
            Some("relationship"),
            Some("e_deny"),
            Some("s_de"),
        ),
        fake_hit(
            "relationship:LINKS:e_missing_space",
            Some("relationship"),
            Some("e_missing_space"),
            Some("s_ms"),
        ),
        fake_hit(
            "relationship:LINKS:e_bad_src",
            Some("relationship"),
            Some("e_bad_src"),
            Some("s_deny"),
        ),
        fake_hit(
            "relationship:LINKS:e_bad_tgt",
            Some("relationship"),
            Some("e_bad_tgt"),
            Some("s_bt"),
        ),
    ];

    let access = QueryAccessControlContext::visibility_scope(5, "space_id", "allow");
    let mut read = db.begin_read_transaction().unwrap();
    let out = read
        .rebind_relationship_search_hits(&hits, Some(&access), 10)
        .unwrap();
    assert_eq!(
        out.hits
            .iter()
            .map(|h| h.external_id.as_str())
            .collect::<Vec<_>>(),
        vec!["e_ok"]
    );
    assert_eq!(out.report.input_hits, 5);
    assert_eq!(out.report.returned_hits, 1);
    assert_eq!(out.report.dropped_unauthorized_relationship, 2);
    assert_eq!(out.report.dropped_unauthorized_endpoint, 2);
}

#[test]
fn relationship_domain_conflict_invalidates_matching_type_only() {
    use crate::search::SearchBaselineComparisonLimits;
    use crate::{
        PreparedReadLimits, ProjectionBaselineMappingLimits, ProjectionConsumerCatchUpConfig,
        ProjectionConsumerCatchUpError, ProjectionCoverageConfig, ProjectionCoverageStep,
        ProjectionFeedLimits, ProjectionMappingLimits, ProjectionPublicationError,
        ProjectionSourceDurability, ProjectionStagingSessionStep,
    };

    let nz = |v: usize| NonZeroUsize::new(v).unwrap();
    let catch_up_cfg = || ProjectionConsumerCatchUpConfig {
        reads: PreparedReadLimits {
            dependency_entries: nz(64),
            dependency_bytes: nz(8192),
            statement_rows: nz(16),
            statement_payload_bytes: nz(8192),
        },
        feed: ProjectionFeedLimits {
            items: nz(1000),
            work: nz(10_000),
            bytes: nz(65_536),
        },
        mapping: ProjectionMappingLimits {
            calls: nz(1000),
            queries: nz(1000),
            reserved_rows: nz(4000),
            reserved_payload_bytes: nz(4 << 20),
            queries_per_call: nz(1),
            input_bytes: nz(4096),
            continuation_bytes: nz(128),
        },
        sorting: Default::default(),
        task: Default::default(),
    };
    let coverage_cfg = |feed| ProjectionCoverageConfig {
        feed,
        source: Default::default(),
        mapping: ProjectionBaselineMappingLimits {
            calls: nz(1000),
            queries: nz(1000),
            reserved_rows: nz(4000),
            reserved_payload_bytes: nz(4 << 20),
            queries_per_call: nz(1),
        },
        comparison: SearchBaselineComparisonLimits {
            lookups: nz(1000),
            compressed_segment_bytes: NonZeroU64::new(65_536).unwrap(),
            expanded_segment_bytes: NonZeroU64::new(65_536).unwrap(),
            total_compressed_bytes: NonZeroU64::new(64 << 20).unwrap(),
            total_expanded_bytes: NonZeroU64::new(64 << 20).unwrap(),
        },
    };

    for mutate_matching_type in [false, true] {
        let root = unique_test_dir(if mutate_matching_type {
            "hawdb_rel_domain_conflict_match"
        } else {
            "hawdb_rel_domain_conflict_unrelated"
        });
        let projection_dir = root.join("projection");
        {
            let mut db = Database::open(&root).unwrap();
            db.query("CREATE (:Entity {id: 'a'})-[:WORKS_AT {id: 'w1', role: 'eng'}]->(:Entity {id: 'b'})")
                .unwrap();
            db.query(
                "CREATE (:Tag {id: 't1'})-[:UNRELATED {id: 'u1', note: 'old'}]->(:Tag {id: 't2'})",
            )
            .unwrap();
            let def = SearchProjectionDefinition::from_domains(
                SearchProjectionConsumerId::new("rel-domain-scope").unwrap(),
                NonZeroU64::new(1).unwrap(),
                ProjectionDomainSpec {
                    node_labels: vec!["Entity".into()],
                    relational_tables: Vec::new(),
                    relationship_types: vec!["WORKS_AT".into()],
                },
                noop_init,
                noop_delta,
                noop_full,
            )
            .unwrap();
            let mut consumer = db
                .open_or_create_defined_search_projection_consumer(
                    &def,
                    &projection_dir,
                    SearchProjectionConsumerOptions::new(NonZeroU64::new(1000).unwrap()),
                )
                .unwrap();
            let before = consumer.projection().receipt();
            db.query("MATCH (:Tag {id: 't1'})-[r:UNRELATED {id: 'u1'}]->(:Tag {id: 't2'}) SET r.note = 'trigger'")
                .unwrap();
            let cfg = catch_up_cfg();
            let mut session = db
                .begin_defined_search_projection_consumer_catch_up(&consumer, &def, cfg.clone())
                .unwrap();
            for _ in 0..10_000 {
                if session.advance(cfg.feed, Default::default()).unwrap()
                    == ProjectionStagingSessionStep::Complete
                {
                    break;
                }
            }
            let mut coverage = session
                .verify_complete_source(coverage_cfg(cfg.feed))
                .unwrap();
            for _ in 0..10_000 {
                if coverage.advance(cfg.feed, Default::default()).unwrap()
                    == ProjectionCoverageStep::Complete
                {
                    break;
                }
            }
            let covered = coverage.finish().unwrap();

            if mutate_matching_type {
                db.query("MATCH ()-[r:WORKS_AT {id: 'w1'}]->() SET r.role = 'staff'")
                    .unwrap();
            } else {
                db.query("MATCH (:Tag {id: 't1'})-[r:UNRELATED {id: 'u1'}]->(:Tag {id: 't2'}) SET r.note = 'changed'")
                    .unwrap();
            }

            let result = db.publish_search_projection_consumer_covered_update(
                &mut consumer,
                covered,
                ProjectionSourceDurability::RequireKnownDurable,
            );
            if mutate_matching_type {
                assert!(
                    matches!(
                        result,
                        Err(ProjectionConsumerCatchUpError::Publication(
                            ProjectionPublicationError::Dependency(_)
                        ))
                    ),
                    "expected dependency conflict for matching relationship type, got {result:?}"
                );
                assert_eq!(consumer.projection().receipt(), before);
            } else {
                result.unwrap();
                assert!(consumer.projection().receipt().source_epoch > before.source_epoch);
            }
        }
        let _ = std::fs::remove_dir_all(&root);
    }
}

#[test]
fn relationship_changefeed_differential_oracle_matches_full_rebuild() {
    use hawdb_storage::projection::{RelationshipChangeCapture, RelationshipChangeCaptureLimits};
    use hawdb_storage::store::RelId;

    fn node_external_id(node: &crate::store::NodeRecord) -> Option<String> {
        match node.properties.get("id") {
            Some(Value::String(s)) if !s.is_empty() => Some(s.clone()),
            Some(Value::Int(i)) => Some(i.to_string()),
            _ => None,
        }
    }

    fn doc_from_rel(
        catalog: &crate::schema::Catalog,
        store: &crate::store::GraphStore,
        rel: &crate::store::RelRecord,
    ) -> Option<SearchDocument> {
        let rel_type = catalog.rel_type_name(rel.rel_type)?;
        let src_ext = store
            .node_owned(rel.source)
            .ok()
            .flatten()
            .and_then(|n| node_external_id(&n));
        let tgt_ext = store
            .node_owned(rel.target)
            .ok()
            .flatten()
            .and_then(|n| node_external_id(&n));
        let role = match rel.properties.get("role") {
            Some(Value::String(s)) => s.as_str(),
            _ => "",
        };
        build_relationship_search_document(
            rel_type,
            &rel.properties,
            None,
            RelationshipEndpoints {
                source_external_id: src_ext.as_deref(),
                target_external_id: tgt_ext.as_deref(),
            },
            format!("{rel_type}:{role}"),
            format!("{rel_type} {role}"),
            None,
        )
        .ok()
    }

    fn full_canonical_map(db: &Database) -> BTreeMap<String, SearchDocument> {
        let runtime = db.runtime.get().unwrap();
        let mut docs = BTreeMap::new();
        runtime
            .store
            .visit_relationships_owned(None, |rel| {
                if let Some(doc) = doc_from_rel(&runtime.catalog, &runtime.store, &rel) {
                    docs.insert(doc.id.clone(), doc);
                }
                hawdb_storage::store::GraphScanControl::Continue
            })
            .unwrap();
        docs
    }

    fn sync_incremental(
        db: &Database,
        cursor: &mut u64,
        shadow: &mut BTreeMap<String, SearchDocument>,
    ) -> (bool, usize) {
        let mut saw_rebuild = false;
        let mut applied_events = 0usize;
        let Some(changes) = db
            .search_projection_relationship_changes_after(*cursor)
            .unwrap()
        else {
            *shadow = full_canonical_map(db);
            *cursor = db
                .search_projection_relationship_changefeed_status()
                .unwrap()
                .graph_commit_epoch;
            return (true, 0);
        };
        let runtime = db.runtime.get().unwrap();
        for change in changes {
            applied_events += 1;
            match change.changes {
                RelationshipChangeCapture::RequiresRebuild { .. } => {
                    saw_rebuild = true;
                    *shadow = full_canonical_map(db);
                }
                RelationshipChangeCapture::Captured {
                    upsert_rel_ids,
                    delete_rel_document_ids,
                    ..
                } => {
                    for doc_id in delete_rel_document_ids {
                        shadow.remove(&doc_id);
                    }
                    for rel_id in upsert_rel_ids {
                        if let Some(rel) = runtime.store.relationship_owned(RelId(rel_id)).unwrap()
                            && let Some(doc) = doc_from_rel(&runtime.catalog, &runtime.store, &rel)
                        {
                            shadow.insert(doc.id.clone(), doc);
                        }
                    }
                }
            }
            *cursor = change.commit_epoch;
        }
        (saw_rebuild, applied_events)
    }

    let root = unique_test_dir("hawdb_rel_changefeed_diff_oracle");
    let config = DatabaseConfig {
        capture_relationship_search_changes: true,
        relationship_change_capture_limits: RelationshipChangeCaptureLimits::new(
            NonZeroUsize::new(3).unwrap(),
            NonZeroUsize::new(4096).unwrap(),
        ),
        ..DatabaseConfig::default()
    };

    let mut cursor = 0u64;
    let mut shadow = BTreeMap::new();
    let mut saw_barrier = false;
    let mut db = Database::open_with_config(&root, config.clone()).unwrap();

    // Seed reusable nodes in commit 1.
    let mut seed_tx = db.begin_transaction().unwrap();
    for i in 0..8 {
        seed_tx
            .query(&format!("CREATE (:Entity {{id: 'n{i}', space_id: 's0'}})"))
            .unwrap();
    }
    seed_tx.commit().unwrap();
    sync_incremental(&db, &mut cursor, &mut shadow);
    assert_eq!(shadow, full_canonical_map(&db));

    // Deterministic 32-step workload covering create, skip-without-id, update,
    // id rename, delete, single-tx create+delete elision, overflow barrier, and reopen.
    for step in 0..32usize {
        match step {
            0..=5 => {
                let rel_type = if step % 2 == 0 { "WORKS_AT" } else { "KNOWS" };
                let src = step % 4;
                let tgt = (step + 1) % 8;
                db.query(&format!(
                    "MATCH (a:Entity {{id: 'n{src}'}}), (b:Entity {{id: 'n{tgt}'}}) \
                     CREATE (a)-[:{rel_type} {{id: 'e{step}', role: 'v0', space_id: 's0'}}]->(b)"
                ))
                .unwrap();
            }
            6 | 7 => {
                // Relationship without `id`: must never fall back to physical RelId.
                db.query(
                    "MATCH (a:Entity {id: 'n0'}), (b:Entity {id: 'n7'}) \
                     CREATE (a)-[:NOTES {role: 'ephemeral'}]->(b)",
                )
                .unwrap();
            }
            8..=11 => {
                let idx = step - 8;
                let rel_type = if idx % 2 == 0 { "WORKS_AT" } else { "KNOWS" };
                db.query(&format!(
                    "MATCH ()-[r:{rel_type} {{id: 'e{idx}'}}]->() SET r.role = 'updated_{step}'"
                ))
                .unwrap();
            }
            12 | 13 => {
                // Identity rename emits old doc id delete + new physical rel upsert.
                let idx = step - 12;
                let rel_type = if idx % 2 == 0 { "WORKS_AT" } else { "KNOWS" };
                db.query(&format!(
                    "MATCH ()-[r:{rel_type} {{id: 'e{idx}'}}]->() SET r.id = 'e{idx}_renamed', r.role = 'renamed'"
                ))
                .unwrap();
            }
            14 => {
                // Checkpoint, close, and reopen mid-stream.
                db.checkpoint().unwrap();
                drop(db);
                db = Database::open_with_config(&root, config.clone()).unwrap();
            }
            15 | 16 => {
                // Explicit delete produces tombstone.
                let (rel_type, idx) = if step == 15 {
                    ("WORKS_AT", "e2")
                } else {
                    ("KNOWS", "e3")
                };
                db.query(&format!(
                    "MATCH ()-[r:{rel_type} {{id: '{idx}'}}]->() DELETE r"
                ))
                .unwrap();
            }
            17 | 18 => {
                // Single-transaction CREATE + DELETE of the same relationship elides cleanly.
                let mut tx = db.begin_transaction().unwrap();
                tx.query(&format!(
                    "MATCH (a:Entity {{id: 'n1'}}), (b:Entity {{id: 'n2'}}) \
                     CREATE (a)-[:WORKS_AT {{id: 'elide_{step}', role: 'tmp'}}]->(b)"
                ))
                .unwrap();
                tx.query(&format!(
                    "MATCH ()-[r:WORKS_AT {{id: 'elide_{step}'}}]->() DELETE r"
                ))
                .unwrap();
                tx.commit().unwrap();
            }
            19 => {
                // Multi-relationship commit exceeding per-commit limit (3) emits RequiresRebuild.
                let mut tx = db.begin_transaction().unwrap();
                for k in 0..4 {
                    tx.query(&format!(
                        "MATCH (a:Entity {{id: 'n0'}}), (b:Entity {{id: 'n{}'}}) \
                         CREATE (a)-[:WORKS_AT {{id: 'burst_{k}', role: 'b{k}'}}]->(b)",
                        (k + 1) % 8
                    ))
                    .unwrap();
                }
                tx.commit().unwrap();
            }
            20..=25 => {
                let k = step - 20;
                db.query(&format!(
                    "MATCH (a:Entity {{id: 'n{}'}}), (b:Entity {{id: 'n{}'}}) \
                     CREATE (a)-[:KNOWS {{id: 'post_{k}', role: 'after_barrier'}}]->(b)",
                    k % 8,
                    (k + 2) % 8
                ))
                .unwrap();
            }
            26 => {
                db.checkpoint().unwrap();
                drop(db);
                db = Database::open_with_config(&root, config.clone()).unwrap();
            }
            27..=29 => {
                let k = step - 27;
                db.query(&format!(
                    "MATCH ()-[r:KNOWS {{id: 'post_{k}'}}]->() SET r.role = 'post_reopen_{step}'"
                ))
                .unwrap();
            }
            30 => {
                db.query("MATCH ()-[r:WORKS_AT {id: 'burst_0'}]->() DELETE r")
                    .unwrap();
            }
            _ => {
                db.query(
                    "MATCH ()-[r:WORKS_AT {id: 'e0_renamed'}]->() SET r.id = 'e0_final', r.role = 'final'",
                )
                .unwrap();
            }
        }
        let (rebuilt, _) = sync_incremental(&db, &mut cursor, &mut shadow);
        if rebuilt {
            saw_barrier = true;
        }
        let expected = full_canonical_map(&db);
        assert_eq!(
            shadow, expected,
            "differential oracle mismatch at step {step}"
        );
    }

    assert!(saw_barrier, "overflow commit must trigger RequiresRebuild");
    drop(db);
    let _ = std::fs::remove_dir_all(&root);
}

#[cfg(all(feature = "acl", feature = "nowledge-integration"))]
#[test]
fn relationship_rebind_dual_endpoint_acl_matrix() {
    let root = unique_test_dir("hawdb_rel_dual_acl_matrix");
    let config = DatabaseConfig {
        max_read_result_payload_bytes: Some(256 * 1024),
        runtime_capabilities: RuntimeCapabilities::default()
            .with(RuntimeCapability::AccessControl, true),
        ..Default::default()
    };

    let mut hits = Vec::new();
    let mut expected_unauthorized_rel = 0usize;
    let mut expected_unauthorized_endpoint = 0usize;
    {
        let mut db = Database::open_with_config(&root, config.clone()).unwrap();
        for edge_ok in [false, true] {
            for src_ok in [false, true] {
                for tgt_ok in [false, true] {
                    let id = format!("m_{edge_ok}_{src_ok}_{tgt_ok}");
                    let src = format!("s_{id}");
                    let tgt = format!("t_{id}");
                    let es = if edge_ok { "allow" } else { "deny" };
                    let ss = if src_ok { "allow" } else { "deny" };
                    let ts = if tgt_ok { "allow" } else { "deny" };
                    db.query(&format!(
                        "CREATE (:Entity {{id: '{src}', space_id: '{ss}'}})-[:LINKS {{id: '{id}', space_id: '{es}'}}]->(:Entity {{id: '{tgt}', space_id: '{ts}'}})"
                    ))
                    .unwrap();
                    hits.push(fake_hit(
                        &format!("relationship:LINKS:{id}"),
                        Some("relationship"),
                        Some(&id),
                        Some(&src),
                    ));
                    if !edge_ok {
                        expected_unauthorized_rel += 1;
                    } else if !src_ok || !tgt_ok {
                        expected_unauthorized_endpoint += 1;
                    }
                }
            }
        }
        // Missing visibility property on edge.
        db.query("CREATE (:Entity {id: 's_miss', space_id: 'allow'})-[:LINKS {id: 'm_missing'}]->(:Entity {id: 't_miss', space_id: 'allow'})")
            .unwrap();
        hits.push(fake_hit(
            "relationship:LINKS:m_missing",
            Some("relationship"),
            Some("m_missing"),
            Some("s_miss"),
        ));
        expected_unauthorized_rel += 1;

        // Non-string visibility property on edge.
        db.query("CREATE (:Entity {id: 's_num', space_id: 'allow'})-[:LINKS {id: 'm_non_str', space_id: 42}]->(:Entity {id: 't_num', space_id: 'allow'})")
            .unwrap();
        hits.push(fake_hit(
            "relationship:LINKS:m_non_str",
            Some("relationship"),
            Some("m_non_str"),
            Some("s_num"),
        ));
        expected_unauthorized_rel += 1;

        let access = QueryAccessControlContext::visibility_scope(9, "space_id", "allow");

        // Overlay check before checkpoint.
        let mut read = db.begin_read_transaction().unwrap();
        let out = read
            .rebind_relationship_search_hits(&hits, Some(&access), 32)
            .unwrap();
        assert_eq!(
            out.hits
                .iter()
                .map(|h| h.external_id.as_str())
                .collect::<Vec<_>>(),
            vec!["m_true_true_true"]
        );
        assert_eq!(
            out.report.dropped_unauthorized_relationship,
            expected_unauthorized_rel
        );
        assert_eq!(
            out.report.dropped_unauthorized_endpoint,
            expected_unauthorized_endpoint
        );
        drop(read);

        db.checkpoint().unwrap();
    }

    // Reopened canonical-base check on both DatabaseReadTransaction and EmbeddedReadSnapshot.
    let db = Database::open_with_config(&root, config).unwrap();
    let access = QueryAccessControlContext::visibility_scope(9, "space_id", "allow");
    let mut read = db.begin_read_transaction().unwrap();
    let out = read
        .rebind_relationship_search_hits(&hits, Some(&access), 32)
        .unwrap();
    assert_eq!(
        out.hits
            .iter()
            .map(|h| h.external_id.as_str())
            .collect::<Vec<_>>(),
        vec!["m_true_true_true"]
    );
    assert_eq!(
        out.report.dropped_unauthorized_relationship,
        expected_unauthorized_rel
    );
    assert_eq!(
        out.report.dropped_unauthorized_endpoint,
        expected_unauthorized_endpoint
    );
    drop(read);

    let store = EmbeddedStore::new(
        EmbeddedGraph::from_database_with_runtime_governor(
            db,
            GraphMode::ShadowReadOnly,
            test_governor(),
        ),
        None,
    );
    let handle = EmbeddedStoreHandle::new(store).unwrap();
    let emb_out = handle
        .with_bounded_read_snapshot(
            EmbeddedReadSnapshotBudget {
                max_rows: 32,
                max_payload_bytes: 64 * 1024,
            },
            |snapshot| snapshot.rebind_relationship_search_hits(&hits, Some(&access), 32),
        )
        .unwrap();
    assert_eq!(
        emb_out
            .hits
            .iter()
            .map(|h| h.external_id.as_str())
            .collect::<Vec<_>>(),
        vec!["m_true_true_true"]
    );
    assert_eq!(
        emb_out.report.dropped_unauthorized_relationship,
        expected_unauthorized_rel
    );
    assert_eq!(
        emb_out.report.dropped_unauthorized_endpoint,
        expected_unauthorized_endpoint
    );

    // Side-channel check: probing wrong `source_id` on an unauthorized edge or
    // endpoint must report unauthorized, never `dropped_stale_metadata`.
    let probe_hits = vec![
        fake_hit(
            "relationship:LINKS:m_false_true_true",
            Some("relationship"),
            Some("m_false_true_true"),
            Some("guessed_wrong"),
        ),
        fake_hit(
            "relationship:LINKS:m_true_false_true",
            Some("relationship"),
            Some("m_true_false_true"),
            Some("guessed_wrong"),
        ),
    ];
    let probe_out = handle
        .with_bounded_read_snapshot(
            EmbeddedReadSnapshotBudget {
                max_rows: 10,
                max_payload_bytes: 16 * 1024,
            },
            |snapshot| snapshot.rebind_relationship_search_hits(&probe_hits, Some(&access), 10),
        )
        .unwrap();
    assert!(probe_out.hits.is_empty());
    assert_eq!(probe_out.report.dropped_stale_metadata, 0);
    assert_eq!(probe_out.report.dropped_unauthorized_relationship, 1);
    assert_eq!(probe_out.report.dropped_unauthorized_endpoint, 1);

    let _ = std::fs::remove_dir_all(&root);
}

#[test]
fn relationship_changefeed_fences_toggle_and_v1_reopen() {
    use hawdb_storage::projection::{RelationshipChangeCapture, RelationshipChangeCaptureLimits};

    // 1. Reopening a v1 checkpoint (commit_epoch > 0, no rel section) with capture=true
    //    must advance resume_floor to checkpoint commit_epoch.
    let v1_root = unique_test_dir("hawdb_rel_v1_reopen_fence");
    let checkpoint_epoch;
    {
        let mut db = Database::open(&v1_root).unwrap();
        db.query("CREATE (:Entity {id: 'a'})-[:LINKS {id: 'pre1'}]->(:Entity {id: 'b'})")
            .unwrap();
        checkpoint_epoch = db.commit_epoch().unwrap();
        assert!(checkpoint_epoch > 0);
        db.checkpoint().unwrap();
    }
    {
        let mut db = Database::open_with_config(
            &v1_root,
            DatabaseConfig {
                capture_relationship_search_changes: true,
                ..Default::default()
            },
        )
        .unwrap();
        let status = db
            .search_projection_relationship_changefeed_status()
            .unwrap();
        assert!(status.enabled);
        assert_eq!(status.resume_floor_commit_epoch, checkpoint_epoch);
        assert!(db
            .search_projection_relationship_changes_after(0)
            .unwrap()
            .is_none());
        assert!(db
            .search_projection_relationship_changes_after(checkpoint_epoch)
            .unwrap()
            .unwrap()
            .is_empty());
        db.query("CREATE (:Entity {id: 'c'})-[:LINKS {id: 'post1'}]->(:Entity {id: 'd'})")
            .unwrap();
        let after = db
            .search_projection_relationship_changes_after(checkpoint_epoch)
            .unwrap()
            .unwrap();
        assert_eq!(after.len(), 1);
    }
    let _ = std::fs::remove_dir_all(&v1_root);

    // 2. true -> false -> commit -> true must clear stale entries, return None while
    //    disabled, and advance resume_floor past the disabled window on re-enable.
    let toggle_root = unique_test_dir("hawdb_rel_toggle_fence");
    {
        let mut db = Database::open_with_config(
            &toggle_root,
            DatabaseConfig {
                capture_relationship_search_changes: true,
                relationship_change_capture_limits: RelationshipChangeCaptureLimits::new(
                    NonZeroUsize::new(8).unwrap(),
                    NonZeroUsize::new(4096).unwrap(),
                ),
                ..Default::default()
            },
        )
        .unwrap();
        db.query("CREATE (:Entity {id: 'a'})-[:LINKS {id: 'e1'}]->(:Entity {id: 'b'})")
            .unwrap();
        let e1_epoch = db.commit_epoch().unwrap();

        db.runtime
            .get_mut()
            .unwrap()
            .store
            .set_capture_relationship_search_changes(false);
        assert!(db
            .search_projection_relationship_changes_after(0)
            .unwrap()
            .is_none());
        db.query("CREATE (:Entity {id: 'c'})-[:LINKS {id: 'e_dark'}]->(:Entity {id: 'd'})")
            .unwrap();
        let dark_epoch = db.commit_epoch().unwrap();
        assert!(dark_epoch > e1_epoch);

        db.runtime
            .get_mut()
            .unwrap()
            .store
            .set_capture_relationship_search_changes(true);
        let status = db
            .search_projection_relationship_changefeed_status()
            .unwrap();
        assert_eq!(status.resume_floor_commit_epoch, dark_epoch);
        assert!(db
            .search_projection_relationship_changes_after(e1_epoch)
            .unwrap()
            .is_none());
        assert!(db
            .search_projection_relationship_changes_after(dark_epoch)
            .unwrap()
            .unwrap()
            .is_empty());

        // Delete emits no redundant upsert id.
        db.query("MATCH ()-[r:LINKS {id: 'e1'}]->() DELETE r")
            .unwrap();
        let del_events = db
            .search_projection_relationship_changes_after(dark_epoch)
            .unwrap()
            .unwrap();
        assert_eq!(del_events.len(), 1);
        match &del_events[0].changes {
            RelationshipChangeCapture::Captured {
                upsert_rel_ids,
                delete_rel_document_ids,
                ..
            } => {
                assert!(
                    upsert_rel_ids.is_empty(),
                    "delete of existing rel should not inflate upsert_rel_ids"
                );
                assert_eq!(
                    delete_rel_document_ids,
                    &vec!["relationship:LINKS:e1".to_string()]
                );
            }
            other => panic!("expected Captured delete, got {other:?}"),
        }

        // Lowering capture limits retroactively converts retained Captured entries to RequiresRebuild.
        let mut tx = db.begin_transaction().unwrap();
        tx.query("CREATE (:Entity {id: 'r1'})-[:LINKS {id: 'l1'}]->(:Entity {id: 's1'})")
            .unwrap();
        tx.query("CREATE (:Entity {id: 'r2'})-[:LINKS {id: 'l2'}]->(:Entity {id: 's2'})")
            .unwrap();
        tx.query("CREATE (:Entity {id: 'r3'})-[:LINKS {id: 'l3'}]->(:Entity {id: 'l3t'})")
            .unwrap();
        tx.commit().unwrap();
        db.runtime
            .get_mut()
            .unwrap()
            .store
            .set_relationship_change_capture_limits(RelationshipChangeCaptureLimits::new(
                NonZeroUsize::new(1).unwrap(),
                NonZeroUsize::new(4096).unwrap(),
            ));
        let post_lower = db
            .search_projection_relationship_changes_after(dark_epoch)
            .unwrap()
            .unwrap();
        assert!(post_lower
            .iter()
            .any(|c| matches!(c.changes, RelationshipChangeCapture::RequiresRebuild { .. })));
    }
    let _ = std::fs::remove_dir_all(&toggle_root);
}

fn rel_doc_from_row(row: hawdb_executor::QueryRowRef<'_>) -> Option<SearchDocument> {
    let ext_id = row.get("id").and_then(|v| match v {
        Value::Null => None,
        other => Some(other.clone()),
    })?;
    let role = row
        .get("role")
        .and_then(|v| match v {
            Value::String(s) => Some(s.clone()),
            _ => None,
        })
        .unwrap_or_default();
    let src = row.get("src").and_then(|v| match v {
        Value::String(s) => Some(s.as_str()),
        _ => None,
    });
    let src_name = row
        .get("src_name")
        .and_then(|v| match v {
            Value::String(s) => Some(s.as_str()),
            _ => None,
        })
        .unwrap_or("");
    let dst = row.get("dst").and_then(|v| match v {
        Value::String(s) => Some(s.as_str()),
        _ => None,
    });
    let mut props = BTreeMap::new();
    props.insert("id".to_string(), ext_id);
    props.insert("role".to_string(), Value::String(role.clone()));
    build_relationship_search_document(
        "WORKS_AT",
        &props,
        None,
        RelationshipEndpoints {
            source_external_id: src,
            target_external_id: dst,
        },
        format!("works {role}"),
        format!(
            "src={} src_name={src_name} dst={} role={role}",
            src.unwrap_or(""),
            dst.unwrap_or("")
        ),
        None,
    )
    .ok()
}

fn rel_consumer_init(source: &mut DatabaseReadTransaction, index: &mut SearchIndex) -> Result<()> {
    let mapping = source.store.stable_id_mapping()?;
    let rel_type_id = source.catalog.rel_type_id("WORKS_AT");
    for rel in source.store.relationship_records_owned() {
        let rel = rel?;
        if Some(rel.rel_type) != rel_type_id {
            continue;
        }
        let src_node = source.store.node_owned(rel.source)?;
        let dst_node = source.store.node_owned(rel.target)?;
        let src_id = src_node
            .as_ref()
            .and_then(|n| n.properties.get("id"))
            .and_then(|v| match v {
                Value::String(s) => Some(s.as_str()),
                _ => None,
            });
        let src_name = src_node
            .as_ref()
            .and_then(|n| n.properties.get("name"))
            .and_then(|v| match v {
                Value::String(s) => Some(s.as_str()),
                _ => None,
            })
            .unwrap_or("");
        let dst_id = dst_node
            .as_ref()
            .and_then(|n| n.properties.get("id"))
            .and_then(|v| match v {
                Value::String(s) => Some(s.as_str()),
                _ => None,
            });
        let role = rel
            .properties
            .get("role")
            .and_then(|v| match v {
                Value::String(s) => Some(s.as_str()),
                _ => None,
            })
            .unwrap_or("");
        let stable_id = mapping.relationship_stable_ids.get(&rel.id);
        let doc = build_relationship_search_document(
            "WORKS_AT",
            &rel.properties,
            stable_id,
            RelationshipEndpoints {
                source_external_id: src_id,
                target_external_id: dst_id,
            },
            format!("works {role}"),
            format!(
                "src={} src_name={src_name} dst={} role={role}",
                src_id.unwrap_or(""),
                dst_id.unwrap_or("")
            ),
            None,
        )?;
        index.upsert(doc)?;
    }
    Ok(())
}

fn rel_consumer_delta(
    ctx: &mut crate::ProjectionMappingContext<'_, '_, '_>,
    input: crate::ProjectionMappingInput<'_>,
    _: &[u8],
) -> Result<crate::ProjectionMappingStatus> {
    match input {
        crate::ProjectionMappingInput::GraphRelationship { rel_id, .. } => {
            let rows = ctx.query_with_params(
                "MATCH (s)-[r:WORKS_AT]->(t) WHERE id(r) = $id RETURN s.id AS src, s.name AS src_name, t.id AS dst, r.id AS id, r.role AS role",
                &BTreeMap::from([("id".into(), Value::Int(rel_id as i64))]),
            )?;
            if let Some(row) = rows.output.rows.first()
                && let Some(doc) = rel_doc_from_row(row)
            {
                ctx.upsert(doc)?;
            }
        }
        crate::ProjectionMappingInput::DeleteDocument { document_id, .. } => {
            ctx.delete(document_id)?;
        }
        _ => {}
    }
    Ok(crate::ProjectionMappingStatus::Done)
}

fn rel_consumer_full(
    ctx: &mut crate::ProjectionBaselineMappingContext<'_, '_>,
    input: crate::ProjectionFullSourceItem<'_>,
) -> Result<Option<SearchDocument>> {
    let crate::ProjectionFullSourceItem::GraphRelationshipCandidate { rel_id } = input else {
        return Ok(None);
    };
    let rows = ctx.query_with_params(
        "MATCH (s)-[r:WORKS_AT]->(t) WHERE id(r) = $id RETURN s.id AS src, s.name AS src_name, t.id AS dst, r.id AS id, r.role AS role",
        &BTreeMap::from([("id".into(), Value::Int(rel_id as i64))]),
    )?;
    Ok(rows.output.rows.first().and_then(rel_doc_from_row))
}

#[test]
fn registered_consumer_replays_relationship_feed_uuid_delete_endpoint_rename_and_cursor_ahead() {
    use crate::search::SearchBaselineComparisonLimits;
    use crate::{
        PreparedReadLimits, ProjectionBaselineMappingLimits, ProjectionConsumerCatchUpConfig,
        ProjectionCoverageConfig, ProjectionCoverageStep, ProjectionFeedError,
        ProjectionFeedLimits, ProjectionMappingLimits, ProjectionSourceDurability,
        ProjectionStagingSessionStep,
    };
    use hawdb_storage::projection::{RelationshipChangeCapture, StoreStableIdMapping};

    let search_text = |consumer: &crate::SearchProjectionConsumer, query: &str| {
        consumer
            .projection()
            .index()
            .unwrap()
            .search_with_typed_options(
                query,
                None,
                SearchMode::Text,
                SearchQueryOptions {
                    limit: 10,
                    offset: 0,
                    rank_window: None,
                    fusion_weights: SearchFusionWeights::default(),
                    metadata_filters: BTreeMap::new(),
                    policy_epoch: None,
                }
                .into(),
            )
            .unwrap()
    };

    let nz = |v: usize| NonZeroUsize::new(v).unwrap();
    let catch_up_cfg = || ProjectionConsumerCatchUpConfig {
        reads: PreparedReadLimits {
            dependency_entries: nz(128),
            dependency_bytes: nz(16_384),
            statement_rows: nz(16),
            statement_payload_bytes: nz(16_384),
        },
        feed: ProjectionFeedLimits {
            items: nz(1000),
            work: nz(10_000),
            bytes: nz(65_536),
        },
        mapping: ProjectionMappingLimits {
            calls: nz(1000),
            queries: nz(1000),
            reserved_rows: nz(4000),
            reserved_payload_bytes: nz(4 << 20),
            queries_per_call: nz(1),
            input_bytes: nz(4096),
            continuation_bytes: nz(128),
        },
        sorting: Default::default(),
        task: Default::default(),
    };
    let coverage_cfg = |feed| ProjectionCoverageConfig {
        feed,
        source: Default::default(),
        mapping: ProjectionBaselineMappingLimits {
            calls: nz(1000),
            queries: nz(1000),
            reserved_rows: nz(4000),
            reserved_payload_bytes: nz(4 << 20),
            queries_per_call: nz(1),
        },
        comparison: SearchBaselineComparisonLimits {
            lookups: nz(1000),
            compressed_segment_bytes: NonZeroU64::new(65_536).unwrap(),
            expanded_segment_bytes: NonZeroU64::new(65_536).unwrap(),
            total_compressed_bytes: NonZeroU64::new(64 << 20).unwrap(),
            total_expanded_bytes: NonZeroU64::new(64 << 20).unwrap(),
        },
    };
    let run_catch_up = |db: &mut Database,
                        consumer: &mut crate::SearchProjectionConsumer,
                        def: &SearchProjectionDefinition| {
        let cfg = catch_up_cfg();
        let mut session = db
            .begin_defined_search_projection_consumer_catch_up(consumer, def, cfg.clone())
            .unwrap();
        for _ in 0..10_000 {
            if session.advance(cfg.feed, Default::default()).unwrap()
                == ProjectionStagingSessionStep::Complete
            {
                break;
            }
        }
        let mut coverage = session
            .verify_complete_source(coverage_cfg(cfg.feed))
            .unwrap();
        for _ in 0..10_000 {
            if coverage.advance(cfg.feed, Default::default()).unwrap()
                == ProjectionCoverageStep::Complete
            {
                break;
            }
        }
        let covered = coverage.finish().unwrap();
        db.publish_search_projection_consumer_covered_update(
            consumer,
            covered,
            ProjectionSourceDurability::RequireKnownDurable,
        )
        .unwrap();
    };

    let root = unique_test_dir("hawdb_rel_consumer_replay");
    let projection_dir = root.join("projection");
    let edge_uuid = hawdb_core::Uuid::from_bytes([0x5a; 16]);
    let uuid_doc_id = format!("relationship:WORKS_AT:{edge_uuid}");
    {
        let mut db = Database::open(&root).unwrap();
        db.query(
            "CREATE (:Person {id: 'alice', name: 'Alice'})-[:WORKS_AT {id: 'w1', role: 'engineer'}]->(:Org {id: 'acme'})",
        )
        .unwrap();
        // Create an edge without `properties["id"]` identified solely by its
        // persisted UUID in StoreStableIdMapping.
        db.query(
            "MATCH (p:Person {id: 'alice'}), (o:Org {id: 'acme'}) CREATE (p)-[:WORKS_AT {role: 'advisor'}]->(o)",
        )
        .unwrap();
        let uuid_rel_id = {
            let runtime = db.runtime.get().unwrap();
            runtime
                .store
                .relationship_records_owned()
                .map(Result::unwrap)
                .find(|rel| !rel.properties.contains_key("id"))
                .expect("uuid-only relationship exists")
                .id
        };
        {
            let mut runtime = db.runtime.get_mut().unwrap();
            let mut mapping = StoreStableIdMapping::default();
            mapping
                .relationship_stable_ids
                .insert(uuid_rel_id, Value::Uuid(edge_uuid));
            runtime.store.replace_stable_id_mapping(mapping).unwrap();
        }

        // Verify rebind also resolves the edge identified only by persisted UUID.
        {
            let mut tx = db.begin_read_transaction().unwrap();
            let rebound = tx
                .rebind_relationship_search_hits(
                    &[fake_hit(
                        &uuid_doc_id,
                        Some("relationship"),
                        Some(&edge_uuid.to_string()),
                        Some("alice"),
                    )],
                    None,
                    10,
                )
                .unwrap();
            assert_eq!(rebound.hits.len(), 1);
            assert_eq!(rebound.hits[0].external_id, edge_uuid.to_string());
        }

        let def = SearchProjectionDefinition::from_domains(
            SearchProjectionConsumerId::new("rel-consumer-e2e").unwrap(),
            NonZeroU64::new(1).unwrap(),
            ProjectionDomainSpec {
                node_labels: Vec::new(),
                relational_tables: Vec::new(),
                relationship_types: vec!["WORKS_AT".into()],
            },
            rel_consumer_init,
            rel_consumer_delta,
            rel_consumer_full,
        )
        .unwrap();
        let mut consumer = db
            .open_or_create_defined_search_projection_consumer(
                &def,
                &projection_dir,
                SearchProjectionConsumerOptions::new(NonZeroU64::new(1000).unwrap()),
            )
            .unwrap();

        // 1. Ahead-of-stream cursor is distinguished from a valid caught-up cursor.
        let head = db.commit_epoch().unwrap();
        let status = db
            .search_projection_relationship_changefeed_status()
            .unwrap();
        assert!(status.can_resume_after(head));
        assert!(!status.is_cursor_ahead(head));
        assert!(!status.can_resume_after(head + 1));
        assert!(status.is_cursor_ahead(head + 1));
        assert_eq!(
            db.search_projection_relationship_changes_after(head)
                .unwrap(),
            Some(Vec::new())
        );
        let ahead_err = db
            .search_projection_relationship_changes_after(head + 1)
            .unwrap_err();
        assert!(
            matches!(ahead_err, HawDBError::Semantic(_))
                && ahead_err
                    .to_string()
                    .contains("ahead of current commit epoch"),
            "expected ahead-of-stream error, got {ahead_err:?}"
        );
        assert!(db
            .runtime
            .get()
            .unwrap()
            .store
            .search_projection_relationship_changes_after(head + 1)
            .is_none());
        let feed_ahead = db.begin_prepared_projection_feed_with_relationships(
            head + 1,
            catch_up_cfg().reads,
            catch_up_cfg().feed,
            true,
        );
        assert!(
            matches!(
                feed_ahead,
                Err(ProjectionFeedError::FutureCursor {
                    requested,
                    source
                }) if requested == head + 1 && source == head
            ),
            "expected FutureCursor for ahead-of-stream feed cursor, got {feed_ahead:?}"
        );

        // Initial projection contains both w1 and the UUID-only edge.
        assert!(consumer
            .projection()
            .index()
            .unwrap()
            .document(&uuid_doc_id)
            .is_some());
        if cfg!(feature = "full-text-search") {
            let initial_hits = search_text(&consumer, "works");
            let initial_ids: BTreeSet<_> = initial_hits.hits.iter().map(|h| h.id.clone()).collect();
            assert_eq!(
                initial_ids,
                BTreeSet::from(["relationship:WORKS_AT:w1".to_string(), uuid_doc_id.clone()])
            );
        }

        // 2. Deleting the edge identified only by its persisted UUID emits a delete event
        //    and retracts its projected document through the registered consumer.
        let before_uuid_del = db.commit_epoch().unwrap();
        db.query("MATCH ()-[r:WORKS_AT {role: 'advisor'}]->() DELETE r")
            .unwrap();
        let uuid_del_events = db
            .search_projection_relationship_changes_after(before_uuid_del)
            .unwrap()
            .unwrap();
        assert_eq!(uuid_del_events.len(), 1);
        match &uuid_del_events[0].changes {
            RelationshipChangeCapture::Captured {
                upsert_rel_ids,
                delete_rel_document_ids,
                ..
            } => {
                assert!(upsert_rel_ids.is_empty());
                assert_eq!(delete_rel_document_ids, &vec![uuid_doc_id.clone()]);
            }
            other => panic!("expected Captured UUID delete, got {other:?}"),
        }

        // 3. Updating w1, creating w2, and renaming both endpoints of w1 all replay
        //    through the registered consumer without leaving stale endpoint metadata.
        db.query("MATCH ()-[r:WORKS_AT {id: 'w1'}]->() SET r.role = 'staff'")
            .unwrap();
        db.query(
            "MATCH (p:Person {id: 'alice'}), (o:Org {id: 'acme'}) CREATE (p)-[:WORKS_AT {id: 'w2', role: 'lead'}]->(o)",
        )
        .unwrap();
        let before_rename = db.commit_epoch().unwrap();
        db.query("MATCH (p:Person {id: 'alice'}) SET p.id = 'alice-v2'")
            .unwrap();
        db.query("MATCH (o:Org {id: 'acme'}) SET o.id = 'acme-v2'")
            .unwrap();
        let rename_events = db
            .search_projection_relationship_changes_after(before_rename)
            .unwrap()
            .unwrap();
        assert_eq!(
            rename_events.len(),
            2,
            "both source and target endpoint renames must emit relationship change events"
        );

        run_catch_up(&mut db, &mut consumer, &def);

        // Consumer now has w1 and w2 with updated endpoint IDs, and no longer has the deleted UUID edge.
        let index = consumer.projection().index().unwrap();
        assert!(index.document(&uuid_doc_id).is_none());
        for id in ["relationship:WORKS_AT:w1", "relationship:WORKS_AT:w2"] {
            let doc = index.document(id).unwrap();
            assert_eq!(doc.metadata["source_id"], "alice-v2");
            assert_eq!(doc.metadata["target_external_id"], "acme-v2");
        }
        if cfg!(feature = "full-text-search") {
            let after_hits = search_text(&consumer, "alice-v2");
            let after_ids: BTreeSet<_> = after_hits.hits.iter().map(|h| h.id.clone()).collect();
            assert_eq!(
                after_ids,
                BTreeSet::from([
                    "relationship:WORKS_AT:w1".to_string(),
                    "relationship:WORKS_AT:w2".to_string(),
                ])
            );
            for hit in &after_hits.hits {
                assert_eq!(hit.source_id.as_deref(), Some("alice-v2"));
            }
            // Rebinding published consumer hits against the canonical snapshot succeeds with 0 stale drops.
            {
                let mut tx = db.begin_read_transaction().unwrap();
                let rebound = tx
                    .rebind_relationship_search_hits(&after_hits.hits, None, 10)
                    .unwrap();
                assert_eq!(rebound.hits.len(), 2);
                assert_eq!(rebound.report.dropped_stale_metadata, 0);
                for entry in &rebound.hits {
                    assert_eq!(entry.source_external_id.as_deref(), Some("alice-v2"));
                    assert_eq!(entry.target_external_id.as_deref(), Some("acme-v2"));
                }
            }
            // Deleted UUID edge is absent from the consumer.
            let advisor_hits = search_text(&consumer, "advisor");
            assert!(advisor_hits.hits.is_empty());
        }

        // 4. Checkpoint so relationships live in the canonical base / out-of-core
        //    adjacency, then rename an endpoint (`id` and separately `name`) and verify catch-up + coverage.
        db.checkpoint().unwrap();
        db.query("MATCH (p:Person {id: 'alice-v2'}) SET p.id = 'alice-v3'")
            .unwrap();
        run_catch_up(&mut db, &mut consumer, &def);
        db.query("MATCH (p:Person {id: 'alice-v3'}) SET p.name = 'Alicia'")
            .unwrap();
        run_catch_up(&mut db, &mut consumer, &def);
        let index = consumer.projection().index().unwrap();
        assert!(index
            .document("relationship:WORKS_AT:w2")
            .unwrap()
            .content
            .contains("Alicia"));
        if cfg!(feature = "full-text-search") {
            let post_ckpt_hits = search_text(&consumer, "Alicia");
            assert_eq!(post_ckpt_hits.hits.len(), 2);
            for hit in &post_ckpt_hits.hits {
                assert_eq!(hit.source_id.as_deref(), Some("alice-v3"));
            }
        }

        // 5. Verify PreparedRead for `WHERE id(r) = $id` tracks the relationship
        //    and its endpoints: unrelated mutations pass, endpoint mutation conflicts.
        let w2_rel_id = {
            let runtime = db.runtime.get().unwrap();
            runtime
                .store
                .relationship_records_owned()
                .map(Result::unwrap)
                .find(|rel| rel.properties.get("id") == Some(&Value::String("w2".into())))
                .expect("w2 relationship exists")
                .id
                .0
        };
        let mut prepared = db.begin_prepared_read(catch_up_cfg().reads).unwrap();
        let rows = prepared
            .query_with_params(
                "MATCH (s)-[r:WORKS_AT]->(t) WHERE id(r) = $id RETURN s.id AS src, t.id AS dst, r.role AS role",
                &BTreeMap::from([("id".into(), Value::Int(w2_rel_id as i64))]),
            )
            .unwrap();
        assert_eq!(rows.output.rows.len(), 1);
        let deps = prepared.finish().unwrap();
        db.query("CREATE (:Unrelated {id: 'u1'})").unwrap();
        db.validate_prepared_projection_source(
            &deps,
            deps.source_epoch(),
            ProjectionSourceDurability::RequireKnownDurable,
        )
        .expect("unrelated node creation must not conflict with relationship prepared read");
        db.query("MATCH (o:Org {id: 'acme-v2'}) SET o.id = 'acme-v3'")
            .unwrap();
        assert!(
            db.validate_prepared_projection_source(
                &deps,
                deps.source_epoch(),
                ProjectionSourceDurability::RequireKnownDurable,
            )
            .is_err(),
            "endpoint mutation must invalidate relationship-ID prepared read"
        );

        // 6. Delete w1 and verify registered consumer replay retracts w1 while keeping w2.
        db.query("MATCH ()-[r:WORKS_AT {id: 'w1'}]->() DELETE r")
            .unwrap();
        run_catch_up(&mut db, &mut consumer, &def);
        let index = consumer.projection().index().unwrap();
        assert!(index.document("relationship:WORKS_AT:w1").is_none());
        let remaining = index.document("relationship:WORKS_AT:w2").unwrap();
        assert_eq!(remaining.metadata["source_id"], "alice-v3");
        assert_eq!(remaining.metadata["target_external_id"], "acme-v3");
        if cfg!(feature = "full-text-search") {
            let final_hits = search_text(&consumer, "works");
            let final_ids: Vec<_> = final_hits.hits.iter().map(|h| h.id.as_str()).collect();
            assert_eq!(final_ids, vec!["relationship:WORKS_AT:w2"]);
            let final_rebound = {
                let mut tx = db.begin_read_transaction().unwrap();
                tx.rebind_relationship_search_hits(&final_hits.hits, None, 10)
                    .unwrap()
            };
            assert_eq!(final_rebound.hits.len(), 1);
            assert_eq!(
                final_rebound.hits[0].source_external_id.as_deref(),
                Some("alice-v3")
            );
            assert_eq!(
                final_rebound.hits[0].target_external_id.as_deref(),
                Some("acme-v3")
            );
        }
    }
    let _ = std::fs::remove_dir_all(&root);
}

#[test]
fn relationship_rebind_uses_stable_uuid_when_property_id_contains_control_characters() {
    let mut db = Database::new();
    db.query_with_params(
        "CREATE (:Entity {id: 'a'})-[:LINKS {id: $id}]->(:Entity {id: 'b'})",
        &BTreeMap::from([("id".into(), Value::String("invalid\nid".into()))]),
    )
    .unwrap();
    let uuid = hawdb_core::Uuid::from_bytes([0x42; 16]);
    let document = {
        let mut runtime = db.runtime.get_mut().unwrap();
        let edge = runtime
            .store
            .relationship_records_owned()
            .next()
            .unwrap()
            .unwrap();
        let mut mapping = hawdb_storage::projection::StoreStableIdMapping::default();
        mapping
            .relationship_stable_ids
            .insert(edge.id, Value::Uuid(uuid));
        runtime.store.replace_stable_id_mapping(mapping).unwrap();
        build_relationship_search_document(
            "LINKS",
            &edge.properties,
            Some(&Value::Uuid(uuid)),
            RelationshipEndpoints::default(),
            "edge",
            "a links b",
            None,
        )
        .unwrap()
    };
    assert_eq!(document.id, format!("relationship:LINKS:{uuid}"));
    let mut tx = db.begin_read_transaction().unwrap();
    let result = tx
        .rebind_relationship_search_hits(
            &[fake_hit(
                &document.id,
                Some("relationship"),
                Some(&uuid.to_string()),
                Some("a"),
            )],
            None,
            1,
        )
        .unwrap();
    assert_eq!(result.hits.len(), 1);
    assert_eq!(result.hits[0].external_id, uuid.to_string());
}
