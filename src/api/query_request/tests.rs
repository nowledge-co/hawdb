// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

use super::*;
use crate::{
    Database, DecayTerm, MissingScoringFeature, ScoreFeature, ScoringCombination, ScoringSpec,
    ScoringTerm,
};

pub(super) const QUERY: &str = "MATCH (m:Memory) WHERE m.kind = $kind RETURN m.id AS id, m.seed AS score, m.importance AS importance, m.created AS created ORDER BY id";

#[test]
fn snapshot_request_collects_compact_rows_with_owned_result_accounting() {
    let mut database = Database::new();
    let parameters = BTreeMap::from([(
        "rows".into(),
        Value::List(
            (0..2_048)
                .map(|id| {
                    Value::Map(BTreeMap::from([
                        ("id".into(), Value::Int(id)),
                        ("title".into(), Value::String("payload".into())),
                    ]))
                })
                .collect(),
        ),
    )]);
    database
        .query_with_params(
            "UNWIND $rows AS row CREATE (:Sample {id: row.id, title: row.title})",
            &parameters,
        )
        .unwrap();
    let mut snapshot = database.begin_read_transaction().unwrap();
    let request = QueryRequest::new(
        "MATCH (n:Sample) RETURN n.id AS id, n.title AS title, n.absent AS missing",
    )
    .with_output_limits(QueryStreamOptions {
        max_rows: Some(2_048),
        max_payload_bytes: Some(256 * 1_024),
    });
    let compact = snapshot.query_request_profiled(request).unwrap();
    assert_eq!(compact.output.rows.len(), 2_048);
    let mut ids = std::collections::BTreeSet::new();
    for row in &compact.output.rows {
        let Some(Value::Int(id)) = row.get("id") else {
            panic!("missing integer id")
        };
        assert!((0..2_048).contains(id));
        assert!(ids.insert(*id));
        assert_eq!(row.get("title"), Some(&Value::String("payload".into())));
        assert_eq!(row.get("missing"), Some(&Value::Null));
    }
    let mut delivered = 0;
    let streamed = snapshot
        .query_request_streaming(request, |row| {
            assert_eq!(compact.output.rows[delivered], row);
            delivered += 1;
            Ok(())
        })
        .unwrap();
    assert_eq!(delivered, 2_048);
    let owned_memory = &compact.execution_profile.pipeline_memory_report;
    let stream_memory = &streamed.execution_profile.pipeline_memory_report;
    assert!(owned_memory.query_memory_completion_bytes > 0);
    assert_eq!(stream_memory.query_memory_completion_bytes, 0);
    assert!(owned_memory.query_memory_peak_bytes < stream_memory.query_memory_peak_bytes);
    assert_eq!(
        owned_memory.output_payload_bytes,
        stream_memory.output_payload_bytes
    );

    for limits in [
        QueryStreamOptions {
            max_rows: Some(2_047),
            max_payload_bytes: Some(256 * 1_024),
        },
        QueryStreamOptions {
            max_rows: Some(2_048),
            max_payload_bytes: Some(1),
        },
    ] {
        assert!(snapshot
            .query_request(request.with_output_limits(limits))
            .is_err());
    }
    assert_eq!(snapshot.query_request(request).unwrap().rows.len(), 2_048);
}

pub(super) fn fixture() -> Database {
    let mut database = Database::new_with_config(crate::DatabaseConfig {
        runtime_capabilities: hawdb_core::RuntimeCapabilities::default().with(
            hawdb_core::RuntimeCapability::AccessControl,
            cfg!(feature = "acl"),
        ),
        ..crate::DatabaseConfig::default()
    });
    for statement in [
        "CREATE (:Memory {id: 'early', kind: 'x', seed: 1.0, importance: 0.1, created: 1000, space_id: 'a'})",
        "CREATE (:Memory {id: 'late', kind: 'x', seed: 0.2, importance: 1.0, created: 2000, space_id: 'b'})",
        "CREATE (:Memory {id: 'other', kind: 'y', seed: 0.8, importance: 0.8, created: 1000, space_id: 'a'})",
    ] {
        database.query(statement).unwrap();
    }
    database
}

pub(super) fn parameters(kind: &str) -> BTreeMap<String, Value> {
    BTreeMap::from([("kind".into(), Value::String(kind.into()))])
}

pub(super) fn scoring(
    combination: ScoringCombination,
    search: f64,
    importance: f64,
) -> ScoringRequest {
    ScoringRequest::new(
        ScoringProgram::new(
            combination,
            MissingScoringFeature::Reject,
            ScoringSpec {
                terms: vec![
                    ScoringTerm {
                        feature: ScoreFeature::SearchScore,
                        weight: search,
                    },
                    ScoringTerm {
                        feature: ScoreFeature::NodeProperty("importance".into()),
                        weight: importance,
                    },
                ],
                decay: vec![DecayTerm {
                    feature: ScoreFeature::TimestampProperty("created".into()),
                    half_life: 1.0,
                    min_factor: 0.0,
                }],
            },
        )
        .unwrap(),
        "score",
        1,
    )
    .unwrap()
}

#[test]
fn ordinary_scoring_rebinds_coefficients_clock_and_query_parameters_on_cache_hits() {
    let mut database = fixture();
    let x = parameters("x");
    let first =
        scoring(ScoringCombination::WeightedSum, 1.0, 0.0).with_reference_time_millis(1_000);
    let before = database.plan_cache_stats().unwrap();
    let output = database
        .query_request(
            QueryRequest::new(QUERY)
                .with_params(&x)
                .with_scoring(&first),
        )
        .unwrap();
    assert_eq!(output.rows.len(), 1);
    assert_eq!(
        output.rows[0].get("id"),
        Some(&Value::String("early".into()))
    );
    assert_eq!(
        output.rows[0].get(SCORING_RERANK_SCORE_COLUMN),
        Some(&Value::Float(1.0))
    );
    let after_first = database.plan_cache_stats().unwrap();
    assert_eq!(after_first.misses, before.misses + 1);

    let rebound =
        scoring(ScoringCombination::WeightedSum, 0.0, 1.0).with_reference_time_millis(2_000);
    let output = database
        .query_request(
            QueryRequest::new(QUERY)
                .with_params(&x)
                .with_scoring(&rebound),
        )
        .unwrap();
    assert_eq!(
        output.rows[0].get("id"),
        Some(&Value::String("late".into()))
    );
    assert_eq!(
        output.rows[0].get(SCORING_RERANK_SCORE_COLUMN),
        Some(&Value::Float(1.0))
    );
    assert_eq!(
        database.plan_cache_stats().unwrap().hits,
        after_first.hits + 1
    );

    let y = parameters("y");
    let output = database
        .query_request(
            QueryRequest::new(QUERY)
                .with_params(&y)
                .with_scoring(&rebound),
        )
        .unwrap();
    assert_eq!(
        output.rows[0].get("id"),
        Some(&Value::String("other".into()))
    );
    let Some(Value::Float(score)) = output.rows[0].get(SCORING_RERANK_SCORE_COLUMN) else {
        panic!("missing combined score")
    };
    assert_eq!(score.to_bits(), 0.4f64.to_bits());
    assert_eq!(
        database.plan_cache_stats().unwrap().hits,
        after_first.hits + 2
    );

    let explain = database
        .query_request(
            QueryRequest::new(&format!("EXPLAIN {QUERY}"))
                .with_params(&y)
                .with_scoring(&rebound),
        )
        .unwrap();
    let rendered = format!("{:?}", explain.rows[0]);
    assert!(rendered.contains("ScoringProgramExec"), "{rendered}");
    assert!(rendered.contains("WeightedSum"), "{rendered}");
    assert!(rendered.contains("weight: 0.0"), "{rendered}");
    let Some(Value::Map(cost)) = explain.rows[0].get("selected_plan_cost") else {
        panic!("missing scoring plan cost")
    };
    assert_eq!(cost.get("estimated_rows"), Some(&Value::Int(1)));
    assert!(matches!(cost.get("cost"), Some(Value::Int(value)) if *value > 0));
    let Some(Value::List(cardinalities)) = explain.rows[0].get("operator_cardinalities") else {
        panic!("missing scoring cardinalities")
    };
    let scoring_estimate = cardinalities.iter().find_map(|value| match value {
        Value::Map(estimate)
            if estimate.get("operator") == Some(&Value::String("ScoringProgramExec".into())) =>
        {
            Some(estimate)
        }
        _ => None,
    });
    assert_eq!(
        scoring_estimate.and_then(|estimate| estimate.get("estimated_rows")),
        Some(&Value::Int(1))
    );
}

#[test]
fn ordinary_scoring_cache_separates_programs_from_each_other_and_unscored_queries() {
    let mut database = fixture();
    let params = parameters("x");
    let sum = scoring(ScoringCombination::WeightedSum, 2.0, 1.0).with_reference_time_millis(2_000);
    let product =
        scoring(ScoringCombination::WeightedProduct, 2.0, 1.0).with_reference_time_millis(2_000);
    let before = database.plan_cache_stats().unwrap();
    let sum_rows = database
        .query_request(
            QueryRequest::new(QUERY)
                .with_params(&params)
                .with_scoring(&sum),
        )
        .unwrap();
    assert_eq!(
        sum_rows.rows[0].get("id"),
        Some(&Value::String("late".into()))
    );
    let product_rows = database
        .query_request(
            QueryRequest::new(QUERY)
                .with_params(&params)
                .with_scoring(&product),
        )
        .unwrap();
    assert_eq!(
        product_rows.rows[0].get("id"),
        Some(&Value::String("early".into()))
    );
    let ordinary = database.query_with_params(QUERY, &params).unwrap();
    assert_eq!(ordinary.rows.len(), 2);
    assert!(ordinary
        .rows
        .iter()
        .all(|row| row.get(SCORING_RERANK_SCORE_COLUMN).is_none()));
    assert_eq!(
        database.plan_cache_stats().unwrap().misses,
        before.misses + 3
    );
}

#[test]
fn ordinary_scoring_preserves_only_explicit_candidate_windows_and_rejects_writes() {
    let mut database = fixture();
    let params = parameters("x");
    let score =
        scoring(ScoringCombination::WeightedSum, 0.0, 1.0).with_reference_time_millis(2_000);
    let query = "MATCH (m:Memory) WHERE m.kind = $kind RETURN m.id AS id, m.seed AS score, m.importance AS importance, m.created AS created ORDER BY score DESC LIMIT 1";
    assert!(matches!(
        database.query_request(
            QueryRequest::new(query)
                .with_params(&params)
                .with_scoring(&score)
        ),
        Err(HawDBError::Semantic(_))
    ));
    let windowed = score.clone().with_candidate_window();
    let output = database
        .query_request(
            QueryRequest::new(query)
                .with_params(&params)
                .with_scoring(&windowed),
        )
        .unwrap();
    assert_eq!(
        output.rows[0].get("id"),
        Some(&Value::String("early".into()))
    );
    assert!(matches!(
        database.query_request(
            QueryRequest::new(query)
                .with_params(&params)
                .with_scoring(&score)
        ),
        Err(HawDBError::Semantic(_))
    ));
    assert!(matches!(
        database.query_request(
            QueryRequest::new("CREATE (:Memory {id: 'rejected'})").with_scoring(&score)
        ),
        Err(HawDBError::Semantic(_))
    ));
    assert!(database
        .query("MATCH (m:Memory) WHERE m.id = 'rejected' RETURN m.id AS id")
        .unwrap()
        .rows
        .is_empty());
}

#[test]
fn snapshot_scoring_preserves_authorization_and_validated_budget_cancellation() {
    let database = fixture();
    let mut snapshot = database.begin_read_transaction().unwrap();
    let params = parameters("x");
    let score =
        scoring(ScoringCombination::WeightedSum, 0.0, 1.0).with_reference_time_millis(2_000);
    let access = QueryAccessControlContext::visibility_scope(7, "space_id", "a");
    let request = QueryRequest::new(QUERY)
        .with_params(&params)
        .with_scoring(&score);
    #[cfg(feature = "acl")]
    let request = request.with_access_control(&access);
    #[cfg(not(feature = "acl"))]
    assert!(matches!(
        snapshot.query_request(request.with_access_control(&access)),
        Err(HawDBError::CapabilityUnavailable { .. })
    ));
    let output = snapshot.query_request(request).unwrap();
    assert_eq!(output.rows.len(), 1);
    #[cfg(feature = "acl")]
    assert_eq!(
        output.rows[0].get("id"),
        Some(&Value::String("early".into()))
    );

    let mut delivered = 0;
    let result = snapshot.query_request_streaming(
        request.with_output_limits(QueryStreamOptions {
            max_rows: Some(1),
            max_payload_bytes: Some(1),
        }),
        |_| {
            delivered += 1;
            Ok(())
        },
    );
    assert!(result.is_err());
    assert_eq!(
        delivered, 0,
        "validate result payload before the consumer boundary"
    );

    let two = ScoringRequest::new(score.program().clone(), "score", 2)
        .unwrap()
        .with_reference_time_millis(2_000);
    let result = snapshot.query_request_streaming(
        QueryRequest::new(QUERY)
            .with_params(&params)
            .with_scoring(&two)
            .with_output_limits(QueryStreamOptions {
                max_rows: Some(1),
                max_payload_bytes: None,
            }),
        |_| {
            delivered += 1;
            Ok(())
        },
    );
    assert!(
        result.is_err(),
        "output caps must reject rather than truncate scoring K"
    );
    assert_eq!(delivered, 0);

    let token = hawdb_core::RuntimeCancellationToken::new();
    let context = hawdb_core::RuntimeTaskContext::without_deadline(token.clone());
    token.cancel();
    let result = snapshot.query_request_streaming(request.with_task_context(&context), |_| {
        delivered += 1;
        Ok(())
    });
    assert!(result.is_err());
    assert_eq!(delivered, 0, "cancelled scoring requests deliver no rows");
}

#[test]
fn snapshot_scoring_explain_rebinds_and_analyze_obeys_request_boundaries() {
    let database = fixture();
    let mut snapshot = database.begin_read_transaction().unwrap();
    let params = parameters("x");
    let score =
        scoring(ScoringCombination::WeightedSum, 1.0, 0.0).with_reference_time_millis(1_000);
    let cypher = format!("EXPLAIN {QUERY}");
    let request = QueryRequest::new(&cypher)
        .with_params(&params)
        .with_scoring(&score);
    let output = snapshot.query_request(request).unwrap();
    let rendered = format!("{:?}", output.rows[0]);
    assert!(rendered.contains("ScoringProgramExec"), "{rendered}");
    assert!(
        rendered.contains("reference_time_millis=1000"),
        "{rendered}"
    );
    let before = snapshot.plan_cache_stats();
    let rebound =
        scoring(ScoringCombination::WeightedSum, 0.0, 1.0).with_reference_time_millis(2_000);
    let output = snapshot
        .query_request(request.with_scoring(&rebound))
        .unwrap();
    let rendered = format!("{:?}", output.rows[0]);
    assert!(
        rendered.contains("reference_time_millis=2000"),
        "{rendered}"
    );
    assert!(rendered.contains("weight: 0.0"), "{rendered}");
    assert_eq!(snapshot.plan_cache_stats().hits, before.hits + 1);

    let cypher = format!("EXPLAIN ANALYZE {QUERY}");
    let request = QueryRequest::new(&cypher)
        .with_params(&params)
        .with_scoring(&rebound);
    let output = snapshot.query_request(request).unwrap();
    assert_eq!(output.rows[0].get("row_count"), Some(&Value::Int(1)));
    assert!(snapshot
        .query_request(request.with_output_limits(QueryStreamOptions {
            max_rows: Some(1),
            max_payload_bytes: Some(1),
        }))
        .is_err());
    let token = hawdb_core::RuntimeCancellationToken::new();
    let context = hawdb_core::RuntimeTaskContext::without_deadline(token.clone());
    token.cancel();
    assert!(snapshot
        .query_request(request.with_task_context(&context))
        .is_err());
}

fn assert_explain_report_limit(snapshot: bool, analyze: bool, payload: bool) {
    let mut database = fixture();
    let params = parameters("x");
    // K=0 leaves no data output, so ANALYZE must fail on its report alone.
    let program = scoring(ScoringCombination::WeightedSum, 1.0, 0.0)
        .program()
        .clone();
    let scoring = ScoringRequest::new(program, "score", 0)
        .unwrap()
        .with_reference_time_millis(2_000);
    let cypher = format!("EXPLAIN {}{QUERY}", if analyze { "ANALYZE " } else { "" });
    let request = QueryRequest::new(&cypher)
        .with_params(&params)
        .with_scoring(&scoring);
    let limits = QueryStreamOptions {
        max_rows: (!payload).then_some(0),
        max_payload_bytes: payload.then_some(1),
    };
    let result = if snapshot {
        let mut transaction = database.begin_read_transaction().unwrap();
        let output = transaction.query_request(request).unwrap();
        assert_eq!(output.rows.len(), 1);
        assert!(output.payload_bytes() > 1);
        if analyze {
            assert_eq!(output.rows[0].get("row_count"), Some(&Value::Int(0)));
        }
        transaction.query_request(request.with_output_limits(limits))
    } else {
        let output = database.query_request(request).unwrap();
        assert_eq!(output.rows.len(), 1);
        assert!(output.payload_bytes() > 1);
        if analyze {
            assert_eq!(output.rows[0].get("row_count"), Some(&Value::Int(0)));
        }
        database.query_request(request.with_output_limits(limits))
    };
    let expected = if payload {
        (crate::ReadBudgetResource::PayloadBytes, 1)
    } else {
        (crate::ReadBudgetResource::Rows, 0)
    };
    assert!(
        matches!(result, Err(HawDBError::ReadBudgetExceeded(cause))
            if (cause.resource, cause.limit) == expected),
        "report bypassed its output limit: snapshot={snapshot}, analyze={analyze}, payload={payload}"
    );
}

#[test]
fn database_explain_respects_final_report_rows() {
    assert_explain_report_limit(false, false, false);
}

#[test]
fn database_explain_respects_final_report_payload() {
    assert_explain_report_limit(false, false, true);
}

#[test]
fn database_explain_analyze_respects_final_report_rows() {
    assert_explain_report_limit(false, true, false);
}

#[test]
fn database_explain_analyze_respects_final_report_payload() {
    assert_explain_report_limit(false, true, true);
}

#[test]
fn snapshot_explain_respects_final_report_rows() {
    assert_explain_report_limit(true, false, false);
}

#[test]
fn snapshot_explain_respects_final_report_payload() {
    assert_explain_report_limit(true, false, true);
}

#[test]
fn snapshot_explain_analyze_respects_final_report_rows() {
    assert_explain_report_limit(true, true, false);
}

#[test]
fn snapshot_explain_analyze_respects_final_report_payload() {
    assert_explain_report_limit(true, true, true);
}

fn assert_session_explain_report_limit(analyze: bool, payload: bool) {
    let mut database = fixture();
    // No inner data rows: only the session's final report can exceed caps.
    let cypher = format!(
        "EXPLAIN {}MATCH (m:Memory) WHERE m.kind = 'missing' RETURN m.id AS id",
        if analyze { "ANALYZE " } else { "" }
    );
    let output = database.session().query(&cypher).unwrap();
    assert_eq!(output.rows.len(), 1);
    assert!(output.payload_bytes() > 1);
    if analyze {
        assert_eq!(output.rows[0].get("row_count"), Some(&Value::Int(0)));
    }
    database.config.max_read_result_rows = (!payload).then_some(0);
    database.config.max_read_result_payload_bytes = payload.then_some(1);
    if !payload {
        assert_eq!(database.session().query(&cypher).unwrap().rows.len(), 1);
        return;
    }
    let expected = (crate::ReadBudgetResource::PayloadBytes, 1);
    assert!(
        matches!(database.session().query(&cypher), Err(HawDBError::ReadBudgetExceeded(cause))
            if (cause.resource, cause.limit) == expected),
        "session report bypassed its configured output limit: analyze={analyze}, payload={payload}"
    );
}

#[test]
fn session_explain_zero_row_setting_is_unlimited() {
    assert_session_explain_report_limit(false, false);
}

#[test]
fn session_explain_respects_final_report_payload() {
    assert_session_explain_report_limit(false, true);
}

#[test]
fn session_explain_analyze_zero_row_setting_is_unlimited() {
    assert_session_explain_report_limit(true, false);
}

#[test]
fn session_explain_analyze_respects_final_report_payload() {
    assert_session_explain_report_limit(true, true);
}

#[test]
fn ordinary_scoring_supports_native_temporals_transforms_stability_and_cache_rebind() {
    use crate::{StabilityModulator, TermTransform, TimestampIntUnit};

    let mut database = Database::new();
    for statement in [
        "CREATE (:Memory {id: 'stable', seed: 1.0, hits: 100, created: datetime('2026-01-01T00:00:00Z'), created_sec: 1767225600, created_ns: 1767225600000000000})",
        "CREATE (:Memory {id: 'volatile', seed: 1.0, hits: 0, created: datetime('2026-01-01T00:00:00Z'), created_sec: 1767225600, created_ns: 1767225600000000000})",
        "CREATE (:Memory {id: 'local_dt', seed: 1.0, hits: 0, created: localdatetime('2026-01-01T00:00:00'), created_sec: 1767225600, created_ns: 1767225600000000000})",
        "CREATE (:Memory {id: 'date_only', seed: 1.0, hits: 0, created: date('2026-01-01'), created_sec: 1767225600, created_ns: 1767225600000000000})",
    ] {
        database.query(statement).unwrap();
    }
    let ref_dt = hawdb_core::temporal::parse_datetime("2026-01-02T00:00:00Z").unwrap();
    let ref_ms = (ref_dt.unix_timestamp_nanos().div_euclid(1_000_000)) as u64;
    let query = "MATCH (m:Memory) RETURN m.id AS id, m.seed AS score, m.hits AS hits, m.created AS created, m.created_sec AS created_sec, m.created_ns AS created_ns ORDER BY id";

    let build = |pivot: f64, gain: f64, min_scale: f64, max_scale: f64| {
        ScoringRequest::new(
            ScoringProgram::new(
                ScoringCombination::WeightedSum,
                MissingScoringFeature::Reject,
                ScoringSpec {
                    terms: vec![ScoringTerm {
                        weight: 1.0,
                        feature: ScoreFeature::SearchScore,
                    }],
                    decay: vec![DecayTerm {
                        feature: ScoreFeature::TimestampProperty("created".into()),
                        half_life: 86_400.0,
                        min_factor: 0.0,
                    }],
                },
            )
            .unwrap()
            .with_term_transform(0, TermTransform::Saturating { pivot })
            .unwrap()
            .with_decay_stability(
                0,
                StabilityModulator {
                    stability_property: "hits".into(),
                    transform: TermTransform::Log1p,
                    gain,
                    min_scale,
                    max_scale,
                },
            )
            .unwrap(),
            "score",
            4,
        )
        .unwrap()
        .with_reference_time_millis(ref_ms)
    };

    let score_of = |row: &crate::QueryRow| match row.get(SCORING_RERANK_SCORE_COLUMN) {
        Some(Value::Float(score)) => *score,
        other => panic!("expected float score, got {other:?}"),
    };
    let expected_first_stable =
        (1.0 / (1.0 + 1.0)) * 0.5_f64.powf(1.0 / (1.0 + 1.0 * 100.0_f64.ln_1p()).clamp(0.5, 4.0));
    let expected_first_unboosted = 0.5 * 0.5_f64;

    let first = build(1.0, 1.0, 0.5, 4.0);
    let before = database.plan_cache_stats().unwrap();
    let output = database
        .query_request(QueryRequest::new(query).with_scoring(&first))
        .unwrap();
    assert_eq!(output.rows.len(), 4);
    assert_eq!(
        output.rows[0].get("id"),
        Some(&Value::String("stable".into()))
    );
    assert_eq!(
        score_of(&output.rows[0]).to_bits(),
        expected_first_stable.to_bits()
    );
    // DateTime, LocalDateTime, and Date at 2026-01-01T00:00:00Z with hits=0 all age by exactly 1 day.
    for row_index in 1..output.rows.len() {
        assert_eq!(
            score_of(&output.rows[row_index]).to_bits(),
            expected_first_unboosted.to_bits()
        );
    }
    let after_first = database.plan_cache_stats().unwrap();
    assert_eq!(after_first.misses, before.misses + 1);

    // Changing only coefficients hits the Database plan cache and updates EXPLAIN output.
    let rebound = build(3.0, 2.0, 0.25, 8.0);
    let expected_rebound_stable =
        (1.0 / (1.0 + 3.0)) * 0.5_f64.powf(1.0 / (1.0 + 2.0 * 100.0_f64.ln_1p()).clamp(0.25, 8.0));
    let db_rebound = database
        .query_request(QueryRequest::new(query).with_scoring(&rebound))
        .unwrap();
    assert_eq!(
        db_rebound.rows[0].get("id"),
        Some(&Value::String("stable".into()))
    );
    assert_eq!(
        score_of(&db_rebound.rows[0]).to_bits(),
        expected_rebound_stable.to_bits()
    );
    let after_rebound = database.plan_cache_stats().unwrap();
    assert_eq!(after_rebound.hits, after_first.hits + 1);

    // Snapshot uses its own plan cache and produces bit-identical rebound scores.
    let mut snapshot = database.begin_read_transaction().unwrap();
    let snap_before = snapshot.plan_cache_stats();
    let snap_out = snapshot
        .query_request(QueryRequest::new(query).with_scoring(&rebound))
        .unwrap();
    assert_eq!(
        score_of(&snap_out.rows[0]).to_bits(),
        expected_rebound_stable.to_bits()
    );
    assert_eq!(snapshot.plan_cache_stats().misses, snap_before.misses + 1);
    drop(snapshot);

    let explain = database
        .query_request(QueryRequest::new(&format!("EXPLAIN {query}")).with_scoring(&rebound))
        .unwrap();
    let rendered = format!("{:?}", explain.rows[0]);
    assert!(rendered.contains("pivot: 3.0"), "{rendered}");
    assert!(rendered.contains("gain: 2.0"), "{rendered}");

    // Changing transform kind misses the plan cache and changes the exact score.
    let log_kind = ScoringRequest::new(
        ScoringProgram::new(
            ScoringCombination::WeightedSum,
            MissingScoringFeature::Reject,
            ScoringSpec {
                terms: vec![ScoringTerm {
                    weight: 1.0,
                    feature: ScoreFeature::SearchScore,
                }],
                decay: vec![DecayTerm {
                    feature: ScoreFeature::TimestampProperty("created".into()),
                    half_life: 86_400.0,
                    min_factor: 0.0,
                }],
            },
        )
        .unwrap()
        .with_term_transform(0, TermTransform::Log1p)
        .unwrap()
        .with_decay_stability(
            0,
            StabilityModulator {
                stability_property: "hits".into(),
                transform: TermTransform::Log1p,
                gain: 1.0,
                min_scale: 0.5,
                max_scale: 4.0,
            },
        )
        .unwrap(),
        "score",
        4,
    )
    .unwrap()
    .with_reference_time_millis(ref_ms);
    let before_kind = database.plan_cache_stats().unwrap();
    let log_out = database
        .query_request(QueryRequest::new(query).with_scoring(&log_kind))
        .unwrap();
    let expected_log_stable =
        1.0_f64.ln_1p() * 0.5_f64.powf(1.0 / (1.0 + 1.0 * 100.0_f64.ln_1p()).clamp(0.5, 4.0));
    assert_eq!(
        score_of(&log_out.rows[0]).to_bits(),
        expected_log_stable.to_bits()
    );
    let after_kind = database.plan_cache_stats().unwrap();
    assert_eq!(after_kind.misses, before_kind.misses + 1);

    let unit_sec = ScoringRequest::new(
        ScoringProgram::new(
            ScoringCombination::WeightedSum,
            MissingScoringFeature::Reject,
            ScoringSpec {
                terms: vec![ScoringTerm {
                    weight: 1.0,
                    feature: ScoreFeature::SearchScore,
                }],
                decay: vec![DecayTerm {
                    feature: ScoreFeature::TimestampProperty("created_sec".into()),
                    half_life: 86_400.0,
                    min_factor: 0.0,
                }],
            },
        )
        .unwrap()
        .with_int_timestamp_unit("created_sec", TimestampIntUnit::Seconds)
        .unwrap(),
        "score",
        4,
    )
    .unwrap()
    .with_reference_time_millis(ref_ms);
    let sec_out = database
        .query_request(QueryRequest::new(query).with_scoring(&unit_sec))
        .unwrap();
    let after_sec = database.plan_cache_stats().unwrap();
    assert_eq!(after_sec.misses, after_kind.misses + 1);
    assert_eq!(score_of(&sec_out.rows[0]).to_bits(), 0.5_f64.to_bits());

    // Changing only the integer unit on the same property must miss the plan cache.
    let same_prop_millis = ScoringRequest::new(
        ScoringProgram::new(
            ScoringCombination::WeightedSum,
            MissingScoringFeature::Reject,
            ScoringSpec {
                terms: vec![ScoringTerm {
                    weight: 1.0,
                    feature: ScoreFeature::SearchScore,
                }],
                decay: vec![DecayTerm {
                    feature: ScoreFeature::TimestampProperty("created_sec".into()),
                    half_life: 86_400.0,
                    min_factor: 0.0,
                }],
            },
        )
        .unwrap()
        .with_int_timestamp_unit("created_sec", TimestampIntUnit::Millis)
        .unwrap(),
        "score",
        4,
    )
    .unwrap()
    .with_reference_time_millis(ref_ms);
    let millis_out = database
        .query_request(QueryRequest::new(query).with_scoring(&same_prop_millis))
        .unwrap();
    let after_millis = database.plan_cache_stats().unwrap();
    assert_eq!(after_millis.misses, after_sec.misses + 1);
    assert!(score_of(&millis_out.rows[0]) < 0.01);

    let unit_ns = ScoringRequest::new(
        ScoringProgram::new(
            ScoringCombination::WeightedSum,
            MissingScoringFeature::Reject,
            ScoringSpec {
                terms: vec![ScoringTerm {
                    weight: 1.0,
                    feature: ScoreFeature::SearchScore,
                }],
                decay: vec![DecayTerm {
                    feature: ScoreFeature::TimestampProperty("created_ns".into()),
                    half_life: 86_400.0,
                    min_factor: 0.0,
                }],
            },
        )
        .unwrap()
        .with_int_timestamp_unit("created_ns", TimestampIntUnit::Nanos)
        .unwrap(),
        "score",
        4,
    )
    .unwrap()
    .with_reference_time_millis(ref_ms);
    let ns_out = database
        .query_request(QueryRequest::new(query).with_scoring(&unit_ns))
        .unwrap();
    assert_eq!(score_of(&ns_out.rows[0]).to_bits(), 0.5_f64.to_bits());
}
