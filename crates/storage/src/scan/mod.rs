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

use crate::{NodeRecord, RelRecord};

mod cursor;
mod manifest;
mod predicate;
mod reader;
mod scheduler;
mod summary;

pub use cursor::CandidateCursor;
#[doc(hidden)]
pub use hawdb_storage_contracts::scan_pruning_report_value;
pub use hawdb_storage_contracts::{
    GraphScanControl, ScanPruningReport, ScanPruningStrategy, ScanPruningTargetKind,
};
pub use manifest::{
    PersistedScanSegment, PlannedScanSegment, ReadySegmentScan, ScanSegmentAccessPlan,
    ScanSegmentFallback, ScanSegmentManifest, ScanSegmentManifestError, SegmentPayloadRange,
};
pub use predicate::{PruningDecision, PruningReason, RangeBound, ScanPredicate, SegmentPruner};
pub(crate) use reader::{CheckpointRangeReadError, CheckpointRangeReadProgress};
pub use reader::{
    FileSegmentRangeReader, SegmentRangeRead, SegmentRangeReader, SegmentReadControl,
    SegmentReadError, SegmentReadExecutionError, SegmentReadExecutionReport, SegmentReadExecutor,
    SegmentReadPayload, SegmentReadPool, SegmentReadPoolError,
};
pub use scheduler::{SegmentReadRange, SegmentReadSchedule, SegmentReadScheduler, SegmentReadWave};
pub use summary::{
    DateMinMax, DateTimeMinMax, DateTimeUtcMinMax, EnumDictionaryStats, FieldSummary,
    LocalDateTimeMinMax, LocalTimeMinMax, MembershipFilterSummary, MembershipVerdict,
    NumericMinMax, ScanScalar, SegmentSummary, TemporalZoneMap,
};

#[derive(Debug, Clone)]
pub struct ScanPrunedNodeScan<'a> {
    pub nodes: Vec<&'a NodeRecord>,
    pub report: ScanPruningReport,
}

#[doc(hidden)]
#[derive(Debug, Clone)]
pub struct ScanSharedPrunedNodeScan<'a> {
    pub nodes: Vec<&'a crate::cow::CowSegment<NodeRecord>>,
    pub report: ScanPruningReport,
}

#[derive(Debug, Clone)]
pub struct ScanPrunedRelationshipScan<'a> {
    pub relationships: Vec<&'a RelRecord>,
    pub report: ScanPruningReport,
}

#[cfg(test)]
mod tests {
    use super::*;
    use hawdb_core::Value;
    use roaring::RoaringTreemap;

    #[test]
    fn target_kind_has_stable_storage_name() {
        assert_eq!(ScanPruningTargetKind::Node.as_str(), "node");
        assert_eq!(ScanPruningTargetKind::Relationship.as_str(), "relationship");
    }

    #[test]
    fn segment_pruning_skips_disjoint_numeric_range_before_payload_open() {
        let mut summary = SegmentSummary::new(7, 100);
        summary.insert_field(
            "importance",
            FieldSummary::new(100)
                .with_numeric_min_max(0.1, 0.8)
                .unwrap(),
        );

        let decision = SegmentPruner::new(&summary).evaluate(&ScanPredicate::Range {
            property: "importance".to_string(),
            lower: Some(RangeBound::exclusive(Value::Float(0.9))),
            upper: None,
        });

        assert!(matches!(
            decision,
            PruningDecision::Skip {
                reason: PruningReason::RangeDisjoint
            }
        ));
        assert!(!decision.should_open_payload());
    }

    #[test]
    fn exact_unique_lookup_produces_bounded_candidate_cursor() {
        let mut ids = RoaringTreemap::new();
        ids.insert(42);
        let mut summary = SegmentSummary::new(8, 100);
        summary.insert_field(
            "id",
            FieldSummary::new(100).with_exact_value(Value::String("memory-42".to_string()), ids),
        );

        let decision = SegmentPruner::new(&summary).evaluate(&ScanPredicate::Eq {
            property: "id".to_string(),
            value: Value::String("memory-42".to_string()),
        });
        let mut cursor = CandidateCursor::from_decision(decision).unwrap();

        assert_eq!(cursor.remaining(), 1);
        assert_eq!(cursor.next_batch(1), vec![42]);
        assert!(cursor.is_empty());
    }

    #[test]
    fn bloom_negative_skips_while_positive_remains_a_payload_read() {
        let field = FieldSummary::new(2).with_bloom_values(
            [
                Value::String("active".to_string()),
                Value::String("done".to_string()),
            ],
            128,
            3,
        );
        let mut summary = SegmentSummary::new(9, 2);
        summary.insert_field("status", field);
        let pruner = SegmentPruner::new(&summary);

        let absent = pruner.evaluate(&ScanPredicate::Eq {
            property: "status".to_string(),
            value: Value::String("impossible-value".to_string()),
        });
        assert!(matches!(
            absent,
            PruningDecision::Skip {
                reason: PruningReason::MembershipNegative
            }
        ));

        let present = pruner.evaluate(&ScanPredicate::Eq {
            property: "status".to_string(),
            value: Value::String("active".to_string()),
        });
        assert!(present.should_open_payload());
    }

    #[test]
    fn null_and_missing_counters_prune_impossible_predicates() {
        let mut summary = SegmentSummary::new(10, 5);
        summary.insert_field(
            "metadata",
            FieldSummary::new(5).with_presence_counts(5, 0, 0).unwrap(),
        );
        let pruner = SegmentPruner::new(&summary);

        assert!(!pruner
            .evaluate(&ScanPredicate::IsNull {
                property: "metadata".to_string(),
            })
            .should_open_payload());
        assert!(!pruner
            .evaluate(&ScanPredicate::IsMissing {
                property: "metadata".to_string(),
            })
            .should_open_payload());
    }

    #[test]
    fn temporal_zone_map_prunes_per_tag_and_preserves_equal_utc_boundary_blocks() {
        use hawdb_core::temporal::{
            parse_date, parse_datetime, parse_local_datetime, parse_local_time,
        };

        let mut map = TemporalZoneMap::empty_complete();
        let d = parse_date("2024-06-10").unwrap();
        let t = parse_local_time("12:00:00").unwrap();
        let ldt = parse_local_datetime("2024-06-10T12:00:00").unwrap();
        let dt_plus2 = parse_datetime("2024-06-10T02:00:00+02:00").unwrap(); // 00:00Z
        let dt_minus2 = parse_datetime("2024-06-10T00:00:00-02:00").unwrap(); // 02:00Z
        map.observe(&Value::Date(d));
        map.observe(&Value::LocalTime(t));
        map.observe(&Value::LocalDateTime(ldt));
        map.observe(&Value::DateTime(dt_plus2));
        map.observe(&Value::DateTime(dt_minus2));

        let mut summary = SegmentSummary::new(11, 5);
        summary.insert_field("ts", FieldSummary::new(5).with_temporal_zone_map(map));
        let pruner = SegmentPruner::new(&summary);

        // Date out-of-range skips; matching date reads.
        assert!(!pruner
            .evaluate(&ScanPredicate::Eq {
                property: "ts".into(),
                value: Value::Date(parse_date("2024-06-11").unwrap()),
            })
            .should_open_payload());
        assert!(pruner
            .evaluate(&ScanPredicate::Eq {
                property: "ts".into(),
                value: Value::Date(d),
            })
            .should_open_payload());

        // Equal-UTC boundary blocks MUST NOT prune DateTime even on strict inequality.
        let q_max = Value::DateTime(parse_datetime("2024-06-10T02:00:00Z").unwrap());
        let q_min = Value::DateTime(parse_datetime("2024-06-10T00:00:00Z").unwrap());
        assert!(pruner
            .evaluate(&ScanPredicate::Range {
                property: "ts".into(),
                lower: Some(RangeBound::exclusive(q_max)),
                upper: None,
            })
            .should_open_payload());
        assert!(pruner
            .evaluate(&ScanPredicate::Range {
                property: "ts".into(),
                lower: None,
                upper: Some(RangeBound::exclusive(q_min)),
            })
            .should_open_payload());
        assert!(pruner
            .evaluate(&ScanPredicate::Eq {
                property: "ts".into(),
                value: Value::DateTime(parse_datetime("2024-06-10T00:00:00Z").unwrap()),
            })
            .should_open_payload());

        // Strictly past UTC bounds DO prune.
        assert!(!pruner
            .evaluate(&ScanPredicate::Range {
                property: "ts".into(),
                lower: Some(RangeBound::exclusive(Value::DateTime(
                    parse_datetime("2024-06-10T02:00:00.000000001Z").unwrap()
                ))),
                upper: None,
            })
            .should_open_payload());
        assert!(!pruner
            .evaluate(&ScanPredicate::Range {
                property: "ts".into(),
                lower: None,
                upper: Some(RangeBound::exclusive(Value::DateTime(
                    parse_datetime("2024-06-09T23:59:59.999999999Z").unwrap()
                ))),
            })
            .should_open_payload());

        // Duration is never pruned.
        assert!(pruner
            .evaluate(&ScanPredicate::Eq {
                property: "ts".into(),
                value: Value::duration(hawdb_core::temporal::parse_duration("P1D").unwrap()),
            })
            .should_open_payload());
    }

    #[test]
    fn temporal_zone_map_mixed_tag_differential_oracle_never_false_skips() {
        use hawdb_core::temporal::{
            comparable_ordering, parse_date, parse_datetime, parse_duration, parse_local_datetime,
            parse_local_time,
        };
        use std::cmp::Ordering;

        let rows = vec![
            Value::Date(parse_date("2024-01-10").unwrap()),
            Value::Date(parse_date("2024-06-15").unwrap()),
            Value::LocalTime(parse_local_time("08:00:00").unwrap()),
            Value::LocalTime(parse_local_time("16:30:00").unwrap()),
            Value::LocalDateTime(parse_local_datetime("2024-03-01T10:00:00").unwrap()),
            Value::LocalDateTime(parse_local_datetime("2024-09-01T10:00:00").unwrap()),
            Value::DateTime(parse_datetime("2024-06-10T02:00:00+02:00").unwrap()),
            Value::DateTime(parse_datetime("2024-06-10T00:00:00-02:00").unwrap()),
            Value::duration(parse_duration("P3D").unwrap()),
            Value::Decimal("1.25".parse().unwrap()),
            Value::String("2024-06-10T01:00:00Z".into()),
            Value::Null,
        ];
        let mut map = TemporalZoneMap::empty_complete();
        for value in &rows {
            map.observe(value);
        }
        let mut summary = SegmentSummary::new(12, rows.len() as u64);
        summary.insert_field(
            "ts",
            FieldSummary::new(rows.len() as u64).with_temporal_zone_map(map),
        );
        let pruner = SegmentPruner::new(&summary);

        let probes = vec![
            Value::Date(parse_date("2024-01-09").unwrap()),
            Value::Date(parse_date("2024-01-10").unwrap()),
            Value::Date(parse_date("2024-04-01").unwrap()),
            Value::Date(parse_date("2024-06-15").unwrap()),
            Value::Date(parse_date("2024-06-16").unwrap()),
            Value::LocalTime(parse_local_time("07:59:59").unwrap()),
            Value::LocalTime(parse_local_time("08:00:00").unwrap()),
            Value::LocalTime(parse_local_time("16:30:00").unwrap()),
            Value::LocalTime(parse_local_time("16:30:01").unwrap()),
            Value::LocalDateTime(parse_local_datetime("2024-03-01T09:59:59").unwrap()),
            Value::LocalDateTime(parse_local_datetime("2024-03-01T10:00:00").unwrap()),
            Value::LocalDateTime(parse_local_datetime("2024-09-01T10:00:00").unwrap()),
            Value::LocalDateTime(parse_local_datetime("2024-09-01T10:00:01").unwrap()),
            Value::DateTime(parse_datetime("2024-06-09T23:59:59Z").unwrap()),
            Value::DateTime(parse_datetime("2024-06-10T00:00:00Z").unwrap()),
            Value::DateTime(parse_datetime("2024-06-10T02:00:00+02:00").unwrap()),
            Value::DateTime(parse_datetime("2024-06-10T01:00:00Z").unwrap()),
            Value::DateTime(parse_datetime("2024-06-10T02:00:00Z").unwrap()),
            Value::DateTime(parse_datetime("2024-06-10T00:00:00-02:00").unwrap()),
            Value::DateTime(parse_datetime("2024-06-10T02:00:01Z").unwrap()),
            Value::duration(parse_duration("P3D").unwrap()),
            Value::String("2024-06-10T01:00:00Z".into()),
        ];

        for probe in &probes {
            let eq_match = rows.iter().any(|row| row == probe);
            let eq_open = pruner
                .evaluate(&ScanPredicate::Eq {
                    property: "ts".into(),
                    value: probe.clone(),
                })
                .should_open_payload();
            if eq_match {
                assert!(eq_open, "false eq skip for {probe:?}");
            }
            for inclusive in [false, true] {
                let lower_match = rows
                    .iter()
                    .any(|row| match comparable_ordering(row, probe) {
                        Some(Ordering::Greater) => true,
                        Some(Ordering::Equal) => inclusive,
                        _ => false,
                    });
                let lower_open = pruner
                    .evaluate(&ScanPredicate::Range {
                        property: "ts".into(),
                        lower: Some(RangeBound {
                            value: probe.clone(),
                            inclusive,
                        }),
                        upper: None,
                    })
                    .should_open_payload();
                if lower_match {
                    assert!(
                        lower_open,
                        "false lower skip for {probe:?} (inclusive={inclusive})"
                    );
                }

                let upper_match = rows
                    .iter()
                    .any(|row| match comparable_ordering(row, probe) {
                        Some(Ordering::Less) => true,
                        Some(Ordering::Equal) => inclusive,
                        _ => false,
                    });
                let upper_open = pruner
                    .evaluate(&ScanPredicate::Range {
                        property: "ts".into(),
                        lower: None,
                        upper: Some(RangeBound {
                            value: probe.clone(),
                            inclusive,
                        }),
                    })
                    .should_open_payload();
                if upper_match {
                    assert!(
                        upper_open,
                        "false upper skip for {probe:?} (inclusive={inclusive})"
                    );
                }
            }
        }
        // Two-sided ranges must never skip when any row lies inside [lower, upper].
        for (lower, upper) in [
            (
                Value::Date(parse_date("2024-01-10").unwrap()),
                Value::Date(parse_date("2024-06-15").unwrap()),
            ),
            (
                Value::DateTime(parse_datetime("2024-06-10T02:00:00Z").unwrap()),
                Value::DateTime(parse_datetime("2024-06-10T02:00:01Z").unwrap()),
            ),
        ] {
            let open = pruner
                .evaluate(&ScanPredicate::Range {
                    property: "ts".into(),
                    lower: Some(RangeBound::inclusive(lower)),
                    upper: Some(RangeBound::inclusive(upper)),
                })
                .should_open_payload();
            assert!(open, "false two-sided range skip");
        }
    }
}
