// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

//! Provider-attested coverage and actual grouped selection work.

pub use hawdb_plan_cypher::execution_reports::{
    GroupedEvidenceExecutionReport, TextSeedExecutionReport, TextSeedSourceReport,
};

#[cfg(test)]
mod tests {
    use super::*;
    use crate::observer::{grouped_evidence_report_value, text_seed_execution_report_value};
    use hawdb_core::Value;
    use hawdb_plan_cypher::PhysicalOperatorId;

    #[test]
    fn coverage_status_and_value_encoding_preserve_unknown_source_evidence() {
        let mut report = TextSeedExecutionReport {
            complete_requested: true,
            operator_id: Some(PhysicalOperatorId::from_ordinal(4)),
            ..Default::default()
        };
        assert_eq!(report.status(), "skipped");
        report.executed = true;
        assert_eq!(report.status(), "incomplete");
        report.source_exhausted = true;
        assert_eq!(report.status(), "complete");
        report.source = Some(TextSeedSourceReport {
            generation: Some(19),
            postings_visited: Some(32),
            ..Default::default()
        });
        let Value::Map(encoded) = text_seed_execution_report_value(&report) else {
            panic!()
        };
        assert_eq!(encoded["operator_id"], Value::Int(4));
        assert_eq!(encoded["status"], Value::String("complete".into()));
        let Value::Map(source) = &encoded["source"] else {
            panic!()
        };
        assert_eq!(source["generation"], Value::Int(19));
        assert_eq!(source["source_commit_epoch"], Value::Null);
        assert_eq!(source["bytes_read"], Value::Null);
        report.complete_requested = false;
        assert_eq!(report.status(), "window");
        let Value::Map(grouped) =
            grouped_evidence_report_value(&GroupedEvidenceExecutionReport::default())
        else {
            panic!()
        };
        assert_eq!(grouped["executed"], Value::Bool(false));
        assert_eq!(grouped["input_exhausted"], Value::Bool(false));
    }
}
