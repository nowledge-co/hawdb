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

use hawdb_core::Result;

use super::super::ast::*;

const MAX_PROJECTED_RELATIONSHIP_PREDICATE_BYTES: usize = 16 * 1024;
const MAX_PROJECTED_RELATIONSHIP_PREDICATE_CONJUNCTS: usize = 16;

pub(super) fn parse_projected_relationship_predicate(input: &str) -> Result<PropertyPredicate> {
    if input.len() > MAX_PROJECTED_RELATIONSHIP_PREDICATE_BYTES {
        return Err(hawdb_core::HawDBError::Semantic(format!(
            "projected relationship predicate exceeds limit of {MAX_PROJECTED_RELATIONSHIP_PREDICATE_BYTES} UTF-8 bytes"
        )));
    }
    let predicate = super::frontend::parse_predicate(input, false)?;
    validate_projected_relationship_predicate(&predicate)?;
    Ok(predicate)
}

fn validate_projected_relationship_predicate(predicate: &PropertyPredicate) -> Result<usize> {
    match predicate {
        PropertyPredicate::And(predicates) if !predicates.is_empty() => {
            let mut conjuncts = 0;
            for predicate in predicates {
                conjuncts += validate_projected_relationship_predicate(predicate)?;
                if conjuncts > MAX_PROJECTED_RELATIONSHIP_PREDICATE_CONJUNCTS {
                    return Err(hawdb_core::HawDBError::Semantic(format!(
                        "projected relationship predicate exceeds limit of {MAX_PROJECTED_RELATIONSHIP_PREDICATE_CONJUNCTS} conjuncts"
                    )));
                }
            }
            Ok(conjuncts)
        }
        PropertyPredicate::Or(predicates) if predicates.len() == 2 => {
            if is_open_end_disjunction(&predicates[0], &predicates[1])
                || is_open_end_disjunction(&predicates[1], &predicates[0])
            {
                Ok(2)
            } else {
                Err(hawdb_core::HawDBError::Semantic(
                    "projected relationship OR predicates support only open-end (r.prop IS NULL OR r.prop > / >= literal) forms"
                        .to_string(),
                ))
            }
        }
        PropertyPredicate::Eq {
            variable, value, ..
        }
        | PropertyPredicate::NotEq {
            variable, value, ..
        }
        | PropertyPredicate::Compare {
            variable, value, ..
        } if variable == "r" && is_supported_literal(value) => Ok(1),
        PropertyPredicate::IsNull { variable, .. }
        | PropertyPredicate::IsNotNull { variable, .. }
            if variable == "r" =>
        {
            Ok(1)
        }
        _ => Err(hawdb_core::HawDBError::Semantic(
            "projected relationship predicates support only literal r.property comparisons, IS [NOT] NULL, and open-end (IS NULL OR > / >=) disjunctions joined by AND"
                .to_string(),
        )),
    }
}

fn is_open_end_disjunction(
    null_branch: &PropertyPredicate,
    cmp_branch: &PropertyPredicate,
) -> bool {
    matches!(
        (null_branch, cmp_branch),
        (
            PropertyPredicate::IsNull {
                variable: null_var,
                property: null_prop,
            },
            PropertyPredicate::Compare {
                variable: cmp_var,
                property: cmp_prop,
                op: ComparisonOp::Gt | ComparisonOp::Gte,
                value,
            },
        ) if null_var == "r" && cmp_var == "r" && null_prop == cmp_prop && is_supported_literal(value)
    )
}

fn is_supported_literal(expr: &ValueExpression) -> bool {
    matches!(
        &expr.kind,
        ValueExpressionKind::Literal(
            hawdb_core::Value::Bool(_)
                | hawdb_core::Value::Int(_)
                | hawdb_core::Value::Float(_)
                | hawdb_core::Value::String(_)
                | hawdb_core::Value::Date(_)
                | hawdb_core::Value::DateTime(_)
        )
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn accepts_temporal_and_open_end_projected_relationship_predicates() {
        for input in [
            "r.weight < 10",
            "r.weight <= 10",
            "r.weight > 1",
            "r.weight >= 1",
            "r.kind <> 'archived'",
            "r.kind != 'archived'",
            "r.rel_end IS NULL",
            "r.rel_end IS NOT NULL",
            "r.rel_start <= date('2026-01-01') AND (r.rel_end IS NULL OR r.rel_end > date('2026-01-01'))",
            "r.rel_start <= datetime('2026-01-01T00:00:00Z') AND (r.rel_end >= datetime('2026-01-01T00:00:00+02:00') OR r.rel_end IS NULL)",
        ] {
            parse_projected_relationship_predicate(input)
                .unwrap_or_else(|error| panic!("expected `{input}` to parse: {error}"));
        }
    }

    #[test]
    fn rejects_disallowed_or_clock_reading_or_oversized_projected_predicates() {
        for input in [
            "r.rel_start <= date()",
            "r.rel_start <= datetime()",
            "r.a = 1 OR r.b = 2",
            "r.rel_end IS NULL OR r.other > 1",
            "r.rel_end IS NULL OR r.rel_end < 1",
            "r.flag = NULL",
            "other.weight > 1",
            "r.weight > $min_weight",
        ] {
            assert!(
                parse_projected_relationship_predicate(input).is_err(),
                "expected `{input}` to be rejected"
            );
        }
        let oversized = format!(
            "r.note = '{}'",
            "x".repeat(MAX_PROJECTED_RELATIONSHIP_PREDICATE_BYTES)
        );
        assert!(parse_projected_relationship_predicate(&oversized).is_err());

        let exact_16 = (0..16)
            .map(|i| format!("r.p{i} = {i}"))
            .collect::<Vec<_>>()
            .join(" AND ");
        assert!(parse_projected_relationship_predicate(&exact_16).is_ok());

        let over_16 = (0..17)
            .map(|i| format!("r.p{i} = {i}"))
            .collect::<Vec<_>>()
            .join(" AND ");
        assert!(parse_projected_relationship_predicate(&over_16).is_err());
    }
}
