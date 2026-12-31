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

//! Temporal functions, postfix property access and map literals.

use super::*;

pub(super) fn function<'a>(
    function: hawdb_core::TemporalFunction,
    arguments: &'a [ProjectionExpression],
    evaluate: impl Fn(&'a ProjectionExpression) -> Result<ProjectedValue<'a>>,
    account: Option<&QueryMemoryAccount>,
    work: &ListWork,
) -> Result<ProjectedValue<'a>> {
    let result = if arguments.len() <= 4 {
        let mut values: [Option<ProjectedValue<'_>>; 4] = [const { None }; 4];
        for (slot, argument) in values.iter_mut().zip(arguments) {
            let value = evaluate(argument)?;
            if value.as_ref() == &Value::Null {
                return Ok(ProjectedValue::scalar(Value::Null));
            }
            *slot = Some(value);
        }
        let mut refs: [&Value; 4] = [&Value::Null; 4];
        for (slot, value) in refs.iter_mut().zip(values.iter()).take(arguments.len()) {
            *slot = value
                .as_ref()
                .expect("evaluated temporal argument")
                .as_ref();
        }
        hawdb_core::temporal::evaluate_refs(
            function,
            &refs[..arguments.len()],
            hawdb_core::temporal::statement_now(),
        )
        .map_err(HawDBError::from_execution_error)?
    } else {
        let mut values = Vec::with_capacity(arguments.len());
        for argument in arguments {
            let value = evaluate(argument)?;
            if value.as_ref() == &Value::Null {
                return Ok(ProjectedValue::scalar(Value::Null));
            }
            values.push(value);
        }
        let refs: Vec<&Value> = values.iter().map(ProjectedValue::as_ref).collect();
        hawdb_core::temporal::evaluate_refs(function, &refs, hawdb_core::temporal::statement_now())
            .map_err(HawDBError::from_execution_error)?
    };
    // Map results (e.g. `date.bounds`/`datetime.bounds`) are charged below.
    match result {
        Value::Map(map) => charge_map(map, account, work),
        other => Ok(ProjectedValue::scalar(other)),
    }
}

fn charge_map<'a>(
    map: std::collections::BTreeMap<String, Value>,
    account: Option<&QueryMemoryAccount>,
    work: &ListWork,
) -> Result<ProjectedValue<'a>> {
    let bytes = map_memory_bytes(&map).saturating_add(std::mem::size_of::<Value>());
    match account {
        Some(account) => {
            let allocation = account.reserve(bytes)?;
            Ok(ProjectedValue {
                value: Cow::Owned(Value::Map(map)),
                _allocation: Some(allocation),
            })
        }
        None => {
            work.charge_unaccounted(bytes)?;
            Ok(ProjectedValue::scalar(Value::Map(map)))
        }
    }
}

/// `value.key`: a temporal component, a map entry, or NULL for NULL.
pub(super) fn property<'a>(
    value: ProjectedValue<'a>,
    key: &str,
    account: Option<&QueryMemoryAccount>,
) -> Result<ProjectedValue<'a>> {
    let ProjectedValue { value, _allocation } = value;
    match value {
        Cow::Borrowed(Value::Map(values)) => Ok(values
            .get(key)
            .map(ProjectedValue::borrowed)
            .unwrap_or_else(|| ProjectedValue::scalar(Value::Null))),
        Cow::Owned(Value::Map(mut values)) => Ok(match values.remove(key) {
            // The entry keeps the map's (larger) charge until it is owned.
            Some(value) => ProjectedValue {
                value: Cow::Owned(value),
                _allocation,
            },
            None => ProjectedValue::scalar(Value::Null),
        }),
        value => scalar_property(&value, key, account).map(ProjectedValue::scalar),
    }
}

/// Property access on a non-map scalar: temporal components and NULL.
pub(super) fn scalar_property(
    value: &Value,
    key: &str,
    account: Option<&QueryMemoryAccount>,
) -> Result<Value> {
    match value {
        Value::Null => Ok(Value::Null),
        value if hawdb_core::temporal::is_temporal(value) => {
            hawdb_core::temporal::component(value, key).map_err(HawDBError::from_execution_error)
        }
        value => Err(HawDBError::Execution(format!(
            "property access '.{key}' requires a map or temporal value, got {:?}",
            description(value, account)
        ))),
    }
}

pub(super) fn map_literal<'a>(
    entries: &'a [(String, ProjectionExpression)],
    evaluate: impl Fn(&'a ProjectionExpression) -> Result<ProjectedValue<'a>>,
    account: Option<&QueryMemoryAccount>,
    work: &ListWork,
) -> Result<ProjectedValue<'a>> {
    let mut map = std::collections::BTreeMap::new();
    for (key, value) in entries {
        map.insert(key.clone(), evaluate(value)?.into_owned());
    }
    charge_map(map, account, work)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{QueryMemoryClass, QueryMemoryLedger};
    use hawdb_core::{TemporalFunction, TemporalKind};
    use std::num::NonZeroUsize;

    #[test]
    fn temporal_function_borrows_arguments_without_cloning_and_preserves_null_and_errors() {
        let catalog = Catalog::default();
        let row = Binding::values(BTreeMap::from([
            ("d".to_string(), Value::String("2026-06-15".to_string())),
            (
                "d_val".to_string(),
                hawdb_core::temporal::parse_date("2026-06-15")
                    .map(Value::Date)
                    .expect("valid date"),
            ),
            (
                "dt".to_string(),
                Value::String("2026-06-15T12:30:45Z".to_string()),
            ),
            ("dur".to_string(), Value::String("P1DT2H".to_string())),
            ("unit".to_string(), Value::String("month".to_string())),
            ("missing".to_string(), Value::Null),
        ]));
        let ledger = QueryMemoryLedger::new(NonZeroUsize::new(4096).unwrap());
        let account = ledger.account(
            QueryMemoryClass::PipelineBatch,
            "temporal",
            NonZeroUsize::new(4096).unwrap(),
        );
        let eval_expr = |func: TemporalFunction, args: Vec<ProjectionExpression>| {
            let expr = ProjectionExpression::TemporalFunction {
                function: func,
                arguments: args,
            };
            let work = ListWork::default();
            let result = evaluate_scoped(&expr, &catalog, &row, None, Some(&account), &work, None)
                .map(ProjectedValue::into_owned);
            assert_eq!(ledger.snapshot().used_bytes, 0);
            result
        };
        let col = |name: &str| ProjectionExpression::Column(name.to_string());

        let date_val = eval_expr(
            TemporalFunction::Construct(TemporalKind::Date),
            vec![col("d")],
        )
        .expect("date() must succeed");
        assert!(matches!(date_val, Value::Date(_)));

        let dt_val = eval_expr(
            TemporalFunction::Construct(TemporalKind::DateTime),
            vec![col("dt")],
        )
        .expect("datetime() must succeed");
        assert!(matches!(dt_val, Value::DateTime(_)));

        let dur_val = eval_expr(TemporalFunction::Duration, vec![col("dur")])
            .expect("duration() must succeed");
        assert!(matches!(dur_val, Value::Duration(_)));

        let trunc_val = eval_expr(
            TemporalFunction::Truncate(TemporalKind::Date),
            vec![col("unit"), col("d_val")],
        )
        .expect("date.truncate() must succeed");
        assert_eq!(
            trunc_val,
            eval_expr(
                TemporalFunction::Construct(TemporalKind::Date),
                vec![ProjectionExpression::Literal(Value::String(
                    "2026-06-01".to_string()
                ))],
            )
            .expect("literal date() must succeed")
        );

        // NULL short-circuit precedes subsequent invalid arguments.
        let null_short = eval_expr(
            TemporalFunction::Truncate(TemporalKind::Date),
            vec![col("missing"), col("dur")],
        )
        .expect("NULL first arg must short-circuit");
        assert_eq!(null_short, Value::Null);

        // Map return value (`date.bounds`) stays charged and releases to 0.
        let bounds_expr = ProjectionExpression::TemporalFunction {
            function: TemporalFunction::DateBounds,
            arguments: vec![col("d")],
        };
        let projected = evaluate_scoped(
            &bounds_expr,
            &catalog,
            &row,
            None,
            Some(&account),
            &ListWork::default(),
            None,
        )
        .expect("date.bounds() must succeed");
        assert!(matches!(projected.as_ref(), Value::Map(_)));
        assert!(ledger.snapshot().used_bytes > 0);
        drop(projected);
        assert_eq!(ledger.snapshot().used_bytes, 0);

        // > 4 args exercises the Vec fallback and preserves exact arity error text.
        let arity_err = eval_expr(
            TemporalFunction::Construct(TemporalKind::Date),
            vec![col("d"), col("d"), col("d"), col("d"), col("d")],
        )
        .expect_err("5 args must fail with arity error")
        .to_string();
        assert!(
            arity_err.contains("expects 0 or 1 argument(s), got 5"),
            "{arity_err}"
        );

        // evaluate_refs matches evaluate for owned inputs.
        let owned_args = vec![Value::String("month".to_string()), date_val];
        let now = hawdb_core::temporal::statement_now();
        let ref_args = [&owned_args[0], &owned_args[1]];
        assert_eq!(
            hawdb_core::temporal::evaluate_refs(
                TemporalFunction::Truncate(TemporalKind::Date),
                &ref_args,
                now
            )
            .unwrap(),
            hawdb_core::temporal::evaluate(
                TemporalFunction::Truncate(TemporalKind::Date),
                &owned_args,
                now
            )
            .unwrap()
        );
    }
}
