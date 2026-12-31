// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

use crate::json_extract::{
    evaluate_json_function, evaluate_json_operator, extract_function_arguments,
    validate_operator_operand_types, validate_text_argument_type, JsonFunctionKind,
};
use crate::query_value::{bind_sql_value, core_value_ref, value_to_relational};
use hawdb_core::numeric::{self, NumericBinaryOp, NumericType};
use hawdb_core::{HawDBError, LogicalType, Result, Value};
use hawdb_sql::{Expr, ExprKind, SqlColumnRef};
use hawdb_storage::relational::{RelationalScalarType, RelationalValue, RelationalValueRef};

pub(super) enum EvalValue<'a> {
    Borrowed(RelationalValueRef<'a>),
    Owned(RelationalValue),
}

impl EvalValue<'_> {
    pub(super) fn as_ref(&self) -> RelationalValueRef<'_> {
        match self {
            Self::Borrowed(value) => *value,
            Self::Owned(value) => value.as_ref(),
        }
    }
}

/// Bound once; evaluation borrows leaves and keeps numeric results inline.
#[derive(Clone)]
pub(super) enum Scalar {
    Column(usize, RelationalScalarType),
    Value(RelationalValue),
    Binary(Box<Self>, NumericBinaryOp, Box<Self>),
    Negate(Box<Self>),
    Cast(Box<Self>, NumericType),
    OctetLength(Box<Self>),
    JsonOperator {
        left: Box<Self>,
        right: Box<Self>,
        as_text: bool,
    },
    JsonFunction {
        kind: JsonFunctionKind,
        document: Box<Self>,
        path_elems: Box<[Self]>,
    },
}

impl Scalar {
    pub(super) fn bind_with(
        expression: &Expr,
        parameters: &[Value],
        resolve_column: &mut impl FnMut(&SqlColumnRef) -> Result<(usize, RelationalScalarType)>,
    ) -> Result<Self> {
        Binder {
            parameters,
            resolve_column,
            remaining: 4096,
        }
        .bind(expression, 0)
    }

    pub(super) fn kind(&self) -> Result<Option<LogicalType>> {
        match self {
            Self::Column(_, kind) => Ok(Some(kind.logical_type())),
            Self::Value(value) => Ok(value.logical_type()),
            Self::Binary(left, _, right) => {
                numeric::common_numeric_type(left.kind()?, right.kind()?)
            }
            Self::Negate(value) => numeric::common_numeric_type(value.kind()?, None),
            Self::OctetLength(value) => {
                crate::query_value::validate_octet_length_type(value.kind()?)?;
                Ok(Some(LogicalType::Int64))
            }
            Self::JsonOperator {
                left,
                right,
                as_text,
            } => {
                validate_operator_operand_types(*as_text, left.kind()?, right.kind()?)?;
                Ok(Some(LogicalType::Text))
            }
            Self::JsonFunction {
                kind,
                document,
                path_elems,
            } => {
                validate_text_argument_type(kind.sql_name(), "document", document.kind()?)?;
                for elem in path_elems {
                    validate_text_argument_type(kind.sql_name(), "path", elem.kind()?)?;
                }
                Ok(Some(kind.return_logical_type()))
            }
            Self::Cast(value, target) => {
                if value
                    .kind()?
                    .is_some_and(|kind| !kind.is_numeric() && !kind.is_utf8())
                {
                    return Err(HawDBError::Semantic(
                        "CAST requires a numeric or text operand".into(),
                    ));
                }
                Ok(Some(target.logical_type()))
            }
        }
    }

    pub(super) fn validate_comparison(&self, other: &Self) -> Result<()> {
        let (left, right) = (self.kind()?, other.kind()?);
        if left.is_some_and(|kind| kind.is_numeric()) && right.is_some_and(|kind| kind.is_numeric())
        {
            numeric::common_numeric_type(left, right)?;
        } else if left.is_some() && right.is_some() && left != right {
            return Err(HawDBError::Semantic(
                "relational comparison has incompatible scalar types".into(),
            ));
        }
        Ok(())
    }

    pub(super) fn coerce_comparison_literal(&mut self, other: &Self) -> Result<()> {
        if let (Self::Value(value), Self::Column(_, target)) = (self, other)
            && (target.logical_type().is_numeric()
                || (matches!(
                    target,
                    RelationalScalarType::Timestamp(_) | RelationalScalarType::TimestampTz(_)
                ) && matches!(value, RelationalValue::Text(_))))
        {
            *value = crate::query_value::value_to_relational_as(
                crate::query_value::relational_to_value(value)?,
                *target,
            )?;
        }
        Ok(())
    }

    pub(super) fn evaluate<'a>(
        &'a self,
        resolve: &impl Fn(usize) -> Result<RelationalValueRef<'a>>,
    ) -> Result<EvalValue<'a>> {
        let value = match self {
            Self::Value(value) => return Ok(EvalValue::Borrowed(value.as_ref())),
            Self::Column(index, _) => return Ok(EvalValue::Borrowed(resolve(*index)?)),
            Self::OctetLength(value) => {
                let evaluated = value.evaluate(resolve)?;
                return Ok(EvalValue::Borrowed(crate::query_value::octet_length(
                    evaluated.as_ref(),
                )?));
            }
            Self::JsonOperator {
                left,
                right,
                as_text,
            } => {
                let left = left.evaluate(resolve)?;
                let right = right.evaluate(resolve)?;
                return Ok(EvalValue::Owned(evaluate_json_operator(
                    left.as_ref(),
                    right.as_ref(),
                    *as_text,
                )?));
            }
            Self::JsonFunction {
                kind,
                document,
                path_elems,
            } => {
                const MAX_INLINE_JSON_PATH_ELEMS: usize = 8;
                let doc = document.evaluate(resolve)?;
                if path_elems.is_empty() {
                    return Ok(EvalValue::Owned(evaluate_json_function(
                        *kind,
                        doc.as_ref(),
                        &[],
                    )?));
                }
                if path_elems.len() <= MAX_INLINE_JSON_PATH_ELEMS {
                    let mut evaluated_elems: [Option<EvalValue<'_>>; MAX_INLINE_JSON_PATH_ELEMS] =
                        [const { None }; MAX_INLINE_JSON_PATH_ELEMS];
                    for (slot, elem) in evaluated_elems.iter_mut().zip(path_elems.iter()) {
                        *slot = Some(elem.evaluate(resolve)?);
                    }
                    let mut refs = [RelationalValueRef::Null; MAX_INLINE_JSON_PATH_ELEMS];
                    for (out, evaluated) in refs
                        .iter_mut()
                        .zip(evaluated_elems.iter().take(path_elems.len()))
                    {
                        if let Some(value) = evaluated.as_ref() {
                            *out = value.as_ref();
                        }
                    }
                    return Ok(EvalValue::Owned(evaluate_json_function(
                        *kind,
                        doc.as_ref(),
                        &refs[..path_elems.len()],
                    )?));
                }
                let mut evaluated_elems = Vec::with_capacity(path_elems.len());
                for elem in path_elems {
                    evaluated_elems.push(elem.evaluate(resolve)?);
                }
                let mut refs = Vec::with_capacity(evaluated_elems.len());
                for elem in &evaluated_elems {
                    refs.push(elem.as_ref());
                }
                return Ok(EvalValue::Owned(evaluate_json_function(
                    *kind,
                    doc.as_ref(),
                    &refs,
                )?));
            }
            Self::Binary(left, op, right) => {
                let left = left.evaluate(resolve)?;
                let right = right.evaluate(resolve)?;
                numeric::evaluate_numeric(
                    core_value_ref(left.as_ref())?,
                    *op,
                    core_value_ref(right.as_ref())?,
                )?
            }
            Self::Negate(value) => {
                let value = value.evaluate(resolve)?;
                numeric::negate_numeric(core_value_ref(value.as_ref())?)?
            }
            Self::Cast(value, target) => {
                let value = value.evaluate(resolve)?;
                numeric::cast_numeric(core_value_ref(value.as_ref())?, *target)?
            }
        };
        match value {
            Value::Null => Ok(EvalValue::Borrowed(RelationalValueRef::Null)),
            Value::Int(value) => Ok(EvalValue::Borrowed(RelationalValueRef::BigInt(value))),
            Value::Float(value) => Ok(EvalValue::Borrowed(RelationalValueRef::DoublePrecision(
                value,
            ))),
            Value::Decimal(value) => Ok(EvalValue::Borrowed(RelationalValueRef::Decimal(value))),
            _ => Err(HawDBError::Execution(
                "numeric kernel returned a nonnumeric value".into(),
            )),
        }
    }
}

struct Binder<'a, F> {
    parameters: &'a [Value],
    resolve_column: &'a mut F,
    remaining: usize,
}

impl<F> Binder<'_, F>
where
    F: FnMut(&SqlColumnRef) -> Result<(usize, RelationalScalarType)>,
{
    fn bind(&mut self, expression: &Expr, depth: usize) -> Result<Scalar> {
        if depth > 64 || self.remaining == 0 {
            return Err(HawDBError::Semantic(
                "numeric expression exceeds 64 levels or 4096 nodes".into(),
            ));
        }
        self.remaining -= 1;
        let value = match &expression.kind {
            ExprKind::Column(column) => {
                let (index, scalar_type) = (self.resolve_column)(column)?;
                Scalar::Column(index, scalar_type)
            }
            ExprKind::Value(value) => Scalar::Value(value_to_relational(bind_sql_value(
                value,
                self.parameters,
            )?)?),
            ExprKind::Arithmetic { left, op, right } => Scalar::Binary(
                Box::new(self.bind(left, depth + 1)?),
                *op,
                Box::new(self.bind(right, depth + 1)?),
            ),
            ExprKind::Negate(value) => Scalar::Negate(Box::new(self.bind(value, depth + 1)?)),
            ExprKind::Cast { expression, target } => {
                Scalar::Cast(Box::new(self.bind(expression, depth + 1)?), *target)
            }
            ExprKind::Function {
                name,
                arguments,
                distinct: false,
                filter: None,
            } if name == "octet_length" => {
                let argument = crate::query_value::octet_length_argument(arguments)?;
                Scalar::OctetLength(Box::new(self.bind(argument, depth + 1)?))
            }
            ExprKind::JsonExtract {
                left,
                right,
                as_text,
            } => Scalar::JsonOperator {
                left: Box::new(self.bind(left, depth + 1)?),
                right: Box::new(self.bind(right, depth + 1)?),
                as_text: *as_text,
            },
            ExprKind::Function {
                name,
                arguments,
                distinct: false,
                filter: None,
            } if JsonFunctionKind::from_name(name).is_some() => {
                let kind = JsonFunctionKind::from_name(name).expect("recognized JSON function");
                let (document, path_elems) = extract_function_arguments(kind, arguments)?;
                let bound_elems = path_elems
                    .into_iter()
                    .map(|elem| self.bind(elem, depth + 1))
                    .collect::<Result<Vec<_>>>()?;
                Scalar::JsonFunction {
                    kind,
                    document: Box::new(self.bind(document, depth + 1)?),
                    path_elems: bound_elems.into_boxed_slice(),
                }
            }
            _ => {
                return Err(HawDBError::Semantic(
                    "unsupported streaming scalar expression".into(),
                ))
            }
        };
        value.kind()?;
        Ok(value)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::cell::Cell;

    fn nested_json(depth: usize) -> String {
        let mut s = String::new();
        for i in 0..depth {
            s.push_str(&format!("{{\"k{i}\":"));
        }
        s.push_str("\"leaf\"");
        for _ in 0..depth {
            s.push('}');
        }
        s
    }

    fn extract_scalar(kind: JsonFunctionKind, doc: Scalar, depth: usize) -> Scalar {
        let path_elems = (0..depth)
            .map(|i| Scalar::Value(RelationalValue::Text(format!("k{i}"))))
            .collect::<Vec<_>>()
            .into_boxed_slice();
        Scalar::JsonFunction {
            kind,
            document: Box::new(doc),
            path_elems,
        }
    }

    #[test]
    fn json_function_inline_stack_paths_match_reference_and_preserve_order() {
        // 0-arg JSON functions: json_typeof & json_array_length (+ NULL doc).
        for (kind, input, expected) in [
            (
                JsonFunctionKind::Typeof,
                RelationalValue::Text("{\"a\":1}".into()),
                RelationalValue::Text("object".into()),
            ),
            (
                JsonFunctionKind::ArrayLength,
                RelationalValue::Text("[1,2,3]".into()),
                RelationalValue::BigInt(3),
            ),
            (
                JsonFunctionKind::Typeof,
                RelationalValue::Null,
                RelationalValue::Null,
            ),
        ] {
            let scalar = Scalar::JsonFunction {
                kind,
                document: Box::new(Scalar::Value(input)),
                path_elems: Box::new([]),
            };
            let got = scalar
                .evaluate(&|_| Err(HawDBError::Execution("unexpected column".into())))
                .unwrap();
            assert_eq!(got.as_ref(), expected.as_ref());
        }

        // 1 / 4 / 8 (stack boundary) / 9 (Vec fallback) path elements.
        for depth in [1usize, 4, 8, 9] {
            let doc = RelationalValue::Text(nested_json(depth));
            for (kind, expected) in [
                (
                    JsonFunctionKind::ExtractPath,
                    RelationalValue::Text("\"leaf\"".into()),
                ),
                (
                    JsonFunctionKind::ExtractPathText,
                    RelationalValue::Text("leaf".into()),
                ),
            ] {
                let scalar =
                    extract_scalar(kind, Scalar::Column(0, RelationalScalarType::Text), depth);
                let got = scalar
                    .evaluate(&|idx| {
                        assert_eq!(idx, 0);
                        Ok(doc.as_ref())
                    })
                    .unwrap();
                assert_eq!(
                    got.as_ref(),
                    expected.as_ref(),
                    "depth={depth} kind={kind:?}"
                );
            }

            // NULL document short-circuits cleanly.
            let null_doc = extract_scalar(
                JsonFunctionKind::ExtractPathText,
                Scalar::Value(RelationalValue::Null),
                depth,
            );
            let got_null = null_doc
                .evaluate(&|_| Err(HawDBError::Execution("unexpected column".into())))
                .unwrap();
            assert_eq!(got_null.as_ref(), RelationalValueRef::Null);

            // NULL path element matches reference NULL semantics.
            let mut elems: Vec<Scalar> = (0..depth)
                .map(|i| Scalar::Value(RelationalValue::Text(format!("k{i}"))))
                .collect();
            elems[depth - 1] = Scalar::Value(RelationalValue::Null);
            let null_elem = Scalar::JsonFunction {
                kind: JsonFunctionKind::ExtractPathText,
                document: Box::new(Scalar::Value(doc.clone())),
                path_elems: elems.into_boxed_slice(),
            };
            let got_null_elem = null_elem
                .evaluate(&|_| Err(HawDBError::Execution("unexpected column".into())))
                .unwrap();
            assert_eq!(got_null_elem.as_ref(), RelationalValueRef::Null);
        }

        // Document error prevents evaluating any path element.
        let calls = Cell::new(0usize);
        let doc_err = Scalar::JsonFunction {
            kind: JsonFunctionKind::ExtractPathText,
            document: Box::new(Scalar::Column(99, RelationalScalarType::Text)),
            path_elems: vec![
                Scalar::Column(0, RelationalScalarType::Text),
                Scalar::Column(1, RelationalScalarType::Text),
            ]
            .into_boxed_slice(),
        };
        assert!(doc_err
            .evaluate(&|idx| {
                calls.set(calls.get() + 1);
                if idx == 99 {
                    Err(HawDBError::Execution("doc failed".into()))
                } else {
                    Ok(RelationalValueRef::Text("k"))
                }
            })
            .is_err());
        assert_eq!(calls.get(), 1);

        // Path element evaluation stops left-to-right at the first error.
        let calls = Cell::new(0usize);
        let elem_err = Scalar::JsonFunction {
            kind: JsonFunctionKind::ExtractPathText,
            document: Box::new(Scalar::Value(RelationalValue::Text(
                "{\"a\":{\"b\":1}}".into(),
            ))),
            path_elems: vec![
                Scalar::Column(0, RelationalScalarType::Text),
                Scalar::Column(1, RelationalScalarType::Text),
                Scalar::Column(2, RelationalScalarType::Text),
            ]
            .into_boxed_slice(),
        };
        let err = elem_err
            .evaluate(&|idx| {
                calls.set(calls.get() + 1);
                if idx == 1 {
                    Err(HawDBError::Execution("elem1 failed".into()))
                } else {
                    Ok(RelationalValueRef::Text("a"))
                }
            })
            .err()
            .expect("expected elem1 error");
        assert!(err.to_string().contains("elem1 failed"));
        assert_eq!(calls.get(), 2);
    }
}
