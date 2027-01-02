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

//! Lower matched syntax directly into relational expressions. Source locations
//! describe contributing tokens, retaining the established expression contract.
use super::super::ExpressionPosition as P;
use super::{syntax, Lowerer};
use crate::ast::*;
use hawdb_core::{HawDBError, Result, Value};
use syntax::{ExpressionKindSyntax as E, ExpressionSyntax as S, LiteralSyntax as L};

fn semantic(message: impl Into<String>) -> HawDBError {
    HawDBError::Semantic(message.into())
}
fn statement_numeric_name(name: &str) -> bool {
    matches!(
        name,
        "bigint"
            | "int8"
            | "int"
            | "integer"
            | "int4"
            | "smallint"
            | "int2"
            | "tinyint"
            | "float"
            | "float8"
            | "double"
            | "double precision"
            | "decimal"
            | "numeric"
            | "dec"
    )
}
fn union(left: SqlSourceSpan, right: SqlSourceSpan) -> SqlSourceSpan {
    if left == SqlSourceSpan::default() {
        return right;
    }
    if right == SqlSourceSpan::default() {
        return left;
    }
    let before =
        |a: SqlSourceLocation, b: SqlSourceLocation| (a.line, a.column) < (b.line, b.column);
    SqlSourceSpan {
        start: if before(left.start, right.start) {
            left.start
        } else {
            right.start
        },
        end: if before(left.end, right.end) {
            right.end
        } else {
            left.end
        },
    }
}
fn expression(kind: ExprKind, span: SqlSourceSpan) -> crate::Expr {
    crate::Expr { kind, span }
}
fn row_fields(value: &S) -> Option<&[S]> {
    match &value.kind {
        E::Row(fields) => Some(fields),
        E::Parenthesized(inner) => row_fields(inner),
        _ => None,
    }
}
impl Lowerer<'_> {
    fn ident_contains_null(&self, ident: &syntax::Identifier) -> bool {
        let raw = &self.input[ident.span.start..ident.span.end];
        let body = if ident.quoted {
            &raw[1..raw.len() - 1]
        } else {
            raw
        };
        body.contains('\0')
    }
    fn ident_matches_lower(&self, ident: &syntax::Identifier, expected_lower: &str) -> bool {
        let raw = &self.input[ident.span.start..ident.span.end];
        if ident.quoted {
            &raw[1..raw.len() - 1] == expected_lower
        } else {
            raw.eq_ignore_ascii_case(expected_lower)
        }
    }
    pub(in crate::parser) fn ident(&self, ident: &syntax::Identifier) -> String {
        let raw = &self.input[ident.span.start..ident.span.end];
        if ident.quoted {
            raw[1..raw.len() - 1].replace("\"\"", "\"")
        } else {
            raw.to_ascii_lowercase()
        }
    }
    pub(in crate::parser) fn name(&self, name: &syntax::QualifiedName) -> Result<SqlTableName> {
        match name.parts.as_slice() {
            [table] => Ok(SqlTableName {
                schema: None,
                name: self.ident(table),
            }),
            [schema, table] => Ok(SqlTableName {
                schema: Some(self.ident(schema)),
                name: self.ident(table),
            }),
            _ => Err(semantic(
                "PostgreSQL SELECT currently supports one- or two-part table names",
            )),
        }
    }
    pub(in crate::parser) fn column(&self, value: &S) -> Result<SqlColumnRef> {
        let E::Column(name) = &value.kind else {
            return Err(semantic("expected a column reference"));
        };
        // Check for '\0' on the raw slice before arity matching so multi-part
        // identifiers like a."b\0".c preserve the null-byte error precedence
        // without allocating intermediate Vec/String buffers (`""` unescaping
        // never adds or removes '\0').
        if name.parts.iter().any(|part| self.ident_contains_null(part)) {
            return Err(semantic("column references cannot contain a null byte"));
        }
        match name.parts.as_slice() {
            [column] => Ok(SqlColumnRef {
                qualifier: None,
                name: self.ident(column),
            }),
            [qualifier, column] => Ok(SqlColumnRef {
                qualifier: Some(self.ident(qualifier)),
                name: self.ident(column),
            }),
            _ => Err(semantic(
                "PostgreSQL SELECT currently supports one- or two-part column names",
            )),
        }
    }
    pub(in crate::parser) fn literal(&self, value: &S) -> Result<SqlValue> {
        match &value.kind {
            E::Parameter(position) => Ok(SqlValue::Parameter(*position as usize)),
            E::Literal(L::Null) => Ok(SqlValue::Literal(Value::Null)),
            E::Literal(L::Boolean(v)) => Ok(SqlValue::Literal(Value::Bool(*v))),
            E::Literal(L::Number(span)) => {
                super::super::lower_number(&self.input[span.start..span.end]).map(SqlValue::Literal)
            }
            E::Literal(L::String(span)) => decode_string(&self.input[span.start..span.end])
                .map(|v| SqlValue::Literal(Value::String(v))),
            E::TypedString {
                data_type,
                time_zone,
                value,
            } => self
                .typed_string(data_type, *time_zone, *value)
                .map(SqlValue::Literal),
            E::Parenthesized(inner) => self.literal(inner),
            _ => {
                let expr = self.lower(value, P::Scalar)?;
                if let ExprKind::Value(value) = expr.kind {
                    return Ok(value);
                }
                let mut constant_numeric = true;
                expr.visit(&mut |child| {
                    constant_numeric &= matches!(
                        child.kind,
                        ExprKind::Value(_)
                            | ExprKind::Arithmetic { .. }
                            | ExprKind::Negate(_)
                            | ExprKind::Cast { .. }
                            | ExprKind::TimestampCast { .. }
                            | ExprKind::CurrentTimestamp(_)
                    )
                });
                if !constant_numeric {
                    return Err(semantic("expected a constant numeric expression"));
                }
                Ok(SqlValue::Expression(Box::new(expr)))
            }
        }
    }
    /// Recognizes `CURRENT_TIMESTAMP[(p)]` and `now()` (TIMESTAMPTZ) and
    /// `LOCALTIMESTAMP[(p)]` (TIMESTAMP). Quoted identifiers remain columns.
    fn current_timestamp(
        &self,
        value: &S,
    ) -> Result<Option<hawdb_core::sql_timestamp::TimestampType>> {
        let (name, arguments) = match &value.kind {
            E::Column(name) => (name, None),
            E::Function {
                name,
                arguments,
                distinct: false,
            } => (name, Some(arguments.as_slice())),
            _ => return Ok(None),
        };
        let [part] = name.parts.as_slice() else {
            return Ok(None);
        };
        if part.quoted {
            return Ok(None);
        }
        let raw = &self.input[part.span.start..part.span.end];
        let (zoned, display, is_now) = match raw.len() {
            3 if arguments.is_some() && raw.eq_ignore_ascii_case("now") => (true, "NOW", true),
            14 if raw.eq_ignore_ascii_case("localtimestamp") => (false, "LOCALTIMESTAMP", false),
            17 if raw.eq_ignore_ascii_case("current_timestamp") => {
                (true, "CURRENT_TIMESTAMP", false)
            }
            _ => return Ok(None),
        };
        let precision = match arguments {
            None => hawdb_core::TimestampPrecision::DEFAULT,
            Some([]) if !is_now => {
                return Err(semantic(format!(
                    "{display} takes no parentheses without a precision"
                )))
            }
            Some([]) => hawdb_core::TimestampPrecision::DEFAULT,
            Some(
                [S {
                    kind: E::Literal(L::Number(span)),
                    ..
                }],
            ) if !is_now => self.input[span.start..span.end]
                .parse::<u8>()
                .ok()
                .and_then(hawdb_core::TimestampPrecision::new)
                .ok_or_else(|| {
                    semantic(format!(
                        "{display} precision must be an integer between 0 and 6"
                    ))
                })?,
            Some(_) if is_now => return Err(semantic("now() takes no arguments")),
            Some(_) => {
                return Err(semantic(format!(
                    "{display} accepts only an integer precision"
                )))
            }
        };
        Ok(Some(hawdb_core::sql_timestamp::TimestampType {
            zoned,
            precision,
        }))
    }
    /// Lowers `TIMESTAMP 'text'`, `TIMESTAMPTZ 'text'` and
    /// `TIMESTAMP WITH[OUT] TIME ZONE 'text'` to a host temporal value. Other
    /// typed strings (DATE, TIME, INTERVAL) remain unsupported.
    fn typed_string(
        &self,
        data_type: &syntax::Identifier,
        time_zone: Option<syntax::TimeZoneSyntax>,
        value: syntax::Span,
    ) -> Result<Value> {
        let raw = if data_type.quoted {
            ""
        } else {
            &self.input[data_type.span.start..data_type.span.end]
        };
        let zoned = match raw.len() {
            9 if raw.eq_ignore_ascii_case("timestamp")
                && matches!(time_zone, None | Some(syntax::TimeZoneSyntax::Without)) =>
            {
                false
            }
            9 if raw.eq_ignore_ascii_case("timestamp")
                && time_zone == Some(syntax::TimeZoneSyntax::With) =>
            {
                true
            }
            11 if raw.eq_ignore_ascii_case("timestamptz") && time_zone.is_none() => true,
            _ => {
                return Err(semantic(format!(
                    "unsupported PostgreSQL typed literal {}",
                    &self.input[data_type.span.start..data_type.span.end]
                )))
            }
        };
        let text = decode_string(&self.input[value.start..value.end])?;
        hawdb_core::sql_timestamp::TimestampCast::Timestamp(
            hawdb_core::sql_timestamp::TimestampType {
                zoned,
                precision: hawdb_core::TimestampPrecision::DEFAULT,
            },
        )
        .apply(&Value::String(text))
    }
    /// Recognizes CAST targets TEXT, TIMESTAMP[(p)] [WITH[OUT] TIME ZONE] and
    /// TIMESTAMPTZ[(p)]. Other targets are numeric casts.
    pub(in crate::parser) fn timestamp_cast_type(
        &self,
        name: &syntax::QualifiedName,
        parameters: &[syntax::Span],
        time_zone: Option<syntax::TimeZoneSyntax>,
    ) -> Result<Option<hawdb_core::sql_timestamp::TimestampCast>> {
        use hawdb_core::sql_timestamp::{TimestampCast, TimestampType};
        let [part] = name.parts.as_slice() else {
            return Ok(None);
        };
        // DOUBLE PRECISION spans two words; it is never a timestamp target.
        if part.quoted || self.input[part.span.start..part.span.end].contains(char::is_whitespace) {
            return Ok(None);
        }
        let raw = &self.input[part.span.start..part.span.end];
        let is_text = raw.len() == 4 && raw.eq_ignore_ascii_case("text");
        let is_timestamp = raw.len() == 9 && raw.eq_ignore_ascii_case("timestamp");
        let is_timestamptz = raw.len() == 11 && raw.eq_ignore_ascii_case("timestamptz");
        let zoned = match time_zone {
            None if is_text && parameters.is_empty() => return Ok(Some(TimestampCast::Text)),
            None | Some(syntax::TimeZoneSyntax::Without) if is_timestamp => false,
            Some(syntax::TimeZoneSyntax::With) if is_timestamp => true,
            None if is_timestamptz => true,
            Some(_) => {
                return Err(semantic(
                    "WITH or WITHOUT TIME ZONE requires the TIMESTAMP type",
                ))
            }
            None if is_text => return Err(semantic("TEXT does not accept type modifiers")),
            None => return Ok(None),
        };
        let precision = match parameters {
            [] => hawdb_core::TimestampPrecision::DEFAULT,
            [span] => self.input[span.start..span.end]
                .trim()
                .parse::<u8>()
                .ok()
                .and_then(hawdb_core::TimestampPrecision::new)
                .ok_or_else(|| {
                    semantic("TIMESTAMP precision must be an integer between 0 and 6")
                })?,
            _ => return Err(semantic("TIMESTAMP accepts one precision modifier")),
        };
        Ok(Some(TimestampCast::Timestamp(TimestampType {
            zoned,
            precision,
        })))
    }
    pub(in crate::parser) fn numeric_cast_type(
        &self,
        name: &syntax::QualifiedName,
        parameters: &[syntax::Span],
    ) -> Result<hawdb_core::numeric::NumericType> {
        use hawdb_core::numeric::NumericType;
        let [part] = name.parts.as_slice() else {
            if self.statement_tokens.is_some()
                && name
                    .parts
                    .first()
                    .is_some_and(|part| !part.quoted && statement_numeric_name(&self.ident(part)))
            {
                return Err(HawDBError::Parse(
                    "builtin numeric types must be unqualified".into(),
                ));
            }
            return Err(semantic("CAST requires an unqualified numeric type"));
        };
        let name = self.ident(part);
        if let Some(tokens) = self.statement_tokens {
            if part.quoted {
                return Err(semantic("CAST requires a numeric target type"));
            }
            let first = tokens.partition_point(|token| token.span.start < part.span.start);
            let last = tokens.partition_point(|token| token.span.end < part.span.end);
            if last == first + 1
                && tokens[first].is_keyword(self.input, "DOUBLE")
                && tokens[last].is_keyword(self.input, "PRECISION")
            {
                return self.statement_numeric_cast_type("double precision", parameters, tokens);
            }
            return self.statement_numeric_cast_type(&name, parameters, tokens);
        }
        if !matches!(name.as_str(), "decimal" | "numeric" | "dec") && !parameters.is_empty() {
            return Err(semantic("invalid numeric CAST type parameters"));
        }
        Ok(match name.as_str() {
            "bigint" | "int8" => NumericType::BigInt,
            "double precision" | "float8" => NumericType::DoublePrecision,
            "decimal" | "numeric" | "dec" => NumericType::Decimal(self.decimal_type(parameters)?),
            _ => return Err(semantic("CAST requires a numeric target type")),
        })
    }
    // Statement casts retain the numeric aliases accepted by DDL/DML. SELECT
    // has a narrower cast contract. Modifiers come from matched lexer tokens;
    // whitespace and comments between a sign and its digits are not reparsed.
    fn statement_numeric_cast_type(
        &self,
        name: &str,
        parameters: &[syntax::Span],
        tokens: &[syntax::Token],
    ) -> Result<hawdb_core::numeric::NumericType> {
        use hawdb_core::numeric::NumericType;
        if !statement_numeric_name(name) {
            return Err(semantic("CAST requires a numeric target type"));
        }
        if matches!(name, "float8" | "double precision") && !parameters.is_empty() {
            return Err(HawDBError::Parse("unexpected numeric type modifier".into()));
        }
        if matches!(
            name,
            "bigint" | "int8" | "int" | "integer" | "int4" | "smallint" | "int2" | "tinyint"
        ) && parameters.len() > 1
        {
            return Err(HawDBError::Parse(
                "integer CAST types accept one modifier".into(),
            ));
        }
        let invalid = || HawDBError::Parse("numeric type modifiers require integers".into());
        let parameter = |span: syntax::Span, signed: bool| -> Result<(bool, u64)> {
            let first = tokens.partition_point(|token| token.span.start < span.start);
            let last = tokens.partition_point(|token| token.span.end < span.end);
            let sign = tokens[first].kind;
            if first != last
                && !(signed
                    && first + 1 == last
                    && matches!(sign, syntax::TokenKind::Minus | syntax::TokenKind::Plus))
            {
                return Err(invalid());
            }
            if tokens[last].kind != syntax::TokenKind::Number {
                return Err(invalid());
            }
            // The statement dialect tokenizes an immediately following slash
            // as part of a PostgreSQL minus operator, rather than a comment.
            if sign == syntax::TokenKind::Minus
                && self.input.as_bytes().get(tokens[first].span.end) == Some(&b'/')
            {
                return Err(invalid());
            }
            let value = tokens[last]
                .text(self.input)
                .parse::<u64>()
                .map_err(|_| invalid())?;
            Ok((sign == syntax::TokenKind::Minus, value))
        };
        let precision = parameters
            .first()
            .map(|span| parameter(*span, false).map(|(_, value)| value))
            .transpose()?;
        let scale = parameters
            .get(1)
            .map(|span| -> Result<i64> {
                let (negative, magnitude) = parameter(*span, true)?;
                let value = i64::try_from(magnitude).map_err(|_| invalid())?;
                Ok(if negative { -value } else { value })
            })
            .transpose()?;
        match name {
            "bigint" | "int8" if scale.is_none() => Ok(NumericType::BigInt),
            "int" | "integer" | "int4" | "smallint" | "int2" | "tinyint"
                if parameters.is_empty() =>
            {
                Ok(NumericType::BigInt)
            }
            "float8" | "double precision" => Ok(NumericType::DoublePrecision),
            "float"
                if scale.is_none() && precision.is_none_or(|value| (25..=53).contains(&value)) =>
            {
                Ok(NumericType::DoublePrecision)
            }
            "decimal" | "numeric" | "dec" => {
                let precision = u8::try_from(precision.unwrap_or(38))
                    .map_err(|_| semantic("Decimal precision must be 1..38"))?;
                let scale = u8::try_from(scale.unwrap_or(0))
                    .map_err(|_| semantic("Decimal scale must be 0..precision"))?;
                hawdb_core::DecimalType::new(precision, scale)
                    .map(NumericType::Decimal)
                    .map_err(|error| semantic(error.to_string()))
            }
            _ => Err(semantic("unsupported numeric CAST type modifiers")),
        }
    }
    pub(in crate::parser) fn decimal_type(
        &self,
        parameters: &[syntax::Span],
    ) -> Result<hawdb_core::DecimalType> {
        let invalid = || semantic("invalid Decimal type parameters");
        let number = |span: &syntax::Span| {
            self.input[span.start..span.end]
                .parse::<u8>()
                .map_err(|_| invalid())
        };
        let (precision, scale) = match parameters {
            [] => (38, 0),
            [p] => (number(p)?, 0),
            [p, s] => (number(p)?, number(s)?),
            _ => return Err(invalid()),
        };
        hawdb_core::DecimalType::new(precision, scale).map_err(|e| semantic(e.to_string()))
    }
    fn literal_span(&self, value: &S) -> SqlSourceSpan {
        match &value.kind {
            E::Unary { expression, .. } | E::Parenthesized(expression) => {
                self.literal_span(expression)
            }
            _ => self.span(value.span),
        }
    }
    pub(in crate::parser) fn bound(&self, value: &S) -> Result<SqlBound> {
        match self.literal(value)? {
            SqlValue::Literal(Value::Int(v)) if v >= 0 => Ok(SqlBound::Literal(v as u64)),
            SqlValue::Parameter(p) => Ok(SqlBound::Parameter(p)),
            _ => Err(semantic(
                "LIMIT/OFFSET must be non-negative integers or PostgreSQL parameters",
            )),
        }
    }
    #[cfg_attr(not(target_arch = "wasm32"), stacksafe::stacksafe)]
    pub(in crate::parser) fn lower(&self, value: &S, position: P) -> Result<crate::Expr> {
        use P::{
            Column, Having, HavingScalar, Predicate, PredicateScalar, Scalar, Value as Literal,
        };
        let having = matches!(position, Having | HavingScalar);
        let operand = if having {
            HavingScalar
        } else {
            PredicateScalar
        };
        match position {
            Column => Ok(expression(
                ExprKind::Column(self.column(value)?),
                self.span(value.span),
            )),
            Literal => Ok(expression(
                ExprKind::Value(self.literal(value)?),
                self.literal_span(value),
            )),
            Scalar | HavingScalar | PredicateScalar if self.current_timestamp(value)?.is_some() => {
                let kind = self
                    .current_timestamp(value)?
                    .expect("checked clock function");
                let span = self.span(value.span);
                Ok(expression(
                    ExprKind::Value(SqlValue::Expression(Box::new(expression(
                        ExprKind::CurrentTimestamp(kind),
                        span,
                    )))),
                    span,
                ))
            }
            Scalar | HavingScalar | PredicateScalar => match &value.kind {
                E::Parenthesized(inner) => self.lower(inner, position),
                E::Column(_) => self.lower(value, Column),
                E::Parameter(_) | E::Literal(_) | E::TypedString { .. } => {
                    self.lower(value, Literal)
                }
                E::Unary {
                    operator: syntax::UnaryOperatorSyntax::Plus,
                    expression: inner,
                } => self.lower(inner, position),
                E::Unary {
                    operator: syntax::UnaryOperatorSyntax::Minus,
                    expression: inner,
                } => {
                    if let E::Literal(L::Number(span)) = inner.kind {
                        return Ok(expression(
                            ExprKind::Value(SqlValue::Literal(super::super::lower_number(
                                &format!("-{}", &self.input[span.start..span.end]),
                            )?)),
                            self.span(inner.span),
                        ));
                    }
                    let inner = self.lower(inner, position)?;
                    let span = inner.span;
                    Ok(expression(ExprKind::Negate(Box::new(inner)), span))
                }
                E::Binary {
                    left,
                    operator,
                    right,
                } => {
                    use hawdb_core::numeric::NumericBinaryOp as N;
                    use syntax::BinaryOperatorSyntax as B;
                    if matches!(operator, B::JsonGet | B::JsonGetText) {
                        let left = self.lower(left, position)?;
                        let right = self.lower(right, position)?;
                        let span = union(left.span, right.span);
                        return Ok(expression(
                            ExprKind::JsonExtract {
                                left: Box::new(left),
                                right: Box::new(right),
                                as_text: *operator == B::JsonGetText,
                            },
                            span,
                        ));
                    }
                    let op = match operator {
                        B::Add => N::Add,
                        B::Subtract => N::Subtract,
                        B::Multiply => N::Multiply,
                        B::Divide => N::Divide,
                        B::Modulo => N::Remainder,
                        _ => return Err(semantic("unsupported numeric operator")),
                    };
                    let left = self.lower(left, position)?;
                    let right = self.lower(right, position)?;
                    let span = union(left.span, right.span);
                    Ok(expression(
                        ExprKind::Arithmetic {
                            left: Box::new(left),
                            op,
                            right: Box::new(right),
                        },
                        span,
                    ))
                }
                E::Cast {
                    expression: inner,
                    data_type,
                    type_parameters,
                    time_zone,
                } => {
                    if let Some(target) =
                        self.timestamp_cast_type(data_type, type_parameters, *time_zone)?
                    {
                        let inner = self.lower(inner, position)?;
                        let span = inner.span;
                        // Fold literal operands so that constants reach index
                        // bounds and assignments as native values.
                        if let ExprKind::Value(SqlValue::Literal(value)) = &inner.kind {
                            return Ok(expression(
                                ExprKind::Value(SqlValue::Literal(target.apply(value)?)),
                                span,
                            ));
                        }
                        return Ok(expression(
                            ExprKind::TimestampCast {
                                expression: Box::new(inner),
                                target,
                            },
                            span,
                        ));
                    }
                    let target = self.numeric_cast_type(data_type, type_parameters)?;
                    let inner = self.lower(inner, position)?;
                    let span = inner.span;
                    Ok(expression(
                        ExprKind::Cast {
                            expression: Box::new(inner),
                            target,
                        },
                        span,
                    ))
                }
                E::Function { .. } | E::Filtered { .. } => self.function(value, position),
                E::Over { function, window } => self.window_function(function, window, position),
                _ => Err(semantic("unsupported PostgreSQL projection expression")),
            },
            Predicate | Having => match &value.kind {
                E::Parenthesized(inner) => self.lower(inner, position),
                E::Unary {
                    operator: syntax::UnaryOperatorSyntax::Not,
                    expression: inner,
                } => {
                    let inner = self.lower(inner, position)?;
                    let span = inner.span;
                    Ok(expression(ExprKind::Not(Box::new(inner)), span))
                }
                E::Binary {
                    left,
                    operator,
                    right,
                } => {
                    use syntax::BinaryOperatorSyntax as B;
                    if matches!(operator, B::And | B::Or) {
                        let left = self.lower(left, position)?;
                        let right = self.lower(right, position)?;
                        let span = union(left.span, right.span);
                        let kind = if *operator == B::And {
                            ExprKind::And(Box::new(left), Box::new(right))
                        } else {
                            ExprKind::Or(Box::new(left), Box::new(right))
                        };
                        return Ok(expression(kind, span));
                    }
                    let op = match operator {
                        B::Equal => SqlComparisonOp::Eq,
                        B::NotEqual => SqlComparisonOp::NotEq,
                        B::Less => SqlComparisonOp::Lt,
                        B::LessOrEqual => SqlComparisonOp::Lte,
                        B::Greater => SqlComparisonOp::Gt,
                        B::GreaterOrEqual => SqlComparisonOp::Gte,
                        _ => return Err(semantic("unsupported PostgreSQL predicate operator")),
                    };
                    match (row_fields(left), row_fields(right)) {
                        (Some(left_fields), Some(right_fields)) => {
                            if left_fields.len() != right_fields.len() {
                                return Err(semantic(
                                    "row comparison requires the same number of fields on both sides",
                                ));
                            }
                            let left = left_fields
                                .iter()
                                .map(|field| self.lower(field, operand))
                                .collect::<Result<Vec<_>>>()?;
                            let right = right_fields
                                .iter()
                                .map(|field| self.lower(field, operand))
                                .collect::<Result<Vec<_>>>()?;
                            return Ok(expression(
                                ExprKind::RowCompare { left, op, right },
                                self.span(value.span),
                            ));
                        }
                        (Some(_), None) | (None, Some(_)) => {
                            return Err(semantic(
                                "row comparison requires row constructors on both sides",
                            ));
                        }
                        (None, None) => {}
                    }
                    let left = self.lower(left, operand)?;
                    let right = self.lower(right, operand)?;
                    let span = union(left.span, right.span);
                    Ok(expression(
                        ExprKind::Compare {
                            left: Box::new(left),
                            op,
                            right: Box::new(right),
                        },
                        span,
                    ))
                }
                E::InList {
                    expression: left,
                    values,
                    negated,
                } => {
                    let left = self.lower(left, operand)?;
                    let values = values
                        .iter()
                        .map(|v| self.lower(v, operand))
                        .collect::<Result<Vec<_>>>()?;
                    let span = values.iter().fold(left.span, |span, v| union(span, v.span));
                    Ok(expression(
                        ExprKind::InList {
                            left: Box::new(left),
                            values,
                            negated: *negated,
                        },
                        span,
                    ))
                }
                E::Like {
                    expression: left,
                    pattern,
                    escape,
                    negated,
                    case_insensitive,
                } => {
                    let left = self.lower(left, operand)?;
                    let pattern =
                        self.lower(pattern, if having { HavingScalar } else { Literal })?;
                    let escape = match escape.as_deref() {
                        None => SqlLikeEscape::Character('\\'),
                        Some(S {
                            kind: E::Literal(L::String(span)),
                            ..
                        }) => {
                            let raw = decode_string(&self.input[span.start..span.end])?;
                            let mut chars = raw.chars();
                            match (chars.next(), chars.next()) {
                                (None, _) => SqlLikeEscape::Disabled,
                                (Some(c), None) => SqlLikeEscape::Character(c),
                                _ => {
                                    return Err(semantic(
                                        "LIKE ESCAPE must contain at most one Unicode scalar",
                                    ))
                                }
                            }
                        }
                        _ => return Err(semantic("LIKE ESCAPE must be a string literal")),
                    };
                    let span = union(left.span, pattern.span);
                    Ok(expression(
                        ExprKind::Like {
                            left: Box::new(left),
                            pattern: Box::new(pattern),
                            case_insensitive: *case_insensitive,
                            negated: *negated,
                            escape,
                        },
                        span,
                    ))
                }
                E::IsNull {
                    expression: inner,
                    negated,
                } => {
                    let inner = self.lower(inner, operand)?;
                    let span = inner.span;
                    Ok(expression(
                        ExprKind::IsNull {
                            expression: Box::new(inner),
                            negated: *negated,
                        },
                        span,
                    ))
                }
                E::Over { .. } => Err(semantic(
                    "window functions are not allowed in WHERE or HAVING",
                )),
                _ if having => self.lower(value, HavingScalar),
                _ => Err(semantic("unsupported PostgreSQL predicate expression")),
            },
        }
    }
    fn function(&self, value: &S, position: P) -> Result<crate::Expr> {
        let (function, filter) = match &value.kind {
            E::Filtered {
                function,
                predicate,
            } => (function.as_ref(), Some(predicate.as_ref())),
            _ => (value, None),
        };
        let E::Function {
            name,
            arguments,
            distinct,
        } = &function.kind
        else {
            return Err(semantic("FILTER requires a function"));
        };
        let [identifier] = name.parts.as_slice() else {
            return Err(semantic(
                "qualified PostgreSQL function names are not supported",
            ));
        };
        let name = self.ident(identifier);
        if matches!(position, P::PredicateScalar)
            && !matches!(
                name.as_str(),
                "octet_length"
                    | "json_extract_path"
                    | "json_extract_path_text"
                    | "json_typeof"
                    | "json_array_length"
            )
        {
            return Err(semantic("unsupported PostgreSQL predicate function"));
        }
        let mut span = self.span(identifier.span);
        let arguments = arguments
            .iter()
            .map(|arg| match &arg.kind {
                E::Wildcard(None) => Ok(SqlFunctionArgument::Wildcard),
                E::Wildcard(Some(_)) => Err(semantic(
                    "named and qualified-wildcard PostgreSQL function arguments are not supported",
                )),
                _ => {
                    let arg = self.lower(arg, position)?;
                    span = union(span, arg.span);
                    Ok(SqlFunctionArgument::Expression(arg))
                }
            })
            .collect::<Result<Vec<_>>>()?;
        let filter = filter
            .map(|f| self.lower(f, P::Predicate).map(Box::new))
            .transpose()?;
        if let Some(filter) = &filter {
            span = union(span, filter.span);
        }
        if hawdb_core::VectorDistance::from_function_name(&name).is_some() {
            if *distinct
                || filter.is_some()
                || arguments.len() != 2
                || arguments
                    .iter()
                    .any(|arg| matches!(arg, SqlFunctionArgument::Wildcard))
            {
                return Err(semantic("vector distance requires exactly two scalar arguments without DISTINCT or FILTER"));
            }
        } else {
            match name.as_str() {
                "count" | "sum" => {}
                "min"
                | "max"
                | "coalesce"
                | "octet_length"
                | "uuidv7"
                | "version"
                | "json_extract_path"
                | "json_extract_path_text"
                | "json_typeof"
                | "json_array_length"
                    if filter.is_none() => {}
                "min"
                | "max"
                | "coalesce"
                | "octet_length"
                | "uuidv7"
                | "version"
                | "json_extract_path"
                | "json_extract_path_text"
                | "json_typeof"
                | "json_array_length" => {
                    return Err(semantic(
                        "FILTER is supported only for COUNT and SUM aggregates",
                    ))
                }
                _ if crate::SqlWindowFunctionKind::from_name(&name).is_some() => {
                    return Err(semantic(format!(
                        "window function {name} requires an OVER clause"
                    )))
                }
                _ => return Err(semantic(format!("unsupported PostgreSQL function {name}"))),
            }
        }
        Ok(expression(
            ExprKind::Function {
                name,
                arguments,
                distinct: *distinct,
                filter,
            },
            span,
        ))
    }

    fn window_function(
        &self,
        function: &S,
        window: &syntax::WindowSpecSyntax,
        position: P,
    ) -> Result<crate::Expr> {
        if !matches!(position, P::Scalar) {
            return Err(semantic(
                "window functions are only allowed in SELECT projections",
            ));
        }
        if matches!(function.kind, E::Filtered { .. }) {
            return Err(semantic(
                "FILTER is not implemented for non-aggregate window functions",
            ));
        }
        let E::Function {
            name,
            arguments,
            distinct,
        } = &function.kind
        else {
            return Err(semantic("OVER requires a window function"));
        };
        if *distinct {
            return Err(semantic("DISTINCT is not implemented for window functions"));
        }
        let [identifier] = name.parts.as_slice() else {
            return Err(semantic(
                "qualified PostgreSQL window function names are not supported",
            ));
        };
        let fn_name = self.ident(identifier);
        let Some(kind) = crate::SqlWindowFunctionKind::from_name(&fn_name) else {
            return Err(semantic(format!(
                "unsupported PostgreSQL window function {fn_name}"
            )));
        };
        let mut lowered_args = Vec::with_capacity(arguments.len());
        for arg in arguments {
            if matches!(arg.kind, E::Wildcard(_)) {
                return Err(semantic(format!(
                    "window function {fn_name} does not accept wildcard arguments"
                )));
            }
            let lowered = self.lower(arg, P::Scalar)?;
            let mut nested = false;
            lowered.visit(&mut |node| {
                if matches!(node.kind, ExprKind::Window { .. }) {
                    nested = true;
                }
            });
            if nested {
                return Err(semantic("window function calls cannot be nested"));
            }
            lowered_args.push(lowered);
        }
        match kind {
            crate::SqlWindowFunctionKind::RowNumber
            | crate::SqlWindowFunctionKind::Rank
            | crate::SqlWindowFunctionKind::DenseRank => {
                if !lowered_args.is_empty() {
                    return Err(semantic(format!(
                        "window function {fn_name} takes 0 arguments"
                    )));
                }
            }
            crate::SqlWindowFunctionKind::Lag | crate::SqlWindowFunctionKind::Lead => {
                if lowered_args.is_empty() || lowered_args.len() > 3 {
                    return Err(semantic(format!(
                        "window function {fn_name} takes between 1 and 3 arguments"
                    )));
                }
            }
        }
        let mut partition_by = Vec::with_capacity(window.partition_by.len());
        for expr in &window.partition_by {
            let lowered = self.lower(expr, P::Scalar)?;
            let mut nested = false;
            lowered.visit(&mut |node| {
                if matches!(node.kind, ExprKind::Window { .. }) {
                    nested = true;
                }
            });
            if nested {
                return Err(semantic("window function calls cannot be nested"));
            }
            partition_by.push(lowered);
        }
        let mut order_by = Vec::with_capacity(window.order_by.len());
        for item in &window.order_by {
            let lowered = self.lower(&item.expression, P::Scalar)?;
            let mut nested = false;
            lowered.visit(&mut |node| {
                if matches!(node.kind, ExprKind::Window { .. }) {
                    nested = true;
                }
            });
            if nested {
                return Err(semantic("window function calls cannot be nested"));
            }
            order_by.push(crate::SqlOrderItem {
                expression: lowered,
                direction: match item.direction {
                    Some(syntax::OrderDirectionSyntax::Descending) => {
                        crate::SqlOrderDirection::Desc
                    }
                    _ => crate::SqlOrderDirection::Asc,
                },
                nulls: match item.nulls {
                    Some(syntax::NullOrderSyntax::First) => crate::SqlNullOrder::First,
                    Some(syntax::NullOrderSyntax::Last) => crate::SqlNullOrder::Last,
                    None => crate::SqlNullOrder::DialectDefault,
                },
            });
        }
        let span = union(self.span(function.span), self.span(window.span));
        Ok(expression(
            ExprKind::Window {
                function: kind,
                arguments: lowered_args,
                window: Box::new(crate::SqlWindowSpec {
                    partition_by,
                    order_by,
                }),
            },
            span,
        ))
    }
}

/// Decode a single already matched SQL string token, without a SQL parser or
/// a second tokenizer. PostgreSQL E-byte escapes retain the existing ASCII and
/// NUL admission policy; U& literals use four or six hexadecimal digits.
fn decode_string(raw: &str) -> Result<String> {
    if raw.starts_with('$') {
        return Err(semantic("unsupported PostgreSQL dollar-quoted literal"));
    }
    let (prefix, body) = if raw.starts_with('e') || raw.starts_with('E') {
        (1, &raw[2..raw.len() - 1])
    } else if raw.starts_with("U&") || raw.starts_with("u&") {
        (2, &raw[3..raw.len() - 1])
    } else {
        (0, &raw[1..raw.len() - 1])
    };
    let mut chars = body.chars().peekable();
    let mut out = String::with_capacity(body.len());
    let invalid = || HawDBError::Parse("invalid escaped string literal".into());
    while let Some(c) = chars.next() {
        if c == '\'' && chars.peek() == Some(&'\'') {
            chars.next();
            out.push('\'');
            continue;
        }
        if c != '\\' || prefix == 0 {
            out.push(c);
            continue;
        }
        let next = chars.next().ok_or_else(invalid)?;
        let decoded = if prefix == 2 {
            if next == '\\' {
                '\\'
            } else {
                let (digits, first) = if next == '+' {
                    (6, None)
                } else {
                    (4, Some(next))
                };
                read_hex(&mut chars, digits, first)
                    .and_then(char::from_u32)
                    .ok_or_else(invalid)?
            }
        } else {
            match next {
                'b' => '\u{8}',
                'f' => '\u{c}',
                'n' => '\n',
                'r' => '\r',
                't' => '\t',
                'u' | 'U' => read_hex(&mut chars, if next == 'u' { 4 } else { 8 }, None)
                    .and_then(char::from_u32)
                    .ok_or_else(invalid)?,
                'x' => {
                    let mut value = 0;
                    let mut count = 0;
                    while count < 2 && chars.peek().is_some_and(|c| c.is_ascii_hexdigit()) {
                        value = value * 16 + chars.next().unwrap().to_digit(16).unwrap();
                        count += 1;
                    }
                    if count == 0 {
                        'x'
                    } else {
                        char::from_u32(value)
                            .filter(|_| value < 128)
                            .ok_or_else(invalid)?
                    }
                }
                '0'..='7' => {
                    let mut value = next.to_digit(8).unwrap();
                    let mut count = 1;
                    while count < 3 && chars.peek().is_some_and(|c| matches!(c, '0'..='7')) {
                        value = value * 8 + chars.next().unwrap().to_digit(8).unwrap();
                        count += 1;
                    }
                    let byte = value & 255;
                    char::from_u32(byte)
                        .filter(|_| byte < 128)
                        .ok_or_else(invalid)?
                }
                c => c,
            }
        };
        if prefix == 1 && decoded == '\0' {
            return Err(invalid());
        }
        out.push(decoded);
    }
    Ok(out)
}
fn read_hex(
    chars: &mut impl Iterator<Item = char>,
    digits: usize,
    first: Option<char>,
) -> Option<u32> {
    let mut value = 0;
    let mut consumed = 0;
    if let Some(c) = first {
        value = c.to_digit(16)?;
        consumed = 1;
    }
    while consumed < digits {
        value = value
            .checked_mul(16)?
            .checked_add(chars.next()?.to_digit(16)?)?;
        consumed += 1;
    }
    Some(value)
}

impl Lowerer<'_> {
    pub(in crate::parser) fn is_text_search_call(
        &self,
        name: &syntax::QualifiedName,
    ) -> Result<bool> {
        let name = self.name(name)?;
        Ok(name.schema.is_none() && name.name == "text_search")
    }

    /// `text_search(index, query, top_k => k)`. Arguments are literals or
    /// positional parameters; the runtime validates their types after binding.
    pub(in crate::parser) fn text_search_call(
        &self,
        args: &[syntax::TableFunctionArgumentSyntax],
    ) -> Result<SqlTextSearch> {
        const USAGE: &str = "text_search requires index and query arguments and top_k => k";
        let [index, query, options @ ..] = args else {
            return Err(semantic(USAGE));
        };
        if index.name.is_some() || query.name.is_some() {
            return Err(semantic(USAGE));
        }
        let mut top_k = None;
        for arg in options {
            let Some(name) = &arg.name else {
                return Err(semantic("text_search options must be named"));
            };
            let slot = if self.ident_matches_lower(name, "top_k") {
                &mut top_k
            } else {
                return Err(semantic("unknown text_search option"));
            };
            if slot.replace(self.literal(&arg.expression)?).is_some() {
                return Err(semantic("duplicate text_search option"));
            }
        }
        Ok(SqlTextSearch {
            index: self.literal(&index.expression)?,
            query: self.literal(&query.expression)?,
            top_k: top_k.ok_or_else(|| semantic(USAGE))?,
        })
    }

    pub(in crate::parser) fn vector_call(
        &self,
        name: &syntax::QualifiedName,
        args: &[syntax::TableFunctionArgumentSyntax],
    ) -> Result<SqlVectorIndexSearch> {
        if !matches!(
            name.parts.as_slice(),
            [single] if self.ident_matches_lower(single, "vector_index_search")
        ) {
            return Err(semantic("unsupported SQL table function"));
        }
        let [index, embedding, options @ ..] = args else {
            return Err(semantic(
                "vector_index_search requires index and embedding arguments",
            ));
        };
        if index.name.is_some() || embedding.name.is_some() {
            return Err(semantic(
                "vector_index_search requires index and embedding arguments",
            ));
        }
        let (mut candidates, mut top_k, mut mode, mut max_work) = (None, None, None, None);
        for arg in options {
            let Some(name) = &arg.name else {
                return Err(semantic("vector index options must be named"));
            };
            let slot = if self.ident_matches_lower(name, "candidates") {
                &mut candidates
            } else if self.ident_matches_lower(name, "top_k") {
                &mut top_k
            } else if self.ident_matches_lower(name, "mode") {
                &mut mode
            } else if self.ident_matches_lower(name, "max_work") {
                &mut max_work
            } else {
                return Err(semantic("unknown vector index option"));
            };
            if slot.replace(self.literal(&arg.expression)?).is_some() {
                return Err(semantic("duplicate vector index option"));
            }
        }
        use hawdb_core::VectorIndexQueryMode as Mode;
        let mode = match mode {
            None => Mode::AnnWindow,
            Some(SqlValue::Literal(Value::String(mode))) => Mode::parse(&mode)?,
            _ => return Err(semantic("vector index mode must be a string literal")),
        };
        let required = || {
            semantic(if mode == Mode::Exact {
                "exact vector search requires explicit top_k"
            } else {
                "vector index requires explicit candidates and top_k"
            })
        };
        match mode {
            Mode::AnnWindow | Mode::FilteredAnn if candidates.is_none() => return Err(required()),
            Mode::Exact if candidates.is_some() => {
                return Err(semantic("exact vector search does not accept candidates"))
            }
            _ => {}
        }
        if mode.requires_eligible_domain() != max_work.is_some() {
            return Err(semantic(
                "max_work is required for exact and filtered_ann vector search only",
            ));
        }
        Ok(SqlVectorIndexSearch {
            index: self.literal(&index.expression)?,
            embedding: self.literal(&embedding.expression)?,
            mode,
            max_work,
            candidates,
            top_k: top_k.ok_or_else(required)?,
        })
    }
}

#[cfg(test)]
mod owned_expr_zero_clone_tests {
    use crate::prepare_postgres_sql;

    #[test]
    fn name_column_and_keyword_lowering_preserve_semantics_and_errors() {
        // 1. 1-part, 2-part, quoted with "" escape, and 3-part rejected table names.
        assert!(prepare_postgres_sql("SELECT a FROM Users").is_ok());
        assert!(prepare_postgres_sql("SELECT public.a FROM Public.Users").is_ok());
        assert!(prepare_postgres_sql("SELECT \"my\"\"col\" FROM \"my\"\"tbl\"").is_ok());
        let bad_tbl = prepare_postgres_sql("SELECT a FROM a.b.c").unwrap_err();
        assert!(bad_tbl
            .to_string()
            .contains("PostgreSQL SELECT currently supports one- or two-part table names"));

        // 2. 3-part column rejected, and 3-part column containing '\0' preserves null-byte error.
        let bad_col = prepare_postgres_sql("SELECT a.b.c FROM t").unwrap_err();
        assert!(bad_col
            .to_string()
            .contains("PostgreSQL SELECT currently supports one- or two-part column names"));
        let nul_col = prepare_postgres_sql("SELECT a.\"b\0\".c FROM t").unwrap_err();
        assert!(nul_col
            .to_string()
            .contains("column references cannot contain a null byte"));

        // 3. Timestamp keywords, typed strings, and casts.
        assert!(prepare_postgres_sql(
            "SELECT Current_Timestamp, LocalTimestamp, NOW(), TIMESTAMP '2026-12-31 00:00:00', CAST(x AS TEXT), CAST(x AS TimeStampTz) FROM t"
        )
        .is_ok());
        let bad_now = prepare_postgres_sql("SELECT now(1) FROM t").unwrap_err();
        assert!(bad_now.to_string().contains("now() takes no arguments"));
        let bad_ts = prepare_postgres_sql("SELECT CURRENT_TIMESTAMP() FROM t").unwrap_err();
        assert!(bad_ts
            .to_string()
            .contains("CURRENT_TIMESTAMP takes no parentheses without a precision"));

        // 4. Table-function option case rules: unquoted TOP_K / quoted "top_k" accepted, quoted "TOP_K" rejected.
        assert!(prepare_postgres_sql("SELECT * FROM text_search('idx', 'q', TOP_K => 5)").is_ok());
        assert!(
            prepare_postgres_sql("SELECT * FROM text_search('idx', 'q', \"top_k\" => 5)").is_ok()
        );
        let bad_opt = prepare_postgres_sql("SELECT * FROM text_search('idx', 'q', \"TOP_K\" => 5)")
            .unwrap_err();
        assert!(bad_opt.to_string().contains("unknown text_search option"));
    }
}
