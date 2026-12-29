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

//! Shared SQL expressions consumed by the frontend and relational optimizer.
//!
//! Syntax acceptance remains the SQL frontend's responsibility. Keeping the
//! representation here lets optimizer analysis avoid depending on the parser.

use hawdb_core::Value;

mod literal_coercion;
mod numeric;
pub use literal_coercion::NumericLiteralCoercion;
pub use numeric::{bind_constant_numeric, bind_sql_value};

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SqlValue {
    Literal(Value),
    Parameter(usize),
    /// A constant numeric expression, possibly containing parameters.
    Expression(Box<Expr>),
}

/// An owned SQL expression shared by predicates, projections and ordering.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Expr {
    pub kind: ExprKind,
    pub span: SqlSourceSpan,
}

/// Contributing token locations supplied by the frontend, not an exact text slice.
/// Zero locations represent expressions constructed without source information.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct SqlSourceSpan {
    pub start: SqlSourceLocation,
    pub end: SqlSourceLocation,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct SqlSourceLocation {
    pub line: u64,
    pub column: u64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ExprKind {
    Column(SqlColumnRef),
    Value(SqlValue),
    /// SQL `DEFAULT` placeholder in `INSERT ... VALUES (DEFAULT, ...)`.
    Default,
    Arithmetic {
        left: Box<Expr>,
        op: hawdb_core::numeric::NumericBinaryOp,
        right: Box<Expr>,
    },
    Negate(Box<Expr>),
    Cast {
        expression: Box<Expr>,
        target: hawdb_core::numeric::NumericType,
    },
    /// `CURRENT_TIMESTAMP[(p)]`, `now()` (zoned) or `LOCALTIMESTAMP[(p)]`
    /// (local). A constant bound on every execution from the pinned clock.
    CurrentTimestamp(hawdb_core::sql_timestamp::TimestampType),
    /// An explicit CAST between TEXT, TIMESTAMP and TIMESTAMPTZ.
    TimestampCast {
        expression: Box<Expr>,
        target: hawdb_core::sql_timestamp::TimestampCast,
    },
    /// PostgreSQL JSON extraction operator (`->` when `as_text` is false, `->>` when true).
    JsonExtract {
        left: Box<Expr>,
        right: Box<Expr>,
        as_text: bool,
    },
    Function {
        name: String,
        arguments: Vec<SqlFunctionArgument>,
        distinct: bool,
        filter: Option<Box<Expr>>,
    },
    /// PostgreSQL 18.0 window function call (`fn(...) OVER (...)`).
    Window {
        function: SqlWindowFunctionKind,
        arguments: Vec<Expr>,
        window: Box<SqlWindowSpec>,
    },
    And(Box<Expr>, Box<Expr>),
    Or(Box<Expr>, Box<Expr>),
    Not(Box<Expr>),
    Compare {
        left: Box<Expr>,
        op: SqlComparisonOp,
        right: Box<Expr>,
    },
    /// PostgreSQL row-constructor comparison. Fields are kept in source order
    /// so execution can stop at the first unequal or NULL pair and index
    /// planning can recognize a lexicographic composite bound.
    RowCompare {
        left: Vec<Expr>,
        op: SqlComparisonOp,
        right: Vec<Expr>,
    },
    InList {
        left: Box<Expr>,
        values: Vec<Expr>,
        negated: bool,
    },
    Like {
        left: Box<Expr>,
        pattern: Box<Expr>,
        case_insensitive: bool,
        negated: bool,
        escape: SqlLikeEscape,
    },
    IsNull {
        expression: Box<Expr>,
        negated: bool,
    },
}

/// Compatibility name for the shared expression tree.
pub type SqlExpression = Expr;
/// Compatibility name for expressions used in predicate positions.
pub type SqlPredicate = Expr;

impl Expr {
    pub fn unspanned(kind: ExprKind) -> Self {
        Self {
            kind,
            span: SqlSourceSpan::default(),
        }
    }

    pub fn column(column: SqlColumnRef) -> Self {
        Self::unspanned(ExprKind::Column(column))
    }

    pub fn value(value: SqlValue) -> Self {
        Self::unspanned(ExprKind::Value(value))
    }

    pub fn as_column(&self) -> Option<&SqlColumnRef> {
        match &self.kind {
            ExprKind::Column(column) => Some(column),
            _ => None,
        }
    }

    pub fn as_value(&self) -> Option<&SqlValue> {
        match &self.kind {
            ExprKind::Value(value) => Some(value),
            _ => None,
        }
    }

    pub fn require_column(&self) -> hawdb_core::Result<&SqlColumnRef> {
        self.as_column().ok_or_else(|| {
            hawdb_core::HawDBError::Semantic(
                "this SQL expression position requires a column reference".to_owned(),
            )
        })
    }

    pub fn require_value(&self) -> hawdb_core::Result<&SqlValue> {
        self.as_value().ok_or_else(|| {
            hawdb_core::HawDBError::Semantic(
                "this SQL expression position requires a literal or parameter".to_owned(),
            )
        })
    }

    /// Rewrites children before their parent while retaining source metadata.
    /// Changes made before a visitor error are not rolled back.
    #[cfg_attr(not(target_arch = "wasm32"), stacksafe::stacksafe)]
    pub fn try_visit_mut<E>(
        &mut self,
        visitor: &mut impl FnMut(&mut Self) -> std::result::Result<(), E>,
    ) -> std::result::Result<(), E> {
        match &mut self.kind {
            ExprKind::Value(SqlValue::Expression(expression)) => {
                expression.try_visit_mut(visitor)?
            }
            ExprKind::Column(_)
            | ExprKind::Value(_)
            | ExprKind::Default
            | ExprKind::CurrentTimestamp(_) => {}
            ExprKind::Function {
                arguments, filter, ..
            } => {
                for argument in arguments {
                    if let SqlFunctionArgument::Expression(expression) = argument {
                        expression.try_visit_mut(visitor)?;
                    }
                }
                if let Some(filter) = filter {
                    filter.try_visit_mut(visitor)?;
                }
            }
            ExprKind::Window {
                arguments, window, ..
            } => {
                for argument in arguments {
                    argument.try_visit_mut(visitor)?;
                }
                for expression in &mut window.partition_by {
                    expression.try_visit_mut(visitor)?;
                }
                for item in &mut window.order_by {
                    item.expression.try_visit_mut(visitor)?;
                }
            }
            ExprKind::And(left, right)
            | ExprKind::Or(left, right)
            | ExprKind::Compare { left, right, .. }
            | ExprKind::Arithmetic { left, right, .. }
            | ExprKind::JsonExtract { left, right, .. } => {
                left.try_visit_mut(visitor)?;
                right.try_visit_mut(visitor)?;
            }
            ExprKind::RowCompare { left, right, .. } => {
                for expression in left.iter_mut().chain(right) {
                    expression.try_visit_mut(visitor)?;
                }
            }
            ExprKind::Not(expression)
            | ExprKind::IsNull { expression, .. }
            | ExprKind::Negate(expression)
            | ExprKind::Cast { expression, .. }
            | ExprKind::TimestampCast { expression, .. } => expression.try_visit_mut(visitor)?,
            ExprKind::InList { left, values, .. } => {
                left.try_visit_mut(visitor)?;
                for value in values {
                    value.try_visit_mut(visitor)?;
                }
            }
            ExprKind::Like { left, pattern, .. } => {
                left.try_visit_mut(visitor)?;
                pattern.try_visit_mut(visitor)?;
            }
        }
        visitor(self)
    }

    /// Visits every expression once in source order, including aggregate FILTER.
    #[cfg_attr(not(target_arch = "wasm32"), stacksafe::stacksafe)]
    pub fn visit<'a>(&'a self, visitor: &mut impl FnMut(&'a Self)) {
        visitor(self);
        match &self.kind {
            ExprKind::Value(SqlValue::Expression(expression)) => expression.visit(visitor),
            ExprKind::Column(_)
            | ExprKind::Value(_)
            | ExprKind::Default
            | ExprKind::CurrentTimestamp(_) => {}
            ExprKind::Function {
                arguments, filter, ..
            } => {
                for argument in arguments {
                    if let SqlFunctionArgument::Expression(expression) = argument {
                        expression.visit(visitor);
                    }
                }
                if let Some(filter) = filter {
                    filter.visit(visitor);
                }
            }
            ExprKind::Window {
                arguments, window, ..
            } => {
                for argument in arguments {
                    argument.visit(visitor);
                }
                for expression in &window.partition_by {
                    expression.visit(visitor);
                }
                for item in &window.order_by {
                    item.expression.visit(visitor);
                }
            }
            ExprKind::And(left, right)
            | ExprKind::Or(left, right)
            | ExprKind::Compare { left, right, .. }
            | ExprKind::Arithmetic { left, right, .. }
            | ExprKind::JsonExtract { left, right, .. } => {
                left.visit(visitor);
                right.visit(visitor);
            }
            ExprKind::RowCompare { left, right, .. } => {
                for expression in left.iter().chain(right) {
                    expression.visit(visitor);
                }
            }
            ExprKind::Not(expression)
            | ExprKind::IsNull { expression, .. }
            | ExprKind::Negate(expression)
            | ExprKind::Cast { expression, .. }
            | ExprKind::TimestampCast { expression, .. } => expression.visit(visitor),
            ExprKind::InList { left, values, .. } => {
                left.visit(visitor);
                for value in values {
                    value.visit(visitor);
                }
            }
            ExprKind::Like { left, pattern, .. } => {
                left.visit(visitor);
                pattern.visit(visitor);
            }
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SqlFunctionArgument {
    Expression(SqlExpression),
    Wildcard,
}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub struct SqlColumnRef {
    pub qualifier: Option<String>,
    pub name: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SqlOrderItem {
    pub expression: Expr,
    pub direction: SqlOrderDirection,
    pub nulls: SqlNullOrder,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SqlWindowFunctionKind {
    RowNumber,
    Rank,
    DenseRank,
    Lag,
    Lead,
}

impl SqlWindowFunctionKind {
    pub fn from_name(name: &str) -> Option<Self> {
        match name {
            "row_number" => Some(Self::RowNumber),
            "rank" => Some(Self::Rank),
            "dense_rank" => Some(Self::DenseRank),
            "lag" => Some(Self::Lag),
            "lead" => Some(Self::Lead),
            _ => None,
        }
    }

    pub const fn as_str(self) -> &'static str {
        match self {
            Self::RowNumber => "row_number",
            Self::Rank => "rank",
            Self::DenseRank => "dense_rank",
            Self::Lag => "lag",
            Self::Lead => "lead",
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SqlWindowSpec {
    pub partition_by: Vec<Expr>,
    pub order_by: Vec<SqlOrderItem>,
}

/// A column-only index DDL specification, independent of query order expressions.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SqlIndexColumn {
    pub column: SqlColumnRef,
    pub direction: SqlOrderDirection,
    pub nulls: SqlNullOrder,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SqlOrderDirection {
    Asc,
    Desc,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SqlNullOrder {
    DialectDefault,
    First,
    Last,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SqlLikeEscape {
    Character(char),
    Disabled,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SqlComparisonOp {
    Eq,
    NotEq,
    Lt,
    Lte,
    Gt,
    Gte,
}

impl std::fmt::Display for SqlValue {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Literal(value) => write!(formatter, "{value}"),
            Self::Parameter(position) => write!(formatter, "${position}"),
            Self::Expression(expression) => write!(formatter, "{:?}", expression.kind),
        }
    }
}

#[cfg(all(test, not(target_arch = "wasm32")))]
mod stacksafe_tests {
    use super::*;

    #[test]
    fn deep_expr_visit_survives_256k_stack() {
        const DEPTH: usize = 600;
        let span = SqlSourceSpan {
            start: SqlSourceLocation { line: 1, column: 1 },
            end: SqlSourceLocation { line: 1, column: 1 },
        };
        let mut expr = Expr {
            kind: ExprKind::Value(SqlValue::Literal(Value::Bool(true))),
            span,
        };
        for _ in 0..DEPTH {
            expr = Expr {
                kind: ExprKind::Not(Box::new(expr)),
                span,
            };
        }
        let handle = std::thread::Builder::new()
            .stack_size(256 * 1024)
            .spawn(move || {
                let mut count = 0usize;
                expr.visit(&mut |_| count += 1);
                assert_eq!(count, DEPTH + 1);
                let mut mut_count = 0usize;
                expr.try_visit_mut(&mut |_| -> std::result::Result<(), ()> {
                    mut_count += 1;
                    Ok(())
                })
                .unwrap();
                assert_eq!(mut_count, DEPTH + 1);
                // Drop iteratively so Drop cannot overflow the 256 KiB stack.
                let mut current = Some(expr);
                while let Some(node) = current.take() {
                    if let ExprKind::Not(inner) = node.kind {
                        current = Some(*inner);
                    }
                }
            })
            .unwrap();
        handle.join().unwrap();
    }
}
