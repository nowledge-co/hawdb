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

use crate::ast::*;
use hawdb_core::{HawDBError, Result, Value};

mod branch;
#[cfg(test)]
mod clause_tests;
mod clauses;
#[cfg(test)]
mod compatibility_tests;
mod full;
#[cfg(test)]
mod mutation_returning_tests;
#[cfg(test)]
mod numeric_tests;
mod owned;
#[cfg(test)]
mod search_index_tests;
#[cfg(test)]
mod timestamp_tests;

// Validate declarations only. Existing schemas can still be queried and renamed.
fn user_column_name(name: String) -> Result<String> {
    if name.contains('\0')
        || name
            .strip_prefix("__hawdb_win_")
            .is_some_and(|suffix| !suffix.is_empty() && suffix.bytes().all(|b| b.is_ascii_digit()))
    {
        return Err(HawDBError::Semantic(format!(
            "column name {name:?} is reserved for internal use"
        )));
    }
    Ok(name)
}

pub fn parse_postgres_sql(input: &str) -> Result<SqlStatement> {
    if let Some(statement) = branch::parse_branch_statement(input)? {
        return Ok(statement);
    }
    let token = hawdb_sql_syntax::first_token(input)
        .map_err(|error| HawDBError::Parse(error.to_string()))?;
    if token.is_keyword(input, "WITH") {
        return match owned::parse(input) {
            Ok(statement) => Ok(statement),
            Err(select_error) => full::parse(input).or(Err(select_error)),
        };
    }
    if token.is_keyword(input, "SELECT")
        || token.is_keyword(input, "VALUES")
        || token.is_keyword(input, "EXPLAIN")
        || token.kind == hawdb_sql_syntax::TokenKind::LeftParen
    {
        return owned::parse(input);
    }
    full::parse(input)
}

#[derive(Clone, Copy)]
pub(super) enum ExpressionPosition {
    Predicate,
    Having,
    HavingScalar,
    PredicateScalar,
    Scalar,
    Column,
    Value,
}

fn lower_number(raw: &str) -> Result<Value> {
    if !raw.contains(['.', 'e', 'E'])
        && let Ok(value) = raw.parse::<i64>()
    {
        return Ok(Value::Int(value));
    }
    raw.parse::<hawdb_core::Decimal>()
        .map(Value::Decimal)
        .map_err(|error| {
            HawDBError::Semantic(format!("invalid exact PostgreSQL number {raw}: {error}"))
        })
}
