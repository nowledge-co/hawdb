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

pub(crate) use hawdb_relational::{
    compile_prepared_append_explain_sql, compile_prepared_append_select_sql,
    compile_prepared_append_statement_sql, compile_prepared_data_modifying_cte_query,
    compile_prepared_relational_statement_bound, compile_prepared_relational_statement_cached,
    compile_prepared_relational_statement_with_result, format_append_explain,
    materialize_data_modifying_ctes, project_append_rows, RelationalReturningProjection,
};

#[cfg(test)]
pub(crate) use hawdb_relational::compile_relational_statement_sql;

#[cfg(test)]
#[path = "relational_sql/query.rs"]
mod query;

#[cfg(test)]
#[path = "relational_sql/postgres_compat.rs"]
mod postgres_compat;

#[cfg(test)]
#[path = "relational_sql/compound_queries.rs"]
mod compound_queries;

#[cfg(test)]
#[path = "relational_sql/update_arithmetic.rs"]
mod update_arithmetic;

#[cfg(test)]
#[path = "relational_sql/numeric_literal_double.rs"]
mod numeric_literal_double;

pub use hawdb_optimizer_relational::{
    RelationalJoinPlanningAttempt, RelationalJoinPlanningBudget, RelationalJoinPlanningCost,
    RelationalJoinPlanningDirective, RelationalJoinPlanningFallbackClass,
    RelationalJoinPlanningOutcome, RelationalJoinPlanningReason, RelationalJoinPlanningStatus,
    RelationalJoinPlanningStrategy,
};
pub use hawdb_optimizer_relational::{
    RelationalOperatorCardinalityProfile, RelationalOperatorId, RelationalOperatorKind,
};
pub use hawdb_sql::RelationalSqlStageTimings;

pub(crate) use hawdb_relational::index_access::RelationalIndexReadMode;
#[cfg(test)]
pub(crate) use hawdb_relational::query::execute_relational_query_sql_with_runtime;
pub(crate) use hawdb_relational::query::{
    execute_prepared_relational_query_with_ephemeral_tables,
    execute_prepared_relational_query_with_resources, RelationalQueryLimits, RelationalQueryOutput,
    RelationalQueryResourceContext,
};
pub(crate) use hawdb_relational::row_access::RelationalRowReadMode;
pub(crate) use hawdb_sql::{PreparedRelationalSql, RelationalPlanTemplateCache};

pub(crate) type RelationalQueryReadModes<'a> =
    hawdb_relational::query::RelationalQueryReadModes<'a, crate::store::GraphStore>;

#[cfg(test)]
mod tests;
