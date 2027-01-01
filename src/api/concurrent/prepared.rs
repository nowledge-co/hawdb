// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

use super::{ConcurrentDatabaseTransaction, HawDBError, Result, SqlStatement, Value};
use crate::relational_sql::PreparedRelationalSql;
use crate::{SqlQueryRequest, SqlStatementResult};

/// Parameter-neutral SQL template scoped to one active transaction.
/// Only parsing and the template lookup are hoisted. Locks, parameter binding,
/// admission and planning against current transactional state still run per call.
pub struct PreparedSql<'tx> {
    transaction: &'tx mut ConcurrentDatabaseTransaction,
    sql: &'tx str,
    template: PreparedRelationalSql,
}

impl ConcurrentDatabaseTransaction {
    /// Prepare once and borrow this transaction until the statement is dropped.
    pub fn prepare_sql<'tx>(&'tx mut self, sql: &'tx str) -> Result<PreparedSql<'tx>> {
        self.ensure_active()?;
        // Empty batches never bind. Admit the text before parsing or touching
        // the shared cache on miss, then check the combined input at each execution.
        let mut template = if let Some(dependencies) = &mut self.state.read_dependencies {
            if let Err(error) = dependencies.admit_sql_parameters_only(sql, &[]) {
                dependencies.fail();
                return Err(error);
            }
            if let Some(cached) = self.runtime.relational_plan_template_cache.get_cached(sql) {
                if !cached.is_transaction_syntax_admitted() {
                    if let Err(error) = dependencies.admit_sql(sql, &[]) {
                        dependencies.fail();
                        return Err(error);
                    }
                    cached.mark_transaction_syntax_admitted();
                }
                cached
            } else {
                if let Err(error) = dependencies.admit_sql(sql, &[]) {
                    dependencies.fail();
                    return Err(error);
                }
                let prepared = self.runtime.relational_plan_template_cache.prepare(sql)?;
                prepared.mark_transaction_syntax_admitted();
                prepared
            }
        } else {
            self.runtime.relational_plan_template_cache.prepare(sql)?
        };
        // Parsing occurred here, outside each subsequent execution's timer.
        template.parse_nanos = 0;
        Ok(PreparedSql {
            transaction: self,
            sql,
            template,
        })
    }
}

/// A caller-supplied iterator may unwind after yielding a valid prefix.
/// Never allow a caught panic to turn that prefix into a committable batch.
struct BatchGuard<'a, 'tx> {
    statement: &'a mut PreparedSql<'tx>,
    complete: bool,
}

impl Drop for BatchGuard<'_, '_> {
    fn drop(&mut self) {
        let tx = &mut self.statement.transaction;
        if !self.complete && tx.abort_reason.is_none() {
            tx.state.rollback();
            tx.finish_without_commit();
        }
    }
}

impl PreparedSql<'_> {
    /// Execute one parameter set, preserving statement results and error types.
    pub fn execute(&mut self, parameters: &[Value]) -> Result<SqlStatementResult> {
        let request = SqlQueryRequest::new(self.sql).with_params(parameters);
        self.transaction
            .run_sql_request(request, Some(self.template.clone()))
    }

    /// Stream INSERT, UPDATE or DELETE parameter sets without RETURNING.
    /// Returns the number of statements staged, not the number of affected rows.
    /// Any batch failure aborts the entire enclosing transaction, including
    /// earlier work. The caller must still commit on success.
    pub fn execute_many<P: AsRef<[Value]>>(
        &mut self,
        parameters: impl IntoIterator<Item = P>,
    ) -> Result<usize> {
        self.transaction.ensure_active()?;
        let mut guard = BatchGuard {
            statement: self,
            complete: false,
        };
        let result = guard.statement.stage_many(parameters);
        guard.complete = true;
        if let Err(error) = &result
            && guard.statement.transaction.abort_reason.is_none()
        {
            guard.statement.transaction.abort_transaction(error);
        }
        result
    }

    fn stage_many<P: AsRef<[Value]>>(
        &mut self,
        parameters: impl IntoIterator<Item = P>,
    ) -> Result<usize> {
        let supported = match self.template.statement() {
            SqlStatement::Insert(insert) | SqlStatement::InsertOverriding { insert, .. } => {
                insert.returning.is_empty()
            }
            SqlStatement::Update(update) => update.returning.is_empty(),
            SqlStatement::Delete(delete) => delete.returning.is_empty(),
            _ => false,
        };
        if !supported {
            return Err(HawDBError::Semantic(
                "execute_many requires INSERT, UPDATE or DELETE without RETURNING".into(),
            ));
        }
        let mut staged = 0;
        for params in parameters {
            self.execute(params.as_ref())?;
            staged += 1;
        }
        Ok(staged)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{ConcurrentDatabase, ConcurrentTransactionOptions, Database};

    const INSERT: &str = "INSERT INTO records (id, body) VALUES ($1, $2)";

    fn fixture() -> ConcurrentDatabase {
        let mut db = Database::new();
        db.query_sql("CREATE TABLE records (id BIGINT PRIMARY KEY, body TEXT)")
            .unwrap();
        ConcurrentDatabase::new(db)
    }

    fn padded_delete() -> String {
        format!("DELETE FROM records WHERE id = $1{}", " ".repeat(65_536))
    }

    #[test]
    fn serializable_sql_admission_precedes_cache_lookup_even_for_empty_batches() {
        let db = fixture();
        let options = ConcurrentTransactionOptions::optimistic()
            .with_isolation(crate::TransactionIsolation::Serializable);
        let sql = padded_delete();
        for path in ["ordinary", "prepared", "empty batch"] {
            let mut tx = db.begin_transaction(options).unwrap();
            tx.query_sql("INSERT INTO records (id, body) VALUES (1, 'prior')")
                .unwrap();
            let cache = tx.runtime.relational_plan_template_cache.clone();
            let before = cache.stats();
            let result = match path {
                "ordinary" => tx.query_sql_with_params(&sql, &[Value::Int(1)]).map(drop),
                "prepared" => tx.prepare_sql(&sql).map(drop),
                _ => tx
                    .execute_many(&sql, std::iter::empty::<[Value; 1]>())
                    .map(drop),
            };
            assert_eq!(before, cache.stats(), "{path} touched the cache");
            assert!(
                matches!(
                    result,
                    Err(HawDBError::TransactionReadDependencyRefused { .. })
                ),
                "{path}: {result:?}"
            );
            assert!(tx.commit().is_err(), "{path} permitted a partial commit");
            assert!(db
                .query_sql("SELECT id FROM records")
                .unwrap()
                .rows
                .is_empty());
        }
    }

    #[test]
    fn serializable_preparation_preserves_combined_binding_budget() {
        let db = fixture();
        let options = ConcurrentTransactionOptions::optimistic()
            .with_isolation(crate::TransactionIsolation::Serializable);
        let mut tx = db.begin_transaction(options).unwrap();
        let mut insert = tx.prepare_sql(INSERT).unwrap();
        insert
            .execute(&[Value::Int(1), Value::String("small".into())])
            .unwrap();
        let result = insert.execute(&[Value::Int(2), Value::String("x".repeat(65_535))]);
        assert!(matches!(
            result,
            Err(HawDBError::TransactionReadDependencyRefused { .. })
        ));
        assert!(tx.commit().is_err());
    }

    #[test]
    fn snapshot_preparation_keeps_ordinary_sql_limits() {
        let db = fixture();
        let mut tx = db
            .begin_transaction(ConcurrentTransactionOptions::optimistic())
            .unwrap();
        let sql = padded_delete();
        tx.query_sql_with_params(&sql, &[Value::Int(1)]).unwrap();
        tx.prepare_sql(&sql)
            .unwrap()
            .execute(&[Value::Int(1)])
            .unwrap();
        assert_eq!(
            tx.execute_many(&sql, std::iter::empty::<[Value; 1]>())
                .unwrap(),
            0
        );
        tx.commit().unwrap();
    }

    #[test]
    fn prepared_execution_rebinds_without_template_lookups() {
        let db = fixture();
        let mut tx = db.begin_transaction(Default::default()).unwrap();
        tx.query_sql("INSERT INTO records (id, body) VALUES (2, 'two')")
            .unwrap();
        let mut statement = tx
            .prepare_sql("SELECT id FROM records WHERE id = $1")
            .unwrap();
        let stats = |stmt: &PreparedSql<'_>| {
            stmt.transaction
                .runtime
                .relational_plan_template_cache
                .stats()
        };
        let before = stats(&statement);
        for id in 1..=3 {
            let rows = statement.execute(&[Value::Int(id)]).unwrap().output.rows;
            assert_eq!(rows.len(), usize::from(id == 2));
        }
        assert_eq!(before, stats(&statement));
    }

    #[test]
    fn batch_rebinds_and_preserves_transaction_visibility() {
        for mode in [
            ConcurrentTransactionOptions::optimistic(),
            ConcurrentTransactionOptions::default(),
        ] {
            let db = fixture();
            let mut tx = db.begin_transaction(mode).unwrap();
            let mut insert = tx.prepare_sql(INSERT).unwrap();
            assert_eq!(
                insert
                    .execute_many(std::iter::empty::<[Value; 2]>())
                    .unwrap(),
                0
            );
            assert_eq!(
                insert
                    .execute_many((1..=3).map(|id| [Value::Int(id), Value::String(id.to_string())]))
                    .unwrap(),
                3
            );
            let updated = tx
                .prepare_sql("UPDATE records SET body = $1 WHERE id = $2")
                .unwrap()
                .execute_many([[Value::String("new".into()), Value::Int(2)]])
                .unwrap();
            assert_eq!(updated, 1);
            tx.prepare_sql("DELETE FROM records WHERE id = $1")
                .unwrap()
                .execute_many([[Value::Int(1)]])
                .unwrap();
            let staged = tx
                .query_sql("SELECT body FROM records ORDER BY id")
                .unwrap();
            assert_eq!(staged.rows.len(), 2);
            assert_eq!(staged.rows[0]["body"], Value::String("new".into()));
            assert_eq!(staged.rows[1]["body"], Value::String("3".into()));
            tx.commit().unwrap();
            assert_eq!(
                db.query_sql("SELECT body FROM records ORDER BY id")
                    .unwrap()
                    .rows,
                staged.rows
            );
        }
    }

    #[test]
    fn failed_batch_cannot_commit_a_prefix_even_if_error_is_caught() {
        for mode in [
            ConcurrentTransactionOptions::optimistic(),
            ConcurrentTransactionOptions::default(),
        ] {
            let db = fixture();
            let mut tx = db.begin_transaction(mode).unwrap();
            tx.query_sql("INSERT INTO records (id, body) VALUES (9, 'prior')")
                .unwrap();
            let mut insert = tx.prepare_sql(INSERT).unwrap();
            let rows = [vec![Value::Int(1), Value::Null], vec![Value::Int(2)]];
            assert!(insert.execute_many(rows).is_err());
            assert!(tx.commit().is_err());
            assert!(db
                .query_sql("SELECT id FROM records")
                .unwrap()
                .rows
                .is_empty());
        }
    }

    #[test]
    fn iterator_panic_does_not_leave_a_committable_prefix() {
        let db = fixture();
        let mut tx = db.begin_transaction(Default::default()).unwrap();
        let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            tx.prepare_sql(INSERT)
                .unwrap()
                .execute_many((1..=2).map(|id| {
                    assert_eq!(id, 1, "iterator failed");
                    [Value::Int(id), Value::Null]
                }))
        }));
        assert!(result.is_err());
        assert!(tx.commit().is_err());
        assert!(db
            .query_sql("SELECT id FROM records")
            .unwrap()
            .rows
            .is_empty());
    }

    #[test]
    fn cancellation_between_bindings_rolls_back_staged_rows() {
        let db = fixture();
        let mut tx = db.begin_transaction(Default::default()).unwrap();
        let context = hawdb_core::RuntimeTaskContext::default();
        tx.task_context = Some(context.clone());
        let result = tx
            .prepare_sql(INSERT)
            .unwrap()
            .execute_many((1..=2).map(|id| {
                if id == 2 {
                    context.cancellation().cancel();
                }
                [Value::Int(id), Value::Null]
            }));
        assert!(matches!(result, Err(HawDBError::RuntimeTaskStopped(_))));
        assert!(tx.commit().is_err());
        assert!(db
            .query_sql("SELECT id FROM records")
            .unwrap()
            .rows
            .is_empty());
    }

    #[test]
    fn batch_rejects_rows_and_ddl_before_staging() {
        let db = fixture();
        for sql in [
            "SELECT id FROM records",
            "DROP TABLE records",
            "INSERT INTO records (id) VALUES (1) RETURNING id",
        ] {
            let mut tx = db.begin_transaction(Default::default()).unwrap();
            assert!(matches!(
                tx.prepare_sql(sql).unwrap().execute_many([[]]),
                Err(HawDBError::Semantic(_))
            ));
            assert!(tx.commit().is_err());
        }
        assert!(db
            .query_sql("SELECT id FROM records")
            .unwrap()
            .rows
            .is_empty());
    }
}
