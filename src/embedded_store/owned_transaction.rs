// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

//! Admitted, caller-owned embedded transaction scopes (#1680).

use super::EmbeddedStore;
use crate::{
    ConcurrentDatabaseTransaction, ConcurrentTransactionMode, DatabasePublicationOwner, HawDBError,
    QueryOutput, QueryRequest, Result, SqlQueryRequest, SqlStatementResult,
    TransactionCommitResult, TransactionReadDependencyUsage, Value,
};
use std::collections::BTreeMap;
use std::fmt::{Display, Formatter};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;

/// Error returned when [`EmbeddedOwnedTransaction::commit`] or
/// [`EmbeddedOwnedTransaction::commit_with_result`] fails.
///
/// Explicitly separates pre-commit refusals (`is_outcome_unknown() == false`,
/// where nothing was published and retrying or inspecting is safe) from
/// failures after entering the WAL/publication boundary or losing commit
/// acknowledgment (`is_outcome_unknown() == true`, where callers must reopen
/// or reconcile durable state before retrying).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EmbeddedOwnedTransactionCommitError {
    error: HawDBError,
    outcome_unknown: bool,
}

impl EmbeddedOwnedTransactionCommitError {
    pub(crate) fn new(error: HawDBError, outcome_unknown: bool) -> Self {
        Self {
            error,
            outcome_unknown,
        }
    }

    /// Underlying engine error.
    pub fn error(&self) -> &HawDBError {
        &self.error
    }

    /// Consumes this wrapper and returns the underlying engine error.
    pub fn into_error(self) -> HawDBError {
        self.error
    }

    /// Returns `true` when the failure occurred after entering the
    /// WAL/publication boundary or after losing commit acknowledgment, so the
    /// transaction may or may not have become durable.
    pub fn is_outcome_unknown(&self) -> bool {
        self.outcome_unknown
    }

    /// Classifies an arbitrary engine error when callers only hold a
    /// [`HawDBError`]. Returns `true` for errors that may follow a durable
    /// write or publication step without confirmed acknowledgment.
    pub fn error_implies_unknown_outcome(error: &HawDBError) -> bool {
        matches!(
            error,
            HawDBError::PublishOutcomeUnknown { .. }
                | HawDBError::WalRecoveryIo { .. }
                | HawDBError::StorageWritesFenced { .. }
                | HawDBError::StorageIntegrity(_)
                | HawDBError::Storage(_)
        )
    }
}

impl Display for EmbeddedOwnedTransactionCommitError {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> std::fmt::Result {
        if self.outcome_unknown {
            write!(
                formatter,
                "commit outcome is unknown; reopen or reconcile before retrying: {}",
                self.error
            )
        } else {
            Display::fmt(&self.error, formatter)
        }
    }
}

impl std::error::Error for EmbeddedOwnedTransactionCommitError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        Some(&self.error)
    }
}

impl From<EmbeddedOwnedTransactionCommitError> for HawDBError {
    fn from(value: EmbeddedOwnedTransactionCommitError) -> Self {
        value.error
    }
}

/// Caller-owned, runtime-admitted embedded transaction returned by
/// [`super::EmbeddedStoreHandle::begin_owned_transaction`] and
/// [`super::EmbeddedStoreHandle::begin_owned_transaction_context`].
///
/// Reuses the same admission, single-writer serialization, cancellation,
/// deadline, resource reservation, and publication-failure poisoning semantics
/// as [`super::EmbeddedStoreHandle::with_transaction_context`], while letting
/// callers drive statements across their own control flow and explicitly call
/// [`Self::commit`], [`Self::commit_with_result`], or [`Self::rollback`].
///
/// Dropping an unfinished transaction automatically rolls back every staged
/// statement and releases its locks, runtime admission permit, and owner lease.
/// Panicking while an active transaction is held marks the handle's canonical
/// read publication failed, matching `with_transaction_context`.
///
/// Holding an `EmbeddedOwnedTransaction` retains an `Arc` lease on the
/// publication owner, so dropping all `EmbeddedStoreHandle` clones first does
/// not tear down the owner before the transaction finishes.
#[derive(Debug)]
pub struct EmbeddedOwnedTransaction {
    transaction: Option<ConcurrentDatabaseTransaction>,
    read_publication_failed: Arc<AtomicBool>,
    // Keeps the store publication owner alive across handle drops until this
    // transaction commits, rolls back, or is dropped.
    _owner: Arc<DatabasePublicationOwner<EmbeddedStore>>,
    finished: bool,
    #[cfg(test)]
    lose_commit_ack_for_test: bool,
}

impl EmbeddedOwnedTransaction {
    pub(super) fn new(
        transaction: ConcurrentDatabaseTransaction,
        read_publication_failed: Arc<AtomicBool>,
        owner: Arc<DatabasePublicationOwner<EmbeddedStore>>,
    ) -> Self {
        Self {
            transaction: Some(transaction),
            read_publication_failed,
            _owner: owner,
            finished: false,
            #[cfg(test)]
            lose_commit_ack_for_test: false,
        }
    }

    fn tx(&self) -> &ConcurrentDatabaseTransaction {
        self.transaction
            .as_ref()
            .expect("active owned transaction holds inner transaction")
    }

    fn tx_mut(&mut self) -> &mut ConcurrentDatabaseTransaction {
        self.transaction
            .as_mut()
            .expect("active owned transaction holds inner transaction")
    }

    pub fn transaction_id(&self) -> u64 {
        self.tx().transaction_id()
    }

    pub fn base_commit_epoch(&self) -> u64 {
        self.tx().base_commit_epoch()
    }

    pub fn graph_change_commit_epoch(&mut self) -> Result<u64> {
        self.tx_mut().graph_change_commit_epoch()
    }

    pub fn mode(&self) -> ConcurrentTransactionMode {
        self.tx().mode()
    }

    pub fn read_dependency_usage(&self) -> Option<TransactionReadDependencyUsage> {
        self.tx().read_dependency_usage()
    }

    pub fn query(&mut self, cypher_text: &str) -> Result<QueryOutput> {
        self.tx_mut().query(cypher_text)
    }

    pub fn query_with_params(
        &mut self,
        cypher_text: &str,
        parameters: &BTreeMap<String, Value>,
    ) -> Result<QueryOutput> {
        self.tx_mut().query_with_params(cypher_text, parameters)
    }

    pub fn query_request(&mut self, request: QueryRequest<'_>) -> Result<QueryOutput> {
        self.tx_mut().query_request(request)
    }

    pub fn query_sql(&mut self, sql_text: &str) -> Result<QueryOutput> {
        self.tx_mut().query_sql(sql_text)
    }

    pub fn query_sql_with_params(
        &mut self,
        sql_text: &str,
        parameters: &[Value],
    ) -> Result<QueryOutput> {
        self.tx_mut().query_sql_with_params(sql_text, parameters)
    }

    pub fn query_sql_with_result(&mut self, sql_text: &str) -> Result<SqlStatementResult> {
        self.tx_mut().query_sql_with_result(sql_text)
    }

    pub fn query_sql_with_result_and_params(
        &mut self,
        sql_text: &str,
        parameters: &[Value],
    ) -> Result<SqlStatementResult> {
        self.tx_mut()
            .query_sql_with_result_and_params(sql_text, parameters)
    }

    pub fn query_sql_request(&mut self, request: SqlQueryRequest<'_>) -> Result<QueryOutput> {
        self.tx_mut().query_sql_request(request)
    }

    pub fn query_sql_request_with_result(
        &mut self,
        request: SqlQueryRequest<'_>,
    ) -> Result<SqlStatementResult> {
        self.tx_mut().query_sql_request_with_result(request)
    }

    /// Commits staged statements and returns the commit output.
    ///
    /// On error, inspect [`EmbeddedOwnedTransactionCommitError::is_outcome_unknown`]
    /// to distinguish pre-commit refusals from failures after the WAL/publication
    /// boundary.
    pub fn commit(self) -> std::result::Result<QueryOutput, EmbeddedOwnedTransactionCommitError> {
        self.commit_with_result().map(|result| result.output)
    }

    /// Commits staged statements and returns the full serialized commit outcome.
    ///
    /// On error, inspect [`EmbeddedOwnedTransactionCommitError::is_outcome_unknown`]
    /// to distinguish pre-commit refusals from failures after the WAL/publication
    /// boundary.
    pub fn commit_with_result(
        mut self,
    ) -> std::result::Result<TransactionCommitResult, EmbeddedOwnedTransactionCommitError> {
        let transaction = self
            .transaction
            .take()
            .expect("active owned transaction holds inner transaction");
        #[cfg(test)]
        let lose_ack = self.lose_commit_ack_for_test;
        let outcome = transaction
            .commit_with_boundary()
            .map_err(|(error, outcome_unknown)| {
                EmbeddedOwnedTransactionCommitError::new(error, outcome_unknown)
            });
        // Normal error return (pre-commit refusal or typed storage failure)
        // must not trigger the panic-only publication poison guard in Drop.
        self.finished = true;
        let result = outcome?;
        #[cfg(test)]
        if lose_ack {
            return Err(EmbeddedOwnedTransactionCommitError::new(
                HawDBError::Execution("simulated lost commit acknowledgment".into()),
                true,
            ));
        }
        Ok(result)
    }

    /// Rolls back every staged statement and releases all locks, admission
    /// permits, and the publication-owner lease.
    pub fn rollback(mut self) {
        if let Some(transaction) = self.transaction.take() {
            transaction.rollback();
        }
        self.finished = true;
    }

    pub(super) fn transaction_mut_for_callback(&mut self) -> &mut ConcurrentDatabaseTransaction {
        self.tx_mut()
    }

    #[cfg(test)]
    pub(crate) fn lose_commit_ack_for_test(&mut self) {
        self.lose_commit_ack_for_test = true;
    }
}

impl Drop for EmbeddedOwnedTransaction {
    fn drop(&mut self) {
        if !self.finished {
            if std::thread::panicking() {
                self.read_publication_failed.store(true, Ordering::Release);
            }
            if let Some(transaction) = self.transaction.take() {
                // ConcurrentDatabaseTransaction::drop rolls back staged writes,
                // releases locks, and drops its RuntimePermit afterward.
                drop(transaction);
            }
            self.finished = true;
        }
    }
}

#[cfg(test)]
mod tests;
