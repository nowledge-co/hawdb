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

use std::fmt::{Display, Formatter};

/// The `key` of the retryable `HawDBError::TransactionConflict` returned when a
/// transaction that read `graph_change_commit_epoch()` for compare-and-publish
/// commits after a graph-changing commit was published past its snapshot.
/// The value is stable; embedded hosts match on it (or use
/// `HawDBError::is_graph_change_conflict`) instead of a hard-coded string.
pub const GRAPH_CHANGE_COMMIT_EPOCH_CONFLICT_KEY: &str = "graph_change_commit_epoch";

/// One directed edge in a deadlock wait cycle, naming the contended lock mode
/// and redacted target that `waiter` was waiting for `blocker` to release.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DeadlockWaitEdge {
    pub waiter: u64,
    pub waiter_label: Option<String>,
    pub blocker: u64,
    pub blocker_label: Option<String>,
    /// Lock mode requested by `waiter` (e.g. `"Shared"`, `"Exclusive"`,
    /// `"OptimisticCommit"`).
    pub mode: String,
    /// Redacted summary of the contended lock target. Relational key boundary
    /// values are never included verbatim.
    pub target: String,
}

/// A condition that requires retrying the complete transaction with a fresh snapshot.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TransactionRetryReason {
    SnapshotChanged {
        read_epoch: u64,
        committed_epoch: u64,
    },
    Deadlock {
        wait_cycle: Vec<u64>,
        /// Per-edge details matching consecutive `(waiter, blocker)` pairs in
        /// `wait_cycle`. Empty when constructed without lock context (for
        /// example by the standalone `WaitForGraph`).
        wait_edges: Vec<DeadlockWaitEdge>,
    },
}

/// Preserves the original retry cause on subsequent calls to an aborted transaction.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TransactionRetryError {
    pub transaction_id: u64,
    pub reason: TransactionRetryReason,
    /// This call encountered a transaction that had already aborted.
    pub already_aborted: bool,
}

fn format_tx(f: &mut Formatter<'_>, id: u64, label: Option<&str>) -> std::fmt::Result {
    match label {
        Some(label) => write!(f, "{id}({label})"),
        None => write!(f, "{id}"),
    }
}

impl Display for TransactionRetryError {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        let transaction_id = self.transaction_id;
        if self.already_aborted {
            write!(f, "concurrent transaction {transaction_id} is aborted: ")?;
        }
        match &self.reason {
            TransactionRetryReason::SnapshotChanged { read_epoch, committed_epoch } => write!(
                f,
                "pessimistic transaction {transaction_id} cannot acquire a new lock after its snapshot changed from commit epoch {read_epoch} to {committed_epoch}; retry the transaction"
            ),
            TransactionRetryReason::Deadlock {
                wait_cycle,
                wait_edges,
            } => {
                write!(f, "deadlock detected; transaction {transaction_id} selected as victim; wait cycle: ")?;
                for (index, transaction) in wait_cycle.iter().enumerate() {
                    if index != 0 {
                        write!(f, " -> ")?;
                    }
                    write!(f, "{transaction}")?;
                }
                if !wait_edges.is_empty() {
                    write!(f, "; edges: ")?;
                    for (index, edge) in wait_edges.iter().enumerate() {
                        if index != 0 {
                            write!(f, ", ")?;
                        }
                        format_tx(f, edge.waiter, edge.waiter_label.as_deref())?;
                        write!(f, " waits for ")?;
                        format_tx(f, edge.blocker, edge.blocker_label.as_deref())?;
                        write!(f, " on {} {}", edge.mode, edge.target)?;
                    }
                }
                Ok(())
            }
        }
    }
}

impl std::error::Error for TransactionRetryError {}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::HawDBError;

    #[test]
    fn transaction_retry_classification_uses_typed_causes_only() {
        for reason in [
            TransactionRetryReason::SnapshotChanged {
                read_epoch: 1,
                committed_epoch: 2,
            },
            TransactionRetryReason::Deadlock {
                wait_cycle: vec![1, 2, 1],
                wait_edges: Vec::new(),
            },
        ] {
            for already_aborted in [false, true] {
                let error = HawDBError::TransactionRetryRequired(Box::new(TransactionRetryError {
                    transaction_id: 1,
                    reason: reason.clone(),
                    already_aborted,
                }));
                assert!(error.is_retryable_transaction_conflict());
                assert_eq!(error.to_string().contains("is aborted"), already_aborted);
            }
        }
        assert!(HawDBError::TransactionConflict {
            read_epoch: 1,
            committed_epoch: 2,
            key: "row".into(),
        }
        .is_retryable_transaction_conflict());
        let graph_change = HawDBError::TransactionConflict {
            read_epoch: 1,
            committed_epoch: 2,
            key: GRAPH_CHANGE_COMMIT_EPOCH_CONFLICT_KEY.into(),
        };
        assert_eq!(
            GRAPH_CHANGE_COMMIT_EPOCH_CONFLICT_KEY,
            "graph_change_commit_epoch"
        );
        assert!(graph_change.is_graph_change_conflict());
        assert!(graph_change.is_retryable_transaction_conflict());
        assert!(!HawDBError::TransactionConflict {
            read_epoch: 1,
            committed_epoch: 2,
            key: "row".into(),
        }
        .is_graph_change_conflict());
        for error in [
            HawDBError::Execution("deadlock detected; retry the transaction".into()),
            HawDBError::Execution("transaction lock wait timed out".into()),
            HawDBError::Execution("concurrent lock manager is poisoned".into()),
            HawDBError::Storage("snapshot changed; retry the transaction".into()),
            HawDBError::Semantic("invalid query".into()),
        ] {
            assert!(!error.is_retryable_transaction_conflict());
        }
    }
}
