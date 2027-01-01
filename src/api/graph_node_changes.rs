// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

//! Host reads of which graph nodes changed between two commit epochs, answered
//! from the retained search projection change log.

use std::collections::BTreeSet;
use std::num::NonZeroUsize;

use super::*;

/// Every node written or deleted by the commits in `(from, to]`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct GraphNodeChanges {
    pub from_commit_epoch: u64,
    pub to_commit_epoch: u64,
    /// Ascending native node ids, including deleted nodes. A host reads each
    /// one and treats an absent node as deleted. Extra ids are possible.
    pub node_ids: Vec<u64>,
    /// Ascending document ids (`<kind>:<id property>`) of deleted or re-keyed
    /// nodes, so a host can name a node that no longer exists.
    pub deleted_document_ids: Vec<String>,
}

/// A complete answer, or why there is none. Never a partial list.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum GraphNodeChangesRead {
    Complete(GraphNodeChanges),
    /// History before `resume_floor_commit_epoch` was trimmed or not captured.
    NotRetained {
        resume_floor_commit_epoch: u64,
    },
    /// The range is reversed or ends after the graph's current commit.
    OutOfRange {
        graph_commit_epoch: u64,
    },
    /// The range names more nodes and documents than the caller accepts.
    LimitExceeded {
        max_changes: usize,
    },
}

impl Database {
    /// Reads the nodes changed in `(from_commit_epoch, to_commit_epoch]`, both
    /// taken from [`Database::graph_change_commit_epoch`] on this open
    /// instance.
    ///
    /// Do not carry an epoch across a reopen: a crash under
    /// `SyncOnCheckpoint` can drop acknowledged commits and later commits
    /// reuse their epochs, so an old `from_commit_epoch` would skip different
    /// changes.
    ///
    /// Relational row changes are not reported. Neither are relationship
    /// changes, unless the commit also wrote a node, except that creating or
    /// deleting a `HAS_LABEL` relationship reports the labelled node.
    ///
    /// Fails on a relational-only recovery handle, which does not replay graph
    /// writes.
    pub fn graph_node_changes(
        &self,
        from_commit_epoch: u64,
        to_commit_epoch: u64,
        max_changes: NonZeroUsize,
    ) -> Result<GraphNodeChangesRead> {
        let store = &self.runtime.get()?.store;
        store.ensure_graph_data_available()?;
        let graph_commit_epoch = store.graph_change_commit_epoch()?;
        if from_commit_epoch > to_commit_epoch || to_commit_epoch > graph_commit_epoch {
            return Ok(GraphNodeChangesRead::OutOfRange { graph_commit_epoch });
        }
        if from_commit_epoch == to_commit_epoch {
            return Ok(GraphNodeChangesRead::Complete(GraphNodeChanges {
                from_commit_epoch,
                to_commit_epoch,
                node_ids: Vec::new(),
                deleted_document_ids: Vec::new(),
            }));
        }
        let resume_floor_commit_epoch = store.search_projection_change_log_start_epoch();
        if from_commit_epoch < resume_floor_commit_epoch {
            return Ok(GraphNodeChangesRead::NotRetained {
                resume_floor_commit_epoch,
            });
        }
        let mut node_ids = BTreeSet::new();
        let mut deleted = BTreeSet::new();
        for change in store
            .search_projection_change_records_after(from_commit_epoch)
            .take_while(|change| change.commit_epoch <= to_commit_epoch)
        {
            node_ids.extend(change.upsert_node_ids.iter().copied());
            deleted.extend(change.delete_document_ids.iter());
            if node_ids.len().saturating_add(deleted.len()) > max_changes.get() {
                return Ok(GraphNodeChangesRead::LimitExceeded {
                    max_changes: max_changes.get(),
                });
            }
        }
        Ok(GraphNodeChangesRead::Complete(GraphNodeChanges {
            from_commit_epoch,
            to_commit_epoch,
            node_ids: node_ids.into_iter().collect(),
            deleted_document_ids: deleted.into_iter().cloned().collect(),
        }))
    }
}
