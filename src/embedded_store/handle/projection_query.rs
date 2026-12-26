// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

//! Storage adapter for the relational projection executor.
use super::*;
use hawdb_relational::query::search_projection::{self, ProjectionSource, ProjectionVisitor};
pub use hawdb_relational::query::search_projection::{ProjectionAccess, ProjectionQueryReport};

struct PinnedProjection<'s, 'a> {
    snapshot: &'s mut EmbeddedReadSnapshot<'a>,
    max_encoded_record_bytes: usize,
}

impl ProjectionSource for PinnedProjection<'_, '_> {
    fn visit_all(&mut self, visitor: &mut ProjectionVisitor<'_>) -> Result<()> {
        self.snapshot
            .visit_search_projection(self.max_encoded_record_bytes, |doc| {
                visitor(&doc.id, &doc.metadata)
            })?;
        Ok(())
    }

    fn visit_keys(&mut self, keys: &[String], visitor: &mut ProjectionVisitor<'_>) -> Result<()> {
        let lookup = self.snapshot.lookup_search_projection_documents(keys)?;
        for doc in &lookup.documents {
            self.snapshot
                .task_context
                .checkpoint()
                .map_err(HawDBError::RuntimeTaskStopped)?;
            visitor(&doc.id, &doc.metadata)?;
        }
        Ok(())
    }
}

impl EmbeddedReadSnapshot<'_> {
    /// Execute a bounded COUNT(*) or ascending document_id page against the
    /// pinned Search projection. WHERE uses the relational streaming binder.
    /// Columns are document_id (qualified), kind, external_id, source_id and
    /// space_id (raw nullable text metadata). No join or mutation is accepted.
    /// The scratch cap applies to scans. Lookups use existing hydration limits.
    /// Both charge examined documents to the same cumulative snapshot budget.
    pub fn query_projection_sql(
        &mut self,
        sql: &str,
        params: &[Value],
        max_encoded_record_bytes: usize,
    ) -> Result<ProjectionQueryReport> {
        self.task_context
            .checkpoint()
            .map_err(HawDBError::RuntimeTaskStopped)?;
        let remaining = self.statement_row_budget(self.budget.max_rows)?;
        let mut source = PinnedProjection {
            snapshot: self,
            max_encoded_record_bytes,
        };
        search_projection::execute(&mut source, sql, params, remaining)
    }
}

impl EmbeddedReadSnapshot<'_> {
    /// Execute a SQL-to-Cypher join under this snapshot's shared limits.
    /// The graph statement receives the SQL projection in `$search_hits`.
    pub fn query_search_graph_join(
        &mut self,
        source: crate::SqlQueryRequest<'_>,
        graph: crate::QueryRequest<'_>,
    ) -> Result<BoundedReadQueryOutput> {
        self.transaction
            .search_graph_join_with_external(source, graph, &mut self.external)
    }
}
