// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

//! Ranked candidate pagination followed by a snapshot-local graph semijoin.
use super::{EmbeddedReadSnapshot, SearchCandidateReport, SearchCandidateRequest};
use crate::{HawDBError, QueryRequest, Result, SearchHit, SearchMode, Value};

/// A bounded selection, never a certificate of exhaustive source coverage.
#[derive(Debug)]
#[non_exhaustive]
pub struct GraphTopK {
    pub hits: Vec<SearchHit>,
    pub candidates_read: usize,
    pub pages: usize,
    /// Evidence for the last retrieval, before graph filtering.
    pub last_page: SearchCandidateReport,
}

impl EmbeddedReadSnapshot<'_> {
    /// Read up to `request.limit` hybrid hits in rank order. An explicit
    /// rank window bounds both the child retrievers and the number of fused
    /// candidates inspected. The first page requests only K rows.
    ///
    /// The graph predicate must be row-local. It receives `$candidate_ids`
    /// (qualified projection document IDs) and returns one integer column
    /// named `pos` with the zero-based positions to retain in this page.
    /// Graph fanout must be collapsed with DISTINCT. The snapshot charges
    /// every fetched candidate and graph output, including rejected pages.
    pub fn search_graph_top_k(
        &mut self,
        request: &SearchCandidateRequest,
        filter: QueryRequest<'_>,
    ) -> Result<GraphTopK> {
        let horizon = request.rank_window.unwrap_or(0);
        if request.mode != SearchMode::Hybrid
            || request.offset != 0
            || request.limit == 0
            || horizon < request.limit
            || request.query_embedding.is_none()
            || request.query_text.trim().is_empty()
        {
            return Err(HawDBError::Semantic(
                "graph top-k requires hybrid input, zero offset and 0 < limit <= rank_window"
                    .into(),
            ));
        }
        let mut params = filter.parameters.cloned().unwrap_or_default();
        if params.contains_key("candidate_ids") {
            return Err(HawDBError::Semantic(
                "reserved parameter $candidate_ids".into(),
            ));
        }
        // Keep the child window fixed. Increasing it between pages can
        // change the RRF ranks of candidates already emitted.
        let mut page = request.clone();
        let mut hits = Vec::new();
        let mut pages = 0usize;
        loop {
            let fetched = self.search_candidates_with_report(&page)?.into_bounded();
            pages += 1;
            let rows = fetched.result.hits;
            let count = rows.len();
            if count > page.limit {
                return Err(HawDBError::Execution(
                    "search page exceeded its limit".into(),
                ));
            }
            let ids = rows
                .iter()
                .map(|hit| Value::String(hit.id.clone()))
                .collect();
            params.insert("candidate_ids".into(), Value::List(ids));
            let selected = self.query_request(filter.with_params(&params), count.max(1))?;
            params.remove("candidate_ids");
            if selected.schema().columns() != ["pos"] {
                return Err(HawDBError::Semantic(
                    "graph filter must return only pos".into(),
                ));
            }
            let mut keep = vec![false; count];
            for row in selected.rows.iter() {
                let invalid =
                    || HawDBError::Semantic("invalid or duplicate graph filter position".into());
                let Value::Int(pos) = row["pos"] else {
                    return Err(invalid());
                };
                let slot = keep
                    .get_mut(usize::try_from(pos).map_err(|_| invalid())?)
                    .ok_or_else(invalid)?;
                if std::mem::replace(slot, true) {
                    return Err(invalid());
                }
            }
            hits.extend(
                rows.into_iter()
                    .zip(keep)
                    .filter_map(|(hit, visible)| visible.then_some(hit))
                    .take(request.limit - hits.len()),
            );
            page.offset += count;
            if hits.len() == request.limit
                || page.offset == horizon
                || count < page.limit
                || !fetched.report.truncated
            {
                return Ok(GraphTopK {
                    hits,
                    pages,
                    candidates_read: page.offset,
                    last_page: fetched.report,
                });
            }
            page.limit = page.limit.saturating_mul(2).min(horizon - page.offset);
        }
    }
}
