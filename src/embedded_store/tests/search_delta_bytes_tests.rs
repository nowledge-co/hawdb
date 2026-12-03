// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

//! `search_projection_delta_bytes` is public at the crate root so hosts size
//! split deltas with the rule admission charges, not a copy of it.

use crate::search::{SearchProjectionDelta, SearchProjectionKind, SearchProjectionRow};
use std::collections::BTreeMap;
use std::mem::size_of;

#[test]
fn search_projection_delta_bytes_is_public_and_counts_every_field() {
    let empty = SearchProjectionDelta {
        upserts: Vec::new(),
        deletes: Vec::new(),
        max_operations: None,
        source_graph_commit_epoch: None,
    };
    assert_eq!(crate::search_projection_delta_bytes(&empty), 0);

    let row = SearchProjectionRow {
        kind: SearchProjectionKind::Memory,
        external_id: "m-1".into(),     // 3
        title: "title".into(),         // 5
        body: "a longer body".into(),  // 13
        embedding: Some(vec![0.0; 4]), // 16
        source_id: Some("src".into()), // 3
        metadata: BTreeMap::from([("k".to_string(), "value".to_string())]), // 1 + 5
    };
    let delta = SearchProjectionDelta {
        upserts: vec![row],
        deletes: vec!["gone-1".into()], // 6
        max_operations: None,
        // The epoch never contributes: splitting a delta and passing `None`
        // on all but the last piece does not change its size.
        source_graph_commit_epoch: Some(9),
    };
    let expected = size_of::<SearchProjectionRow>()
        + 3
        + 5
        + 13
        + 4 * size_of::<f32>()
        + 3
        + 1
        + 5
        + size_of::<String>()
        + 6;
    assert_eq!(crate::search_projection_delta_bytes(&delta), expected);

    // Splitting preserves the total: the pieces sum to the whole.
    let (upserts, deletes) = (delta.upserts.clone(), delta.deletes.clone());
    let first = SearchProjectionDelta {
        upserts,
        deletes: Vec::new(),
        max_operations: None,
        source_graph_commit_epoch: None,
    };
    let last = SearchProjectionDelta {
        upserts: Vec::new(),
        deletes,
        max_operations: None,
        source_graph_commit_epoch: Some(9),
    };
    assert_eq!(
        crate::search_projection_delta_bytes(&first) + crate::search_projection_delta_bytes(&last),
        expected
    );
}
