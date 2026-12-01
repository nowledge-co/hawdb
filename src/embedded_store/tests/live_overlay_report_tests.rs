// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

//! `EmbeddedStoreHandle::live_overlay_report` never waits behind a writer.

use super::*;
use std::time::{Duration, Instant};

#[test]
fn live_overlay_report_returns_busy_at_once_while_a_writer_holds_the_store() {
    let graph = EmbeddedGraph::from_database(Database::new(), GraphMode::WritableCutover);
    let handle = EmbeddedStoreHandle::new(EmbeddedStore::new(graph, None)).unwrap();
    assert!(handle.live_overlay_report().is_ok());

    let writer = handle.write_store().unwrap();
    let started = Instant::now();
    let error = handle.live_overlay_report().unwrap_err();
    assert!(
        started.elapsed() < Duration::from_secs(1),
        "the call waited"
    );
    assert!(
        matches!(
            error,
            HawDBError::BranchBusy {
                resource: "live overlay report",
                ..
            }
        ),
        "{error:?}"
    );
    assert!(error.is_retryable());
    drop(writer);

    assert!(handle.live_overlay_report().is_ok());
}
