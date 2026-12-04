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

//! What clears a write fence on a branch store (#2217): readmission builds a
//! new runtime from the branch head that is published on disk, so the fence
//! does not carry over, and the readmitted state is the published state plus
//! the replayed WAL; it is not the fenced runtime's memory.

use super::*;
use crate::relational::fail_next_row_page_publication_after_rename;
use crate::store::RelationalRowPageCompactionConfig;
use hawdb_core::error::StorageWritesFencedReason;
use hawdb_core::RuntimeTaskContext;

fn message_rows(branch: &AdmittedBranchStore) -> usize {
    branch.store().relational_state().row_count("messages")
}

#[test]
fn fenced_branch_is_cleared_only_by_readmission_from_its_published_head() {
    let fixture = BranchFixture::new();
    let mut main = fixture.admit(fixture.main, DurabilityPolicy::SyncOnEveryWrite);
    write_schema_and_graph(&mut main);
    for index in 0..24 {
        write_row(&mut main, &format!("before-checkpoint-{index}"));
    }
    {
        let (store, catalog) = main.store_and_catalog_mut();
        store.checkpoint(catalog).unwrap();
    }
    for index in 0..8 {
        write_row(&mut main, &format!("after-checkpoint-{index}"));
    }
    let acknowledged_rows = message_rows(&main);
    let acknowledged_nodes = main.store().node_count_for_label(None);
    let acknowledged_epoch = main.store().commit_epoch();
    let head = *main.head();

    fail_next_row_page_publication_after_rename();
    let error = {
        let (store, catalog) = main.store_and_catalog_mut();
        store
            .compact_relational_row_pages(
                catalog,
                None,
                RelationalRowPageCompactionConfig::default(),
                &RuntimeTaskContext::default(),
            )
            .unwrap_err()
    };
    assert!(
        matches!(error, HawDBError::PublishOutcomeUnknown { .. }),
        "the compaction did not reach the injected publication: {error:?}"
    );
    assert_eq!(
        main.store().writes_fenced(),
        Some(StorageWritesFencedReason::PublishOutcomeUnknown)
    );
    // The fenced runtime still reads, refuses writes and keeps refusing them:
    // nothing on this handle clears the fence.
    main.store().ensure_usable().unwrap();
    assert_eq!(message_rows(&main), acknowledged_rows);
    for _ in 0..2 {
        let (store, catalog) = main.store_and_catalog_mut();
        let refused = store
            .create_node(catalog, "Blocked", BTreeMap::new())
            .unwrap_err();
        assert!(
            matches!(refused, HawDBError::StorageWritesFenced { .. }),
            "{refused:?}"
        );
        assert!(store.checkpoint(catalog).is_err());
    }
    assert_eq!(*main.head(), head, "the fenced runtime published nothing");
    drop(main);

    // Readmission reloads from the published head: not fenced, and exactly
    // the acknowledged state (published root plus replayed WAL).
    let mut main = fixture.admit(fixture.main, DurabilityPolicy::SyncOnEveryWrite);
    assert_eq!(main.store().writes_fenced(), None);
    assert_eq!(*main.head(), head);
    assert_eq!(main.store().commit_epoch(), acknowledged_epoch);
    assert_eq!(message_rows(&main), acknowledged_rows);
    assert_eq!(main.store().node_count_for_label(None), acknowledged_nodes);
    write_row(&mut main, "after-readmission");
    {
        let (store, catalog) = main.store_and_catalog_mut();
        store
            .compact_relational_row_pages(
                catalog,
                None,
                RelationalRowPageCompactionConfig::default(),
                &RuntimeTaskContext::default(),
            )
            .unwrap();
        store.checkpoint(catalog).unwrap();
    }
    drop(main);
    let main = fixture.admit(fixture.main, DurabilityPolicy::SyncOnEveryWrite);
    assert_eq!(message_rows(&main), acknowledged_rows + 1);
    assert_eq!(main.store().node_count_for_label(None), acknowledged_nodes);
}
