// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

//! Initial search-projection import with deferred durability
//! (`nowledge-co/hawdb#1707`).
//!
//! These tests pin the split between `apply_initial_import_projection_delta`
//! (resident only) and `checkpoint_initial_import_projection` (one full
//! rewrite): equivalence with per-page checkpoints, the crash/resume contract,
//! and the write volume of a geometric checkpoint schedule.

use super::*;
use crate::{SearchCheckpointReport, SearchDocument, SearchHit};

const IMPORT_SOURCE_EPOCH: u64 = 77;
const EMBEDDING_DIMENSION: usize = 8;
const QUERIES: [&str; 4] = [
    "alpha river",
    "copper lantern signal",
    "delta",
    "orbit mesa",
];
const VOCABULARY: [&str; 24] = [
    "alpha", "bravo", "copper", "delta", "ember", "fjord", "garnet", "harbor", "iris", "jade",
    "kestrel", "lantern", "meadow", "nectar", "orbit", "prism", "quartz", "river", "signal",
    "tundra", "umber", "vapor", "willow", "mesa",
];

struct ImportFixture {
    root: std::path::PathBuf,
    options: EmbeddedStoreOpenOptions,
}

impl ImportFixture {
    fn new(name: &str) -> Self {
        let root = unique_embedded_store_test_dir(name);
        let options = EmbeddedStoreOpenOptions::with_search_projection(
            root.join("graph"),
            root.join("search"),
            GraphMode::WritableCutover,
        );
        let (mut store, _) = EmbeddedStore::open_with_options(options.clone()).unwrap();
        store
            .graph_mut()
            .query("CREATE (:Memory {id: 'anchor', title: 'Import anchor'})")
            .unwrap();
        drop(store);
        Self { root, options }
    }

    fn open(&self) -> EmbeddedStore {
        EmbeddedStore::open_with_options(self.options.clone())
            .unwrap()
            .0
    }
}

impl Drop for ImportFixture {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.root);
    }
}

fn mix(mut value: u64) -> u64 {
    value ^= value >> 33;
    value = value.wrapping_mul(0xff51_afd7_ed55_8ccd);
    value ^= value >> 33;
    value = value.wrapping_mul(0xc4ce_b9fe_1a85_ec53);
    value ^ (value >> 33)
}

fn import_row(index: usize, revision: u64) -> SearchProjectionRow {
    let seed = mix((index as u64) << 8 | revision);
    let words = 6 + (seed % 10) as usize;
    let body = (0..words)
        .map(|offset| VOCABULARY[(mix(seed.wrapping_add(offset as u64)) % 24) as usize])
        .collect::<Vec<_>>()
        .join(" ");
    let embedding = (0..EMBEDDING_DIMENSION)
        .map(|axis| (mix(seed ^ axis as u64) % 1000) as f32 / 1000.0)
        .collect();
    SearchProjectionRow {
        kind: SearchProjectionKind::Memory,
        external_id: format!("m{index:05}"),
        title: format!("{} {index}", VOCABULARY[index % 24]),
        body,
        embedding: Some(embedding),
        source_id: None,
        metadata: BTreeMap::from([("revision".to_string(), revision.to_string())]),
    }
}

/// Page `page` inserts `rows` new documents, rewrites one document of the
/// previous page, and deletes one document of the page before that, so replay
/// must be order-preserving and idempotent rather than insert-only.
fn import_page(page: usize, rows: usize) -> SearchProjectionDelta {
    let mut upserts = (page * rows..(page + 1) * rows)
        .map(|index| import_row(index, 0))
        .collect::<Vec<_>>();
    let mut deletes = Vec::new();
    if page >= 1 {
        upserts.push(import_row((page - 1) * rows, page as u64));
    }
    if page >= 2 {
        deletes.push(format!("memory:m{:05}", (page - 2) * rows + 1));
    }
    SearchProjectionDelta {
        upserts,
        deletes,
        max_operations: None,
        source_graph_commit_epoch: Some(IMPORT_SOURCE_EPOCH),
    }
}

fn hit_signature(hits: Vec<SearchHit>) -> Vec<(String, u64, u64, u64)> {
    hits.into_iter()
        .map(|hit| {
            (
                hit.id,
                hit.score.to_bits(),
                hit.text_score.to_bits(),
                hit.vector_score.to_bits(),
            )
        })
        .collect()
}

/// Observable projection state: every candidate document plus ranked text and
/// hybrid hits (ids and exact score bits) and the durable import provenance.
#[derive(Debug, PartialEq)]
struct ProjectionState {
    documents: Vec<Option<SearchDocument>>,
    hits: Vec<Vec<(String, u64, u64, u64)>>,
    import_source_graph_commit_epoch: Option<u64>,
}

fn projection_state(store: &EmbeddedStore, max_documents: usize) -> ProjectionState {
    let index = store.search_projection().unwrap().index();
    let documents = (0..max_documents)
        .map(|id| index.document(&format!("memory:m{id:05}")).cloned())
        .collect();
    // Rank with every retriever this feature profile compiles in.
    let probe = import_row(3, 0).embedding.unwrap();
    let mut modes = Vec::new();
    if cfg!(feature = "full-text-search") {
        modes.push((SearchMode::Text, None));
    }
    if cfg!(feature = "vector-search") {
        modes.push((SearchMode::Vector, Some(probe.as_slice())));
    }
    if cfg!(all(feature = "full-text-search", feature = "vector-search")) {
        modes.push((SearchMode::Hybrid, Some(probe.as_slice())));
    }
    let mut hits = Vec::new();
    for query in QUERIES {
        for (mode, embedding) in &modes {
            hits.push(hit_signature(
                index.search(query, *embedding, *mode, 20).unwrap(),
            ));
        }
    }
    ProjectionState {
        documents,
        hits,
        import_source_graph_commit_epoch: index
            .projection_freshness()
            .import_source_graph_commit_epoch,
    }
}

fn checkpoint_bytes(report: &SearchCheckpointReport) -> u64 {
    report
        .snapshot_compressed_bytes
        .saturating_add(report.projection_bytes_written)
}

/// Host-side schedule recommended in the docs: checkpoint when the
/// un-checkpointed input reached the size already checkpointed (doubling), but
/// never let the un-checkpointed gap exceed `cap_bytes`.
fn geometric_checkpoint_due(pending: u64, checkpointed: u64, cap_bytes: Option<u64>) -> bool {
    pending >= checkpointed || cap_bytes.is_some_and(|cap| pending >= cap)
}

#[derive(Debug, Default)]
struct ImportRun {
    checkpoints: Vec<SearchCheckpointReport>,
    /// Pages covered by each checkpoint, i.e. the host's durable cursor.
    checkpoint_cursors: Vec<usize>,
    peak_pending_bytes: u64,
}

impl ImportRun {
    fn total_bytes(&self) -> u64 {
        self.checkpoints.iter().map(checkpoint_bytes).sum()
    }

    fn final_bytes(&self) -> u64 {
        self.checkpoints.last().map_or(0, checkpoint_bytes)
    }
}

/// Imports pages `start..end`, checkpointing after page `p` when `due` says
/// so and always after the last page when `finish` is set.
fn import_pages(
    store: &mut EmbeddedStore,
    pages: std::ops::Range<usize>,
    rows: usize,
    run: &mut ImportRun,
    checkpointed_bytes: &mut u64,
    mut due: impl FnMut(usize, u64, u64) -> bool,
    finish: bool,
) {
    let end = pages.end;
    for page in pages {
        store
            .apply_initial_import_projection_delta(import_page(page, rows), IMPORT_SOURCE_EPOCH)
            .unwrap();
        let pending = store.initial_import_projection_pending().unwrap();
        assert!(pending.uncheckpointed_deltas >= 1);
        run.peak_pending_bytes = run
            .peak_pending_bytes
            .max(pending.uncheckpointed_input_bytes);
        if due(
            page,
            pending.uncheckpointed_input_bytes,
            *checkpointed_bytes,
        ) || (finish && page + 1 == end)
        {
            run.checkpoints
                .push(store.checkpoint_initial_import_projection().unwrap());
            run.checkpoint_cursors.push(page + 1);
            *checkpointed_bytes += pending.uncheckpointed_input_bytes;
            assert_eq!(
                store.initial_import_projection_pending(),
                Some(Default::default())
            );
        }
    }
}

#[test]
fn initial_import_1707_deferred_checkpoint_matches_per_page_checkpoint() {
    const PAGES: usize = 12;
    const ROWS: usize = 25;
    let max_documents = PAGES * ROWS;

    let per_page = ImportFixture::new("initial_import_1707_per_page");
    let mut store = per_page.open();
    let mut per_page_reports = Vec::new();
    for page in 0..PAGES {
        per_page_reports.push(
            store
                .apply_initial_import_projection_delta_and_checkpoint(
                    import_page(page, ROWS),
                    IMPORT_SOURCE_EPOCH,
                )
                .unwrap(),
        );
        assert_eq!(
            store.initial_import_projection_pending(),
            Some(Default::default())
        );
    }
    let expected = projection_state(&store, max_documents);
    drop(store);

    let deferred = ImportFixture::new("initial_import_1707_deferred");
    let mut store = deferred.open();
    let mut deferred_reports = Vec::new();
    for page in 0..PAGES {
        deferred_reports.push(
            store
                .apply_initial_import_projection_delta(import_page(page, ROWS), IMPORT_SOURCE_EPOCH)
                .unwrap(),
        );
    }
    let pending = store.initial_import_projection_pending().unwrap();
    assert_eq!(pending.uncheckpointed_deltas, PAGES as u64);
    assert!(pending.uncheckpointed_input_bytes > 0);
    // The resident state is already searchable before durability.
    assert_eq!(projection_state(&store, max_documents), expected);
    let report = store.checkpoint_initial_import_projection().unwrap();
    assert_eq!(report.document_count, expected_document_count(PAGES, ROWS));
    // Only the per-page variant publishes, so only it reports cleanup.
    for report in &mut per_page_reports {
        let cleanup = report
            .projection_cleanup
            .take()
            .expect("checkpoint cleanup");
        assert!(!cleanup.retry_required, "{cleanup:?}");
    }
    assert!(deferred_reports
        .iter()
        .all(|report| report.projection_cleanup.is_none()));
    assert!(!report.projection_cleanup.unwrap().retry_required);
    assert_eq!(per_page_reports, deferred_reports);
    assert_eq!(projection_state(&store, max_documents), expected);
    drop(store);

    // Both durable projections reopen to the same state.
    assert_eq!(projection_state(&deferred.open(), max_documents), expected);
    assert_eq!(projection_state(&per_page.open(), max_documents), expected);
}

fn expected_document_count(pages: usize, rows: usize) -> usize {
    pages * rows - pages.saturating_sub(2)
}

#[test]
fn initial_import_1707_crash_resumes_from_last_checkpoint_without_skips_or_duplicates() {
    const PAGES: usize = 24;
    const ROWS: usize = 10;
    let max_documents = PAGES * ROWS;

    // Uninterrupted reference run with the geometric schedule.
    let reference = ImportFixture::new("initial_import_1707_reference");
    let mut store = reference.open();
    let mut reference_run = ImportRun::default();
    let mut checkpointed = 0;
    import_pages(
        &mut store,
        0..PAGES,
        ROWS,
        &mut reference_run,
        &mut checkpointed,
        |_, pending, checkpointed| geometric_checkpoint_due(pending, checkpointed, None),
        true,
    );
    let final_state = projection_state(&store, max_documents);
    drop(store);
    // Doubling checkpoints at pages 1, 2, 4, 8, 16 (approximately; the input
    // estimate is per byte) plus the end-of-import checkpoint.
    let last_doubling_cursor =
        reference_run.checkpoint_cursors[reference_run.checkpoint_cursors.len() - 2];
    assert!(
        (PAGES / 2..PAGES - 2).contains(&last_doubling_cursor),
        "{:?}",
        reference_run.checkpoint_cursors
    );

    // Crash points: before any checkpoint, inside an early gap, and inside the
    // last and largest gap (after the final doubling checkpoint, before the
    // end-of-import checkpoint), which loses up to about half the import.
    for (crash_after_pages, label) in [
        (1, "before_first"),
        (3, "early_gap"),
        (PAGES - 1, "last_gap"),
    ] {
        let fixture = ImportFixture::new(&format!("initial_import_1707_crash_{label}"));
        let handle = EmbeddedStoreHandle::new(fixture.open()).unwrap();
        // Host-persisted resume state, written only after a checkpoint
        // returned `Ok`: the page cursor and the checkpointed input bytes
        // that seed the doubling schedule.
        let mut durable_cursor = 0usize;
        let mut persisted_checkpointed_bytes = 0u64;
        let mut durable_state = None;
        let mut checkpointed = 0u64;
        let mut pending_at_crash = 0;
        for page in 0..crash_after_pages {
            handle
                .apply_initial_import_projection_delta(import_page(page, ROWS), IMPORT_SOURCE_EPOCH)
                .unwrap();
            let pending = handle.initial_import_projection_pending().unwrap().unwrap();
            pending_at_crash = pending.uncheckpointed_deltas;
            // `before_first` never checkpoints: the crash precedes page 1's
            // durability.
            if label != "before_first"
                && geometric_checkpoint_due(pending.uncheckpointed_input_bytes, checkpointed, None)
            {
                handle.checkpoint_initial_import_projection().unwrap();
                checkpointed += pending.uncheckpointed_input_bytes;
                // The host advances its durable cursor only after the
                // checkpoint acknowledged success.
                durable_cursor = page + 1;
                persisted_checkpointed_bytes = checkpointed;
                let store = handle.read_store().unwrap();
                durable_state = Some(projection_state(&store, max_documents));
            }
        }
        assert!(pending_at_crash >= 1, "{label}: crash must lose pages");
        if label == "last_gap" {
            assert_eq!(durable_cursor, last_doubling_cursor);
            assert_eq!(
                pending_at_crash as usize,
                crash_after_pages - durable_cursor
            );
        }
        // Crash: drop the process state without a checkpoint.
        drop(handle);

        let mut store = fixture.open();
        let recovered = projection_state(&store, max_documents);
        match &durable_state {
            Some(state) => assert_eq!(&recovered, state, "{label}"),
            None => {
                assert_eq!(durable_cursor, 0);
                assert!(recovered.documents.iter().all(Option::is_none));
                assert_eq!(recovered.import_source_graph_commit_epoch, None);
                assert_eq!(
                    store.search_projection().unwrap().index().document_count(),
                    0
                );
            }
        }
        if durable_cursor > 0 {
            assert_eq!(
                recovered.import_source_graph_commit_epoch,
                Some(IMPORT_SOURCE_EPOCH)
            );
        }
        assert_eq!(
            store.initial_import_projection_pending(),
            Some(Default::default())
        );

        // Resume from the durable cursor. Replaying the last durable page as
        // well models a host that crashed after the checkpoint but before it
        // persisted its cursor; replay is idempotent.
        let replay_from = durable_cursor.saturating_sub(1);
        let mut run = ImportRun::default();
        // Seed the doubling schedule from the persisted count, not from 0.
        let mut checkpointed = persisted_checkpointed_bytes;
        import_pages(
            &mut store,
            replay_from..PAGES,
            ROWS,
            &mut run,
            &mut checkpointed,
            |_, pending, checkpointed| geometric_checkpoint_due(pending, checkpointed, None),
            true,
        );
        assert_eq!(
            projection_state(&store, max_documents),
            final_state,
            "{label}"
        );
        assert_eq!(
            store.search_projection().unwrap().index().document_count(),
            expected_document_count(PAGES, ROWS)
        );
        drop(store);
        assert_eq!(
            projection_state(&fixture.open(), max_documents),
            final_state,
            "{label} after reopen"
        );

        // A seeded resume needs at most one more full rewrite than the
        // uninterrupted schedule still had left; restarting the count at 0
        // instead re-checkpoints after 1, 2, 4, ... replayed pages.
        let remaining_reference = reference_run
            .checkpoint_cursors
            .iter()
            .filter(|cursor| **cursor > durable_cursor)
            .count();
        assert_eq!(
            run.checkpoints.len(),
            scheduled_checkpoints(replay_from..PAGES, ROWS, persisted_checkpointed_bytes),
            "{label}"
        );
        assert!(
            run.checkpoints.len() <= remaining_reference + 1,
            "{label}: {} resumed checkpoints, {remaining_reference} remaining in the reference",
            run.checkpoints.len()
        );
        if label == "last_gap" {
            let unseeded = scheduled_checkpoints(replay_from..PAGES, ROWS, 0);
            assert!(
                unseeded >= run.checkpoints.len() + 2,
                "unseeded resume {unseeded} vs seeded {}",
                run.checkpoints.len()
            );
        }
    }
}

/// Checkpoints the doubling schedule takes over `pages` (plus the final one)
/// when seeded with `checkpointed` input bytes. Mirrors `import_pages`.
fn scheduled_checkpoints(
    pages: std::ops::Range<usize>,
    rows: usize,
    mut checkpointed: u64,
) -> usize {
    let end = pages.end;
    let mut pending = 0u64;
    let mut checkpoints = 0;
    for page in pages {
        pending +=
            crate::embedded_store::search_projection_delta_bytes(&import_page(page, rows)) as u64;
        if geometric_checkpoint_due(pending, checkpointed, None) || page + 1 == end {
            checkpoints += 1;
            checkpointed += pending;
            pending = 0;
        }
    }
    checkpoints
}

#[test]
fn initial_import_1711_crash_inside_checkpoint_reopens_previous_or_new() {
    // #1711: the resident checkpoint writes generation-named files, commits by
    // renaming the selector, then re-links the current names. Model a crash
    // on either side of the selector from the files of a completed checkpoint.
    const ROWS: usize = 10;
    const SELECTOR: &str = "search_projection.out_of_core.manifest.hawdb";
    let fixture = ImportFixture::new("initial_import_1711_crash_inside_checkpoint");
    let search = fixture.root.join("search");
    let previous = fixture.root.join("search_previous");
    let mut store = fixture.open();
    store
        .apply_initial_import_projection_delta(import_page(0, ROWS), IMPORT_SOURCE_EPOCH)
        .unwrap();
    store.checkpoint_initial_import_projection().unwrap();
    let first = projection_state(&store, 2 * ROWS);
    drop(store);
    copy_files(&search, &previous, |_| true);
    let mut store = fixture.open();
    store
        .apply_initial_import_projection_delta(import_page(1, ROWS), IMPORT_SOURCE_EPOCH)
        .unwrap();
    store.checkpoint_initial_import_projection().unwrap();
    let second = projection_state(&store, 2 * ROWS);
    drop(store);
    assert_ne!(first, second);
    let new_name = |name: &str| !previous.join(name).exists();

    for (name, after_selector) in [("before_selector", false), ("after_selector", true)] {
        let torn = fixture.root.join(format!("search_{name}"));
        copy_files(&previous, &torn, |_| true);
        // Every generation file of the next checkpoint is present. Before the
        // selector, the snapshot the old protocol replaced first is new too.
        copy_files(&search, &torn, |name| {
            new_name(name)
                || (after_selector && name == SELECTOR)
                || (!after_selector && name == "search_projection.hawdb")
        });
        let mut options = fixture.options.clone();
        options.search_projection_path = Some(torn.clone());
        let (mut store, _) = EmbeddedStore::open_with_options(options).unwrap();
        if after_selector {
            assert_eq!(projection_state(&store, 2 * ROWS), second);
            continue;
        }
        assert_eq!(projection_state(&store, 2 * ROWS), first);
        // The host's cursor still names page 0: replay page 1.
        store
            .apply_initial_import_projection_delta(import_page(1, ROWS), IMPORT_SOURCE_EPOCH)
            .unwrap();
        store.checkpoint_initial_import_projection().unwrap();
        assert_eq!(projection_state(&store, 2 * ROWS), second);
    }
}

#[test]
fn pre_1711_crash_state_is_a_typed_search_projection_mismatch() {
    // HawDB <= 0.31.0 replaced the resident snapshot before it renamed the
    // selector, and wrote no generation snapshot to re-derive from. A crash
    // between the two leaves the next snapshot beside the previous selector.
    // Opening it is refused as a typed mismatch (#1735) and the graph, which
    // opens first, stays usable without the projection.
    const ROWS: usize = 10;
    let fixture = ImportFixture::new("pre_1711_crash_state_typed_mismatch");
    let search = fixture.root.join("search");
    let previous = fixture.root.join("search_previous");
    let mut store = fixture.open();
    store
        .apply_initial_import_projection_delta(import_page(0, ROWS), IMPORT_SOURCE_EPOCH)
        .unwrap();
    store.checkpoint_initial_import_projection().unwrap();
    drop(store);
    copy_files(&search, &previous, |_| true);
    let mut store = fixture.open();
    store
        .apply_initial_import_projection_delta(import_page(1, ROWS), IMPORT_SOURCE_EPOCH)
        .unwrap();
    store.checkpoint_initial_import_projection().unwrap();
    drop(store);

    let torn = fixture.root.join("search_torn");
    copy_files(&previous, &torn, |name| {
        !name.starts_with("search_projection.")
            || name.starts_with("search_projection.out_of_core.")
    });
    copy_files(&search, &torn, |name| name == "search_projection.hawdb");
    let mut options = fixture.options.clone();
    options.search_projection_path = Some(torn.clone());
    let Err(error) = EmbeddedStoreHandle::open_with_options(options) else {
        panic!("a mismatched resident projection must be refused");
    };
    assert!(
        matches!(
            &error,
            HawDBError::SearchProjectionMismatch { projection: Some(path), .. } if *path == torn
        ),
        "{error:?}"
    );
    assert_eq!(
        error.to_string(),
        "storage error: resident search snapshot does not match the published immutable projection; incremental catch-up cannot repair it: rebuild it from the graph into a new directory with EmbeddedStoreHandle::rebuild_out_of_core_search_projection, or rebuild a resident projection with Database::rebuild_search_projection"
    );

    // The graph is intact and its handle is not poisoned.
    let graph_only = EmbeddedStoreOpenOptions::graph_only(
        fixture.root.join("graph"),
        GraphMode::WritableCutover,
    );
    let (handle, _) = EmbeddedStoreHandle::open_with_options(graph_only).unwrap();
    assert!(!handle.storage_handle_poisoned().unwrap());
    let rows = handle
        .write_store()
        .unwrap()
        .graph_mut()
        .database_mut()
        .query("MATCH (m:Memory) RETURN m.id AS id")
        .unwrap()
        .rows;
    assert_eq!(rows.len(), 1);
    assert_eq!(
        rows[0].get("id"),
        Some(&Value::String("anchor".to_string()))
    );
    drop(handle);

    // Rebuilding the projection from the graph replaces the refused directory.
    std::fs::remove_dir_all(&torn).unwrap();
    let mut options = fixture.options.clone();
    options.search_projection_path = Some(torn);
    let (mut store, report) = EmbeddedStore::open_with_options(options).unwrap();
    assert!(report.search_projection_opened);
    store
        .apply_initial_import_projection_delta(import_page(0, ROWS), IMPORT_SOURCE_EPOCH)
        .unwrap();
    store.checkpoint_initial_import_projection().unwrap();
}

fn copy_files(from: &std::path::Path, to: &std::path::Path, keep: impl Fn(&str) -> bool) {
    std::fs::create_dir_all(to).unwrap();
    for entry in std::fs::read_dir(from).unwrap() {
        let entry = entry.unwrap();
        assert!(entry.file_type().unwrap().is_file(), "{entry:?}");
        let name = entry.file_name().into_string().unwrap();
        if keep(&name) {
            std::fs::copy(entry.path(), to.join(&name)).unwrap();
        }
    }
}

fn run_schedule(
    name: &str,
    pages: usize,
    rows: usize,
    due: impl FnMut(usize, u64, u64) -> bool,
) -> ImportRun {
    let fixture = ImportFixture::new(name);
    let mut store = fixture.open();
    let mut run = ImportRun::default();
    let mut checkpointed = 0;
    import_pages(
        &mut store,
        0..pages,
        rows,
        &mut run,
        &mut checkpointed,
        due,
        true,
    );
    run
}

#[test]
fn initial_import_1707_geometric_schedule_bounds_write_amplification() {
    const ROWS: usize = 20;
    let mut geometric_ratios = Vec::new();
    for pages in [8usize, 32] {
        let per_page = run_schedule(
            &format!("initial_import_1707_write_per_page_{pages}"),
            pages,
            ROWS,
            |_, _, _| true,
        );
        let geometric = run_schedule(
            &format!("initial_import_1707_write_geometric_{pages}"),
            pages,
            ROWS,
            |_, pending, checkpointed| geometric_checkpoint_due(pending, checkpointed, None),
        );
        assert_eq!(per_page.checkpoints.len(), pages);
        // The last checkpoint of either schedule writes the same final index.
        let final_bytes = geometric.final_bytes();
        assert!(final_bytes > 0);
        assert_eq!(
            per_page.checkpoints.last().unwrap().document_count,
            geometric.checkpoints.last().unwrap().document_count
        );
        let log2_pages = usize::BITS - pages.leading_zeros();
        assert!(
            geometric.checkpoints.len() <= log2_pages as usize + 2,
            "pages={pages}: {} checkpoints at {:?}",
            geometric.checkpoints.len(),
            geometric.checkpoint_cursors
        );
        // Generations are published once per checkpoint and stay monotonic.
        assert!(geometric
            .checkpoints
            .windows(2)
            .all(|pair| pair[0].projection_generation < pair[1].projection_generation));
        let ratio = geometric.total_bytes() as f64 / final_bytes as f64;
        assert!(
            ratio <= 3.0,
            "pages={pages}: geometric wrote {} bytes for a {final_bytes}-byte index",
            geometric.total_bytes()
        );
        geometric_ratios.push(ratio);
        // Per-page checkpointing is quadratic: about pages/2 full rewrites.
        let per_page_ratio = per_page.total_bytes() as f64 / final_bytes as f64;
        assert!(
            per_page_ratio >= pages as f64 / 4.0,
            "pages={pages}: per-page ratio {per_page_ratio}"
        );
        // Un-checkpointed input peaks near half the import under doubling.
        assert!(geometric.peak_pending_bytes > per_page.peak_pending_bytes);

        // Capping the gap trades back some write volume for bounded loss.
        let cap = geometric.peak_pending_bytes / 4;
        let capped = run_schedule(
            &format!("initial_import_1707_write_capped_{pages}"),
            pages,
            ROWS,
            |_, pending, checkpointed| geometric_checkpoint_due(pending, checkpointed, Some(cap)),
        );
        // The gap can overshoot the cap by at most the page that crossed it.
        assert!(capped.peak_pending_bytes < cap + per_page.peak_pending_bytes);
        assert!(capped.total_bytes() <= per_page.total_bytes());
        assert!(capped.checkpoints.len() >= geometric.checkpoints.len());
    }
    // The geometric amplification does not grow with the page count.
    assert!(geometric_ratios[1] <= 3.0 && geometric_ratios[0] <= 3.0);
}

fn single_background_slot_governor() -> hawdb_qos::RuntimeGovernor {
    use hawdb_qos::{
        IoConcurrencyBudget, RuntimeGovernor, RuntimeGovernorConfig, RuntimeMemorySnapshot,
        RuntimeResourceBudget, RuntimeResourceSnapshot,
    };
    use std::num::NonZeroUsize;
    RuntimeGovernor::new(
        RuntimeGovernorConfig {
            memory_budget_bytes: Some(2 << 30),
            result_budget_bytes: 128 << 20,
            background_task_limit: NonZeroUsize::new(1),
            ..RuntimeGovernorConfig::shared_host()
        },
        RuntimeResourceSnapshot::from_parts(
            RuntimeResourceBudget::from_limits(NonZeroUsize::new(2).unwrap(), None, None),
            RuntimeMemorySnapshot::from_limits(Some(8 << 30), Some(6 << 30), None, None, None),
        ),
        IoConcurrencyBudget::new(2, 1),
    )
}

fn hold_background_slot(governor: &hawdb_qos::RuntimeGovernor) -> hawdb_qos::RuntimePermit {
    governor
        .try_admit(
            hawdb_qos::RuntimeWorkRequest::background_maintenance(0)
                .with_blocking(false)
                .with_cpu_slots(0),
        )
        .expect("single background slot should be free")
}

fn wait_for_queued_waiter(governor: &hawdb_qos::RuntimeGovernor, timeout: std::time::Duration) {
    let started = std::time::Instant::now();
    while governor.snapshot().queued_admission_waiters < 1 {
        assert!(
            started.elapsed() < timeout,
            "initial import waiter never queued"
        );
        std::thread::yield_now();
    }
}

#[test]
fn initial_import_1715_waiting_admission_succeeds_after_background_slot_releases() {
    use crate::SearchMaintenanceAdmission;
    use std::time::Duration;

    let fixture = ImportFixture::new("initial_import_1715_wait_success");
    let governor = single_background_slot_governor();
    assert_eq!(governor.snapshot().limits.background_task_limit.get(), 1);
    let (handle, _) = EmbeddedStoreHandle::open_with_options_and_runtime_governor(
        fixture.options.clone(),
        governor.clone(),
    )
    .unwrap();
    let wait = Duration::from_secs(10);

    // 1. apply_initial_import_projection_delta_with_admission
    let permit = hold_background_slot(&governor);
    let apply_thread = std::thread::spawn({
        let handle = handle.clone();
        move || {
            handle.apply_initial_import_projection_delta_with_admission(
                import_page(0, 4),
                IMPORT_SOURCE_EPOCH,
                &SearchMaintenanceAdmission::new().with_wait(wait),
            )
        }
    });
    wait_for_queued_waiter(&governor, wait);
    drop(permit);
    let apply_report = apply_thread.join().unwrap().unwrap();
    assert_eq!(apply_report.upserted_documents, 4);
    let pending = handle
        .initial_import_projection_pending()
        .unwrap()
        .expect("pending counters set after apply");
    assert_eq!(pending.uncheckpointed_deltas, 1);

    // 2. checkpoint_initial_import_projection_with_admission
    let permit = hold_background_slot(&governor);
    let ckpt_thread = std::thread::spawn({
        let handle = handle.clone();
        move || {
            handle.checkpoint_initial_import_projection_with_admission(
                &SearchMaintenanceAdmission::new().with_wait(wait),
            )
        }
    });
    wait_for_queued_waiter(&governor, wait);
    drop(permit);
    let ckpt_report = ckpt_thread.join().unwrap().unwrap();
    assert_eq!(ckpt_report.document_count, 4);
    assert_eq!(
        handle
            .initial_import_projection_pending()
            .unwrap()
            .unwrap()
            .uncheckpointed_deltas,
        0
    );

    // 3. apply_initial_import_projection_delta_and_checkpoint_with_admission
    let permit = hold_background_slot(&governor);
    let combined_thread = std::thread::spawn({
        let handle = handle.clone();
        move || {
            handle.apply_initial_import_projection_delta_and_checkpoint_with_admission(
                import_page(1, 4),
                IMPORT_SOURCE_EPOCH,
                &SearchMaintenanceAdmission::new().with_wait(wait),
            )
        }
    });
    wait_for_queued_waiter(&governor, wait);
    drop(permit);
    let combined_report = combined_thread.join().unwrap().unwrap();
    assert!(combined_report.upserted_documents >= 4);
    assert_eq!(
        handle
            .initial_import_projection_pending()
            .unwrap()
            .unwrap()
            .uncheckpointed_deltas,
        0
    );
    assert_eq!(governor.snapshot().queued_admission_waiters, 0);

    // Reopen confirms durability and exact import provenance.
    drop(handle);
    let reopened = fixture.open();
    let index = reopened.search_projection().unwrap().index();
    assert_eq!(
        index
            .projection_freshness()
            .import_source_graph_commit_epoch,
        Some(IMPORT_SOURCE_EPOCH)
    );
    assert!(index.document("memory:m00000").is_some());
    assert!(index.document("memory:m00004").is_some());
}

#[test]
fn initial_import_1715_waiting_admission_timeout_leaves_no_partial_state() {
    use crate::SearchMaintenanceAdmission;
    use std::time::Duration;

    let fixture = ImportFixture::new("initial_import_1715_wait_timeout");
    let governor = single_background_slot_governor();
    let (handle, _) = EmbeddedStoreHandle::open_with_options_and_runtime_governor(
        fixture.options.clone(),
        governor.clone(),
    )
    .unwrap();

    // Seed one durable checkpoint so we can compare manifest bytes before and after.
    handle
        .apply_initial_import_projection_delta_and_checkpoint(
            import_page(0, 4),
            IMPORT_SOURCE_EPOCH,
        )
        .unwrap();
    let manifest_path = fixture
        .root
        .join("search")
        .join("search_projection.out_of_core.manifest.hawdb");
    let manifest_before = std::fs::read(&manifest_path).unwrap();
    let pending_before = handle.initial_import_projection_pending().unwrap();

    let held = hold_background_slot(&governor);
    let timeout = Duration::from_millis(120);

    // Fail-fast default methods still refuse immediately.
    let err = handle
        .apply_initial_import_projection_delta(import_page(1, 4), IMPORT_SOURCE_EPOCH)
        .unwrap_err();
    assert!(
        matches!(err, HawDBError::RuntimeAdmissionRefused(_)),
        "{err:?}"
    );

    // All three waiting variants return retryable RuntimeAdmissionRefused on timeout.
    for (label, result) in [
        (
            "apply",
            handle
                .apply_initial_import_projection_delta_with_admission(
                    import_page(1, 4),
                    IMPORT_SOURCE_EPOCH,
                    &SearchMaintenanceAdmission::new().with_wait(timeout),
                )
                .map(|_| ()),
        ),
        (
            "checkpoint",
            handle
                .checkpoint_initial_import_projection_with_admission(
                    &SearchMaintenanceAdmission::new().with_wait(timeout),
                )
                .map(|_| ()),
        ),
        (
            "apply_and_checkpoint",
            handle
                .apply_initial_import_projection_delta_and_checkpoint_with_admission(
                    import_page(1, 4),
                    IMPORT_SOURCE_EPOCH,
                    &SearchMaintenanceAdmission::new().with_wait(timeout),
                )
                .map(|_| ()),
        ),
    ] {
        let error = result.expect_err(label);
        match &error {
            HawDBError::RuntimeAdmissionRefused(refusal) => {
                assert!(refusal.retryable, "{label}: {error:?}");
            }
            other => panic!("{label}: expected retryable RuntimeAdmissionRefused, got {other:?}"),
        }
    }

    // Cancellation while queued returns RuntimeTaskStopped without mutating state.
    let token = hawdb_core::RuntimeCancellationToken::new();
    let cancelled = std::thread::spawn({
        let handle = handle.clone();
        let token = token.clone();
        move || {
            handle.apply_initial_import_projection_delta_with_admission(
                import_page(1, 4),
                IMPORT_SOURCE_EPOCH,
                &SearchMaintenanceAdmission::new()
                    .with_wait(Duration::from_secs(10))
                    .with_cancellation(token),
            )
        }
    });
    wait_for_queued_waiter(&governor, Duration::from_secs(10));
    token.cancel();
    let stop_error = cancelled.join().unwrap().unwrap_err();
    assert!(
        matches!(stop_error, HawDBError::RuntimeTaskStopped(_)),
        "{stop_error:?}"
    );

    assert_eq!(
        handle.initial_import_projection_pending().unwrap(),
        pending_before
    );
    assert_eq!(std::fs::read(&manifest_path).unwrap(), manifest_before);
    assert_eq!(governor.snapshot().queued_admission_waiters, 0);
    drop(held);

    // Confirm no un-checkpointed page from page 1 leaked into the projection.
    assert!(handle
        .read_store()
        .unwrap()
        .search_projection()
        .unwrap()
        .index()
        .document("memory:m00004")
        .is_none());
}

#[test]
fn initial_import_1715_single_background_slot_contends_cleanly_with_automatic_checkpoint() {
    use crate::SearchMaintenanceAdmission;
    use std::time::{Duration, Instant};

    let fixture = ImportFixture::new("initial_import_1715_auto_ckpt_contention");
    let governor = single_background_slot_governor();
    assert_eq!(governor.snapshot().limits.background_task_limit.get(), 1);
    let options = fixture
        .options
        .clone()
        .with_database_config(DatabaseConfig {
            automatic_checkpoint_max_age: Duration::from_millis(20),
            ..DatabaseConfig::default()
        });
    let (handle, _) =
        EmbeddedStoreHandle::open_with_options_and_runtime_governor(options, governor.clone())
            .unwrap();

    // Seed initial import pages concurrently with graph commits that trigger
    // automatic checkpoints on the sole Background slot.
    let writer = std::thread::spawn({
        let handle = handle.clone();
        move || {
            for index in 0..8usize {
                handle
                    .with_transaction(|tx| {
                        tx.query(&format!("CREATE (:Memory {{id: 'auto-{index}'}})"))
                    })
                    .unwrap();
                std::thread::sleep(Duration::from_millis(25));
            }
        }
    });
    let admission = SearchMaintenanceAdmission::new().with_wait(Duration::from_secs(20));
    for page in 0..4usize {
        handle
            .apply_initial_import_projection_delta_with_admission(
                import_page(page, 4),
                IMPORT_SOURCE_EPOCH,
                &admission,
            )
            .unwrap();
        handle
            .checkpoint_initial_import_projection_with_admission(&admission)
            .unwrap();
    }
    writer.join().unwrap();

    let started = Instant::now();
    loop {
        let report = handle
            .read_store()
            .unwrap()
            .graph
            .database()
            .automatic_checkpoint_report()
            .unwrap();
        if report.as_ref().is_some_and(|r| r.completed_checkpoints > 0) {
            break;
        }
        assert!(
            started.elapsed() < Duration::from_secs(20),
            "automatic checkpoint never published under single-slot contention: {report:?}"
        );
        std::thread::sleep(Duration::from_millis(20));
    }
    assert_eq!(
        handle
            .initial_import_projection_pending()
            .unwrap()
            .unwrap()
            .uncheckpointed_deltas,
        0
    );
    drop(handle);
    // Automatic checkpointing runs on a 20 ms timer while `handle` is open and
    // can still have an unscheduled waiter in `governor` after the first
    // checkpoint completes. Dropping `handle` stops and joins the background
    // worker, so any waiter or background permit left behind now is a leak.
    let settled = governor.snapshot();
    assert_eq!(settled.queued_admission_waiters, 0);
    assert_eq!(settled.active_background_tasks, 0);

    let reopened = fixture.open();
    let index = reopened.search_projection().unwrap().index();
    assert_eq!(
        index
            .projection_freshness()
            .import_source_graph_commit_epoch,
        Some(IMPORT_SOURCE_EPOCH)
    );
    for id in [0usize, 4, 8, 12] {
        assert!(
            index.document(&format!("memory:m{id:05}")).is_some(),
            "missing m{id:05}"
        );
    }
}
