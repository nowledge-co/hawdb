// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

//! A checkpoint moves the base under a running row-directory migration
//! (`hawdb#3213`). Staged work for unchanged pages must survive it.

use super::chunked_dir::{collect_descriptors, multi_page_delta};
use super::*;
use crate::background::CheckpointWorkContext;
use crate::relational::row_page::publication::{
    RowPageDirMigrateStep, RowPageDirMigrator, ROW_DIR_MIGRATE_DIR,
};

const LEAF: usize = 4;
const PAGES: u64 = 200;

struct Store {
    directory: PathBuf,
    generation: u64,
    base: RelationalRowPageRootReader,
    interior_fanout: usize,
}

impl Store {
    fn new(name: &str, tables: &[&str]) -> Self {
        let directory = unique_test_dir(name);
        let config = RelationalRowPagePublicationConfig::default();
        let ids: Vec<u64> = (1..=PAGES).collect();
        RelationalRowPagePublisher::new(config)
            .publish(
                &directory,
                1,
                10,
                None,
                tables
                    .iter()
                    .map(|table| multi_page_delta(table, 1, 10, &ids))
                    .collect(),
            )
            .unwrap();
        let base = RelationalRowPageRootReader::open_generation(&directory, 1, config).unwrap();
        Self {
            directory,
            generation: 1,
            base,
            interior_fanout: 4,
        }
    }

    /// Publishes one legacy checkpoint.
    fn checkpoint(&mut self, delta: RelationalRowPageTableDelta) {
        let config = RelationalRowPagePublicationConfig::default();
        let next = self.generation + 1;
        RelationalRowPagePublisher::new(config)
            .persist_generation(
                RelationalRowPageGenerationRequest {
                    directory: &self.directory,
                    generation: next,
                    source_commit_epoch: next * 10,
                    base: Some(&self.base),
                    expected_previous_generation: Some(self.generation),
                    overflow_root: None,
                },
                vec![delta],
            )
            .unwrap();
        self.base =
            RelationalRowPageRootReader::open_generation(&self.directory, next, config).unwrap();
        self.generation = next;
    }

    /// Rewrites the pages `(id, lower, upper)` and drops `deleted`.
    fn change(&mut self, table: &str, pages: &[(u64, i64, i64)], deleted: &[u64]) {
        let (generation, epoch) = (self.generation + 1, (self.generation + 1) * 10);
        let mut delta = multi_page_delta(table, generation, epoch, &[]);
        delta.dirty_pages = pages
            .iter()
            .map(|&(id, lower, upper)| {
                let mut page = page(id, generation, epoch, lower, upper);
                page.schema_digest = delta.schema_digest;
                page
            })
            .collect();
        delta.deleted_page_ids = deleted.iter().map(|&id| page_id(id)).collect();
        delta.next_page_id = NonZeroU64::new(PAGES + 100).unwrap();
        self.checkpoint(delta);
    }

    fn try_open(
        &self,
        work: Option<&CheckpointWorkContext>,
    ) -> Result<Option<RowPageDirMigrator>, RelationalRowPagePublicationError> {
        RowPageDirMigrator::open_or_create(
            &self.directory,
            &self.base,
            work,
            LEAF,
            self.interior_fanout,
        )
    }

    fn open(&self) -> RowPageDirMigrator {
        self.try_open(None).unwrap().unwrap()
    }

    /// Runs one-leaf steps to `Ready` and returns how many it took.
    fn finish(&self) -> usize {
        let mut migrator = self.open();
        let mut steps = 1;
        while migrator.step(&self.base, 1, None, &|| false).unwrap() != RowPageDirMigrateStep::Ready
        {
            steps += 1;
            assert!(steps < 10_000, "migration did not finish");
        }
        steps
    }

    /// Cuts over and requires the chunked directory to list exactly the pages
    /// of the legacy root it replaces.
    fn cut_over_and_compare(mut self, tables: &[&str]) {
        let expected: Vec<_> = tables
            .iter()
            .map(|table| collect_descriptors(&self.base, table))
            .collect();
        let config = RelationalRowPagePublicationConfig::default();
        let prebuilt =
            RowPageDirMigrator::stage_ready_for_publish(&self.directory, self.base.manifest())
                .unwrap()
                .expect("staged directory matches the base");
        let next = self.generation + 1;
        RelationalRowPagePublisher::new(config)
            .with_prebuilt_chunked_base(Some(prebuilt))
            .persist_generation(
                RelationalRowPageGenerationRequest {
                    directory: &self.directory,
                    generation: next,
                    source_commit_epoch: next * 10,
                    base: Some(&self.base),
                    expected_previous_generation: Some(self.generation),
                    overflow_root: None,
                },
                Vec::new(),
            )
            .unwrap();
        self.base =
            RelationalRowPageRootReader::open_generation(&self.directory, next, config).unwrap();
        assert_eq!(self.base.manifest().format_version, 6);
        for (table, expected) in tables.iter().zip(expected) {
            assert_eq!(collect_descriptors(&self.base, table), expected, "{table}");
        }
        self.base.scrub_physical_pages().unwrap();
        fs::remove_dir_all(&self.directory).unwrap();
    }
}

fn cancelled_work() -> CheckpointWorkContext {
    let task = hawdb_core::RuntimeTaskContext::default();
    task.cancellation().cancel();
    CheckpointWorkContext::new(task)
}

#[test]
fn chunked_dir_rebase_covers_page_splits_merges_and_deletions() {
    type Change = (&'static str, Vec<(u64, i64, i64)>, Vec<u64>);
    // Page `id` starts with keys `id * 10 ..= id * 10 + 5`. A partial run
    // stages pages 1..=40, so 40 and 41 sit on either side of the boundary.
    let changes: Vec<Change> = vec![
        ("split", vec![(10, 100, 102), (201, 103, 105)], vec![]),
        ("merge", vec![(10, 100, 115)], vec![11]),
        ("delete-leaf", vec![], vec![9, 10, 11, 12]),
        ("merge-across-boundary", vec![(40, 400, 415)], vec![41]),
        (
            "split-at-boundary",
            vec![(40, 400, 402), (201, 403, 405)],
            vec![],
        ),
        ("new-first-page", vec![(201, 0, 5)], vec![]),
        ("append", vec![(201, 5000, 5005)], vec![]),
        ("delete-staged", vec![], (1..=40).collect()),
        ("delete-tail", vec![], (150..=PAGES).collect()),
    ];
    for (name, pages, deleted) in changes {
        for staged_leaves in [Some(10), None] {
            let mut store = Store::new(&format!("rebase-{name}"), &["alpha"]);
            let mut migrator = store.open();
            match staged_leaves {
                Some(leaves) => {
                    migrator.step(&store.base, leaves, None, &|| false).unwrap();
                }
                None => {
                    while migrator.step(&store.base, 8, None, &|| false).unwrap()
                        != RowPageDirMigrateStep::Ready
                    {}
                }
            }
            drop(migrator);
            store.change("alpha", &pages, &deleted);
            let steps = store.finish();
            // Only what was not staged before is left to step through.
            let remaining = if staged_leaves.is_some() { 42 } else { 1 };
            assert!(
                steps <= remaining,
                "{name} {staged_leaves:?}: {steps} steps"
            );
            store.cut_over_and_compare(&["alpha"]);
        }
    }
}

#[test]
fn chunked_dir_migration_finishes_when_every_step_is_followed_by_a_checkpoint() {
    let mut store = Store::new("rebase-every-step", &["alpha"]);
    // 50 leaves are needed; a restart after each checkpoint never gets there.
    let mut steps = 0;
    loop {
        let mut migrator = store.open();
        if migrator.step(&store.base, 1, None, &|| false).unwrap() == RowPageDirMigrateStep::Ready {
            break;
        }
        drop(migrator);
        steps += 1;
        assert!(steps <= 60, "checkpoints keep sending the migration back");
        let id = (steps * 37) % PAGES + 1;
        store.change("alpha", &[(id, id as i64 * 10, id as i64 * 10 + 5)], &[]);
    }
    store.cut_over_and_compare(&["alpha"]);
}

#[test]
fn chunked_dir_rebase_bounds_unreachable_blocks() {
    let mut store = Store::new("rebase-bound", &["alpha"]);
    // Every rebase rewrites the interiors, a small share of a tree only with
    // the fanout production uses.
    store.interior_fanout = 64;
    store.finish();
    let tree_bytes = store.open().dir_valid_bytes();
    let (mut previous, mut appended, mut compactions, mut peak) = (tree_bytes, 0, 0, 0);
    let (mut largest_rebase, mut cancelled) = (0, 0);
    let blocks = store.directory.join(ROW_DIR_MIGRATE_DIR).join("blocks.dir");
    let next_blocks = blocks.with_file_name("blocks.next");
    for round in 1..=150_u64 {
        let id = (round * 37) % PAGES + 1;
        store.change("alpha", &[(id, id as i64 * 10, id as i64 * 10 + 5)], &[]);
        // A cancelled open of a newer base leaves the staging area as it was,
        // whether or not it would have compacted.
        if let Err(error) = store.try_open(Some(&cancelled_work())) {
            assert!(matches!(
                error,
                RelationalRowPagePublicationError::Stopped(_)
            ));
            assert!(!next_blocks.exists());
            cancelled += 1;
            assert_eq!(fs::metadata(&blocks).unwrap().len(), previous);
        }
        let mut migrator = store.open();
        let opened = migrator.dir_valid_bytes();
        if opened < previous {
            compactions += 1;
            appended += opened;
        }
        migrator.step(&store.base, 1, None, &|| false).unwrap();
        previous = migrator.dir_valid_bytes();
        largest_rebase = largest_rebase.max(previous - opened);
        appended += previous - opened;
        peak = peak.max(previous);
    }
    let bound = 2 * tree_bytes + 64 * 1024 + largest_rebase;
    assert!(
        largest_rebase * 3 < tree_bytes,
        "one changed page rewrote most of the tree"
    );
    assert!(
        compactions >= 1,
        "the run never exceeded the dead-block bound"
    );
    assert_eq!(
        cancelled, 150,
        "every open of a newer base checks for cancellation"
    );
    assert!(peak <= bound, "staged {peak} bytes, bound {bound}");
    assert!(
        appended <= 150 * largest_rebase * 2 + tree_bytes,
        "wrote {appended}"
    );
    assert_eq!(
        fs::metadata(store.directory.join(ROW_DIR_MIGRATE_DIR).join("blocks.dir"))
            .unwrap()
            .len(),
        previous
    );
    store.cut_over_and_compare(&["alpha"]);
}

#[test]
fn chunked_dir_rebase_is_cancellable_and_resumes_without_the_old_base() {
    let mut store = Store::new("rebase-cancel", &["alpha", "beta"]);
    store.finish();
    let staged = store.open().dir_valid_bytes();
    store.change("beta", &[(7, 70, 75)], &[]);
    // The previous generation is reclaimed, as after a restart.
    fs::remove_file(
        store
            .directory
            .join(relational_row_page_manifest_generation_file(1)),
    )
    .unwrap();

    let mut migrator = store.open();
    let work = cancelled_work();
    assert!(matches!(
        migrator.step(&store.base, 1, Some(&work), &|| false),
        Err(RelationalRowPagePublicationError::Stopped(_))
    ));
    assert_eq!(migrator.base_generation(), 1);
    drop(migrator);
    // A stop while rebasing leaves appended blocks the state does not cover.
    let blocks = store.directory.join(ROW_DIR_MIGRATE_DIR).join("blocks.dir");
    let mut tail = fs::OpenOptions::new().append(true).open(&blocks).unwrap();
    std::io::Write::write_all(&mut tail, &[0xa5; 128]).unwrap();
    drop(tail);

    assert_eq!(store.finish(), 1, "staged tables were staged again");
    assert!(store.open().dir_valid_bytes() < staged + staged / 4);
    store.cut_over_and_compare(&["alpha", "beta"]);
}

#[test]
fn chunked_dir_rebase_stages_only_the_table_with_a_corrupt_block_again() {
    let mut store = Store::new("rebase-corrupt", &["alpha", "beta"]);
    store.finish();
    // The first block belongs to the first table.
    let blocks = store.directory.join(ROW_DIR_MIGRATE_DIR).join("blocks.dir");
    let mut bytes = fs::read(&blocks).unwrap();
    bytes[40] ^= 0xff;
    // Rewrite in place: the staging area records the file's identity.
    let mut file = fs::OpenOptions::new().write(true).open(&blocks).unwrap();
    std::io::Write::write_all(&mut file, &bytes).unwrap();
    drop(file);
    store.change("beta", &[(7, 70, 75)], &[]);

    let steps = store.finish();
    assert!((50..=52).contains(&steps), "{steps} steps");
    store.cut_over_and_compare(&["alpha", "beta"]);
}

/// Where a stop can leave the staging area of a finished migration, and the
/// file it must keep beside that area.
const STOPS: [(&str, Option<&[u8]>); 5] = [
    ("before-commit", Some(b"half-written")),
    ("after-commit", Some(b"")),
    ("after-commit-replaced", Some(b"someone else's file")),
    ("set-aside", None),
    ("renamed", None),
];

/// Arranges `stop` and returns the content that must survive it.
fn stop_compaction(store: &Store, stop: &str, kept: Option<&[u8]>) -> Option<Vec<u8>> {
    let staging = store.directory.join(ROW_DIR_MIGRATE_DIR);
    let (blocks, next_blocks) = (staging.join("blocks.dir"), staging.join("blocks.next"));
    let mut kept = kept.map(<[u8]>::to_vec);
    match stop {
        "before-commit" => fs::write(&next_blocks, kept.as_ref().unwrap()).unwrap(),
        // From the commit on, the state names the file not yet renamed.
        "after-commit" => {
            fs::rename(&blocks, &next_blocks).unwrap();
            fs::copy(&next_blocks, &blocks).unwrap();
            kept = Some(fs::read(&blocks).unwrap());
        }
        "after-commit-replaced" => {
            fs::rename(&blocks, &next_blocks).unwrap();
            fs::write(&blocks, kept.as_ref().unwrap()).unwrap();
        }
        "set-aside" => fs::rename(&blocks, &next_blocks).unwrap(),
        "renamed" => {}
        _ => unreachable!(),
    }
    kept
}

fn orphans(store: &Store) -> Vec<Vec<u8>> {
    fs::read_dir(&store.directory)
        .unwrap()
        .map(|entry| entry.unwrap().path())
        .filter(|path| path.to_string_lossy().contains("-orphan-"))
        .map(|path| fs::read(path).unwrap())
        .collect()
}

fn reopen_twice_and_compare(mut store: Store) {
    drop(store.open());
    drop(store.open());
    store.finish();
    store.change("alpha", &[(7, 70, 75)], &[]);
    store.finish();
    store.cut_over_and_compare(&["alpha"]);
}

#[test]
fn chunked_dir_compaction_resumes_after_a_stop_at_every_step() {
    for (stop, kept) in STOPS {
        let store = Store::new(&format!("compaction-{stop}"), &["alpha"]);
        store.finish();
        let kept = stop_compaction(&store, stop, kept);
        drop(store.open());
        assert_eq!(store.finish(), 1, "{stop} lost staged work");
        assert_eq!(orphans(&store), Vec::from_iter(kept), "{stop}");
        reopen_twice_and_compare(store);
    }
}

#[test]
fn chunked_dir_discard_settles_a_stopped_compaction_and_resumes() {
    for (stop, kept) in STOPS {
        let store = Store::new(&format!("discard-{stop}"), &["alpha"]);
        store.finish();
        let kept = stop_compaction(&store, stop, kept);
        RowPageDirMigrator::discard(&store.directory).expect(stop);
        assert!(
            !store.directory.join(ROW_DIR_MIGRATE_DIR).exists(),
            "{stop}"
        );
        assert_eq!(orphans(&store), Vec::from_iter(kept), "{stop}");
        reopen_twice_and_compare(store);
    }
    // A discard stopped after each of its own removals.
    for removed in [&["blocks.dir"][..], &["blocks.dir", "state.bin"][..]] {
        let store = Store::new(&format!("discard-removed-{}", removed.len()), &["alpha"]);
        store.finish();
        for name in removed {
            fs::remove_file(store.directory.join(ROW_DIR_MIGRATE_DIR).join(name)).unwrap();
        }
        reopen_twice_and_compare(store);
    }
}

#[test]
fn chunked_dir_rebase_never_reuses_blocks_of_a_recreated_table() {
    let mut store = Store::new("rebase-recreated", &["alpha"]);
    store.finish();
    let staged = store.open().dir_valid_bytes();
    // Dropped and created again with the same keys and row counts. Page ids
    // continue the allocator, and here even that difference is removed.
    let (generation, epoch) = (2, 20);
    let ids: Vec<u64> = (1..=PAGES).collect();
    let mut delta = multi_page_delta("alpha", generation, epoch, &ids);
    delta.replaces_base = true;
    delta.next_page_id = NonZeroU64::new(2 * PAGES + 1).unwrap();
    for page in &mut delta.dirty_pages {
        page.page_id = page_id(page.page_id.get() + PAGES);
    }
    store.checkpoint(delta);
    let mut migrator = store.open();
    let before = migrator.dir_valid_bytes();
    assert_eq!(
        migrator.step(&store.base, 1_000, None, &|| false).unwrap(),
        RowPageDirMigrateStep::Ready
    );
    assert!(
        migrator.dir_valid_bytes() - before >= staged,
        "blocks of the dropped table were reused"
    );
    drop(migrator);
    store.cut_over_and_compare(&["alpha"]);
}
