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

//! Row-page cache behavior of admitted foreground point reads (#3217).

use super::*;
use crate::background::{CheckpointDecodeContext, CheckpointWorkContext};
use hawdb_core::{
    RuntimeCancellationToken, RuntimeIoWaveController, RuntimeIoWaveError, RuntimeIoWavePermit,
};
use hawdb_qos::{IoConcurrencyBudget, RuntimeGovernor, RuntimeGovernorConfig, RuntimeWorkRequest};
use std::sync::atomic::AtomicUsize;

const CEILING: u64 = 16 * 1024 * 1024;
const ROOMY: u64 = 8 * 1024 * 1024;
/// The one directory block of a one-page table.
const DIRECTORY_ENTRIES: usize = 1;

/// One page with a few hundred KiB of columns that the reads do not request,
/// so the page's own memory dominates what a read retains.
struct Wide {
    directory: PathBuf,
    cache: Arc<SegmentCache>,
    reader: RelationalRowPageDemandReader,
}

impl Wide {
    fn new(label: &str, capacity: u64) -> Self {
        let directory = unique_test_dir(label);
        let overflow_config = RelationalOverflowPublicationConfig::default();
        RelationalOverflowPublisher::new(overflow_config)
            .publish(&directory, 1, 10, None, Vec::new())
            .unwrap();
        let overflow = Arc::new(
            RelationalOverflowRootReader::open_latest(&directory, overflow_config)
                .unwrap()
                .unwrap(),
        );
        let mut config = RelationalRowPagePublicationConfig::default();
        config.page_limits.max_inline_value_bytes = NonZeroUsize::new(256 * 1024).unwrap();
        let page = ImmutableRelationalRowPage {
            generation: 1,
            source_commit_epoch: 10,
            page_id: RelationalRowPageId::new(NonZeroU64::MIN),
            schema_digest: schema_digest(),
            column_count: 4,
            rows: vec![RelationalRowPageEntry {
                primary_key: key(1),
                row: RelationalRow::new(vec![
                    RelationalValue::BigInt(1),
                    RelationalValue::Text("v".repeat(128 * 1024)),
                    RelationalValue::Bytea(vec![7; 128 * 1024]),
                    RelationalValue::Text("small".into()),
                ]),
            }],
        };
        RelationalRowPagePublisher::new(config)
            .with_chunked_directory(true)
            .publish(&directory, 1, 10, None, vec![table_delta(vec![page])])
            .unwrap();
        let root = Arc::new(
            RelationalRowPageRootReader::open_latest(&directory, config)
                .unwrap()
                .unwrap(),
        );
        let cache = Arc::new(SegmentCache::new(capacity));
        let reader =
            RelationalRowPageDemandReader::new(root, overflow, Arc::clone(&cache), StoreId(903))
                .unwrap();
        Self {
            directory,
            cache,
            reader,
        }
    }

    fn entries(&self) -> usize {
        self.cache.snapshot().entry_count
    }

    fn remove(self) {
        let directory = self.directory.clone();
        drop(self);
        fs::remove_dir_all(directory).unwrap();
    }
}

/// Counts I/O waves and cancels the task when wave `cancel_at` is acquired.
#[derive(Debug)]
struct Waves {
    acquired: AtomicUsize,
    cancel_at: usize,
    cancellation: RuntimeCancellationToken,
}

impl RuntimeIoWaveController for Waves {
    fn try_acquire(
        &self,
        slots: NonZeroUsize,
        task: &RuntimeTaskContext,
    ) -> Result<Option<Box<dyn RuntimeIoWavePermit>>, RuntimeIoWaveError> {
        self.acquire(slots, task).map(Some)
    }

    fn acquire(
        &self,
        _slots: NonZeroUsize,
        _task: &RuntimeTaskContext,
    ) -> Result<Box<dyn RuntimeIoWavePermit>, RuntimeIoWaveError> {
        if self.acquired.fetch_add(1, Ordering::SeqCst) + 1 == self.cancel_at {
            self.cancellation.cancel();
        }
        Ok(Box::new(()))
    }
}

struct Outcome {
    result: Result<(bool, RelationalRowPageDemandReadReport), String>,
    waves: usize,
}

/// Runs one admitted point read of the small column under its own permit, and
/// checks that nothing stays charged to it afterwards.
fn read_with(
    fixture: &Wide,
    ceiling: u64,
    cache_use: ReadCacheUse,
    limits: RelationalRowPageDemandReadLimits,
    cancel_at: usize,
) -> Outcome {
    let governor = RuntimeGovernor::detect(
        RuntimeGovernorConfig {
            memory_budget_bytes: Some(ceiling),
            ..RuntimeGovernorConfig::shared_host()
        },
        IoConcurrencyBudget::new(2, 1),
    );
    governor.pin_resources();
    let permit = governor
        .try_admit(RuntimeWorkRequest::background_maintenance(ceiling).with_io_wave_slots(1))
        .unwrap();
    let cancellation = RuntimeCancellationToken::new();
    let waves = Arc::new(Waves {
        acquired: AtomicUsize::new(0),
        cancel_at,
        cancellation: cancellation.clone(),
    });
    let task = permit
        .bind_task_context(RuntimeTaskContext::new(cancellation, None))
        .with_io_wave_controller(waves.clone());
    let work = CheckpointWorkContext::new(task);
    let mut budget = RelationalHydrationBudget::default();
    let result = work
        .classify(|scoped| {
            let allocations = CheckpointDecodeContext {
                work: scoped.clone(),
                memory: Default::default(),
            };
            let (row, report) =
                fixture
                    .reader
                    .point_projected_with_hydration_mode(ProjectedPointReadRequest {
                        table: "documents",
                        primary_key: &key(1),
                        requested_fields: &[3],
                        limits,
                        hydration: &mut budget,
                        task: scoped.task_context(),
                        hydration_fields: None,
                        allocations: Some(&allocations),
                        cache_use,
                    })?;
            Ok::<_, RelationalRowPageDemandReadError>((row.is_some(), report))
        })
        .map_err(|error| format!("{error:?}"));
    assert!(!fixture.reader.is_poisoned() || result.is_err());
    drop(work);
    // A fresh context on the same permit: the cancelled one refuses to answer.
    assert!(
        matches!(permit.bind_task_context(RuntimeTaskContext::default()).reserve_working_memory(ceiling),
        Err(hawdb_core::RuntimeMemoryError::ReservationExceeded { available_bytes, .. })
            if available_bytes == ceiling),
        "a finished read still holds query memory"
    );
    drop(permit);
    assert_eq!(governor.snapshot().admitted_memory_bytes, 0);
    Outcome {
        result,
        waves: waves.acquired.load(Ordering::SeqCst),
    }
}

fn serving(fixture: &Wide, ceiling: u64) -> Outcome {
    read_with(
        fixture,
        ceiling,
        ReadCacheUse::Serving,
        RelationalRowPageDemandReadLimits::default(),
        0,
    )
}

#[test]
fn a_miss_publishes_the_verified_page_and_a_hit_takes_no_io_or_page_memory() {
    let fixture = Wide::new("admitted-page-hit", ROOMY);
    // Too small to hold the page privately.
    let small = 64 * 1024;
    assert!(serving(&fixture, small).result.is_err());
    assert_eq!(fixture.entries(), DIRECTORY_ENTRIES);

    let miss = serving(&fixture, CEILING);
    let (found, report) = miss.result.unwrap();
    assert!(found);
    assert_eq!((report.cache_hits, report.cache_misses), (0, 1));
    assert_eq!(report.file_pages_read, 1);
    assert!(miss.waves > 0);
    assert_eq!(fixture.entries(), DIRECTORY_ENTRIES + 1);

    let hit = serving(&fixture, small);
    let (found, report) = hit.result.unwrap();
    assert!(found);
    assert_eq!((report.cache_hits, report.cache_misses), (1, 0));
    assert_eq!((report.pages_read, report.file_pages_read), (1, 0));
    assert!(report.bytes_read > 256 * 1024);
    assert_eq!(hit.waves, 0);
    fixture.remove();
}

#[test]
fn a_hit_still_honours_limits_and_cancellation() {
    let fixture = Wide::new("admitted-page-hit-limits", ROOMY);
    serving(&fixture, CEILING).result.unwrap();

    let limits = RelationalRowPageDemandReadLimits {
        max_bytes: NonZeroUsize::new(1024).unwrap(),
        ..Default::default()
    };
    let error = read_with(&fixture, CEILING, ReadCacheUse::Serving, limits, 0)
        .result
        .unwrap_err();
    assert!(error.contains("exceeding byte limit"), "{error}");

    let cancelled = RuntimeCancellationToken::new();
    cancelled.cancel();
    let mut budget = RelationalHydrationBudget::default();
    let task = RuntimeTaskContext::new(cancelled, None);
    let work = CheckpointWorkContext::new(task.clone());
    let allocations = CheckpointDecodeContext {
        work,
        memory: Default::default(),
    };
    assert!(matches!(
        fixture
            .reader
            .point_projected_with_hydration_mode(ProjectedPointReadRequest {
                table: "documents",
                primary_key: &key(1),
                requested_fields: &[3],
                limits: RelationalRowPageDemandReadLimits::default(),
                hydration: &mut budget,
                task: &task,
                hydration_fields: None,
                allocations: Some(&allocations),
                cache_use: ReadCacheUse::Serving,
            }),
        Err(RelationalRowPageDemandReadError::Stopped(_))
    ));
    fixture.remove();
}

#[test]
fn a_page_the_cache_cannot_hold_stays_with_the_query() {
    let fixture = Wide::new("admitted-page-rejected", 4096);
    for _ in 0..2 {
        let (found, report) = serving(&fixture, CEILING).result.unwrap();
        assert!(found);
        assert_eq!((report.cache_hits, report.cache_misses), (0, 1));
        assert_eq!(report.cache_admission_rejections, 1);
        assert_eq!(report.file_pages_read, 1);
        assert_eq!(fixture.entries(), DIRECTORY_ENTRIES);
    }
    fixture.remove();
}

#[test]
fn cancelling_at_any_io_wave_of_a_miss_publishes_nothing() {
    let fixture = Wide::new("admitted-page-cancel", ROOMY);
    // A private read counts the waves one miss takes and leaves no entry.
    let waves = read_with(
        &fixture,
        CEILING,
        ReadCacheUse::Private,
        RelationalRowPageDemandReadLimits::default(),
        0,
    )
    .waves;
    assert!(waves > 2, "the page should be read in several waves");
    for cancel_at in 1..=waves {
        let outcome = read_with(
            &fixture,
            CEILING,
            ReadCacheUse::Serving,
            RelationalRowPageDemandReadLimits::default(),
            cancel_at,
        );
        assert!(outcome.result.is_err(), "wave {cancel_at}");
        assert_eq!(fixture.entries(), DIRECTORY_ENTRIES, "wave {cancel_at}");
    }
    fixture.remove();
}

#[test]
fn a_private_read_neither_uses_nor_changes_the_cache() {
    let fixture = Wide::new("admitted-page-private", ROOMY);
    let private = || {
        read_with(
            &fixture,
            CEILING,
            ReadCacheUse::Private,
            RelationalRowPageDemandReadLimits::default(),
            0,
        )
        .result
        .unwrap()
        .1
    };
    assert_eq!(private().file_pages_read, 1);
    assert_eq!(fixture.entries(), 0);
    serving(&fixture, CEILING).result.unwrap();
    let before = fixture.cache.snapshot();
    let report = private();
    assert_eq!((report.cache_hits, report.file_pages_read), (0, 1));
    assert_eq!(fixture.cache.snapshot(), before);
    fixture.remove();
}

#[test]
fn a_damaged_page_is_never_published() {
    let fixture = Wide::new("admitted-page-damaged", ROOMY);
    let artifact = fixture.directory.join(relational_row_page_artifact_file(1));
    let length = fs::metadata(&artifact).unwrap().len();
    flip_byte(&artifact, length - 1);
    let error = serving(&fixture, CEILING).result.unwrap_err();
    assert!(error.contains("Corrupt"), "{error}");
    assert_eq!(fixture.entries(), DIRECTORY_ENTRIES);
    fixture.remove();
}
