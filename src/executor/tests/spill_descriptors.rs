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

//! Real `ProjectFileDescriptors` spill admission and reservation-transfer
//! integration tests exercising `hawdb_storage::file_descriptors::FileOpenContext`
//! through `hawdb_storage_contracts::spill_io::SpillIoBackend` and
//! `hawdb_executor::kernel::SpillBudgetTracker`.

use hawdb_core::error::FileDescriptorError;
use hawdb_core::{HawDBError, Value};
use hawdb_executor::binding::Binding;
use hawdb_executor::kernel::SpillBudgetTracker;
use hawdb_executor::{ExecutionMemoryConfig, QueryMemoryLedger};
use hawdb_storage::file_descriptors::ProjectFileDescriptors;
use std::collections::BTreeMap;
use std::io::{Read, Write};
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;

static TEST_SPILL_DIR_COUNTER: AtomicU64 = AtomicU64::new(0);

fn test_spill_memory(label: &str) -> ExecutionMemoryConfig {
    let unique = TEST_SPILL_DIR_COUNTER.fetch_add(1, Ordering::Relaxed);
    let spill_directory = std::env::temp_dir().join(format!(
        "hawdb-root-spill-fd-test-{}-{}-{}",
        label,
        std::process::id(),
        unique
    ));
    let _ = std::fs::remove_dir_all(&spill_directory);
    ExecutionMemoryConfig {
        spill_directory,
        ..ExecutionMemoryConfig::default()
    }
}

fn empty_binding() -> Binding {
    Binding {
        values: BTreeMap::<String, Value>::new(),
        nodes: BTreeMap::new().into(),
        relationships: BTreeMap::new().into(),
    }
}

fn single_spill_file_in(dir: &std::path::Path) -> PathBuf {
    let files: Vec<PathBuf> = std::fs::read_dir(dir)
        .unwrap()
        .filter_map(|entry| {
            let entry = entry.ok()?;
            let path = entry.path();
            (path.extension().and_then(|ext| ext.to_str()) == Some("spill")).then_some(path)
        })
        .collect();
    assert_eq!(
        files.len(),
        1,
        "expected exactly one active spill file in {}, found {:?}",
        dir.display(),
        files
    );
    files.into_iter().next().unwrap()
}

#[test]
fn external_spill_descriptor_exhaustion_preserves_runs_and_retries_on_workers() {
    let memory = test_spill_memory("project-descriptors");
    let project_path = memory.spill_directory.with_extension("project");
    let _ = std::fs::remove_dir_all(&project_path);
    let project =
        ProjectFileDescriptors::acquire_with_capacity_limit(&project_path, 4, true).unwrap();
    assert!(!memory.spill_directory.starts_with(project.root()));
    let ledger = QueryMemoryLedger::new(memory.query_memory_bytes)
        .with_file_descriptors(Some(project.spill_io_context()));
    let full = project.reserve(4).unwrap();
    let tracker = SpillBudgetTracker::with_ledger("Test", &memory, &ledger);
    assert!(
        !memory.spill_directory.exists(),
        "queries that do not spill perform no spill IO"
    );
    assert!(matches!(
        tracker.create_run("initial"),
        Err(HawDBError::FileDescriptors(
            FileDescriptorError::BudgetExceeded {
                requested: 1,
                available: 0,
                limit: 4,
            }
        ))
    ));
    assert_eq!(tracker.run_count(), 0);
    assert_eq!(tracker.used_bytes(), 0);
    assert_eq!(project.metrics().open, 0);
    drop(full);

    let (run, mut writer) = tracker.create_run("retry").unwrap();
    let run = Arc::new(run);
    let path = single_spill_file_in(&memory.spill_directory);
    let full = project.reserve(3).unwrap();
    assert!(matches!(
        tracker.create_run("exhausted"),
        Err(HawDBError::FileDescriptors(_))
    ));
    assert_eq!(tracker.run_count(), 1);
    assert_eq!(project.metrics().open, 1);
    drop(full);
    writer.write(42, &empty_binding(), &tracker).unwrap();
    writer.finish().unwrap();
    assert_eq!(project.metrics().open, 0);

    // The worker does not inherit thread-local reservations or path-based
    // project lookup: the external run retains its originating SpillIoContext.
    let worker_run = Arc::clone(&run);
    let mut reader = std::thread::spawn(move || worker_run.reader().unwrap())
        .join()
        .unwrap();
    assert_eq!(project.metrics().open, 1);
    let full = project.reserve(3).unwrap();
    assert!(matches!(run.reader(), Err(HawDBError::FileDescriptors(_))));
    assert_eq!(reader.read(1024).unwrap().unwrap().0, 42);
    drop(full);
    let another_reader = run.reader().unwrap();
    assert_eq!(project.metrics().open, 2);
    drop(run);
    assert!(
        path.exists(),
        "readers pin the run until their handles close"
    );
    drop(reader);
    drop(another_reader);
    assert!(!path.exists());
    assert_eq!(memory.spill_pool_snapshot().unwrap().active_runs, 0);
    assert_eq!(project.metrics().open, 0);
    assert_eq!(project.metrics().reserved, 0);
    assert!(project.metrics().high_water <= 4);
    std::fs::remove_dir_all(&memory.spill_directory).unwrap();
    std::fs::remove_dir(&project_path).unwrap();
}

#[test]
fn shared_spill_directory_charges_each_queries_project() {
    let memory = test_spill_memory("shared-project-descriptors");
    let first_path = memory.spill_directory.with_extension("first-project");
    let second_path = memory.spill_directory.with_extension("second-project");
    let _ = std::fs::remove_dir_all(&first_path);
    let _ = std::fs::remove_dir_all(&second_path);
    let first = ProjectFileDescriptors::acquire_with_capacity_limit(&first_path, 4, true).unwrap();
    let second =
        ProjectFileDescriptors::acquire_with_capacity_limit(&second_path, 4, true).unwrap();
    let first_ledger = QueryMemoryLedger::new(memory.query_memory_bytes)
        .with_file_descriptors(Some(first.spill_io_context()));
    let second_ledger = QueryMemoryLedger::new(memory.query_memory_bytes)
        .with_file_descriptors(Some(second.spill_io_context()));
    let first_tracker = SpillBudgetTracker::with_ledger("First", &memory, &first_ledger);
    let second_tracker = SpillBudgetTracker::with_ledger("Second", &memory, &second_ledger);
    let (first_run, writer) = first_tracker.create_run("first").unwrap();
    writer.finish().unwrap();
    let full_first = first.reserve(4).unwrap();
    let (second_run, writer) = second_tracker.create_run("second").unwrap();
    assert_eq!(first.metrics().open, 0);
    assert_eq!(first.metrics().reserved, 4);
    assert_eq!(second.metrics().open, 1);
    assert!(matches!(
        first_run.reader(),
        Err(HawDBError::FileDescriptors(_))
    ));
    writer.finish().unwrap();
    drop(second_run);
    drop(full_first);
    drop(first_run);
    assert_eq!(first.metrics().open, 0);
    assert_eq!(second.metrics().open, 0);
    assert_eq!(memory.spill_pool_snapshot().unwrap().active_runs, 0);
    std::fs::remove_dir_all(&memory.spill_directory).unwrap();
    std::fs::remove_dir(&first_path).unwrap();
    std::fs::remove_dir(&second_path).unwrap();
}

#[test]
fn project_spill_io_reserve_descriptors_transfers_inventory_and_boxed_handle_lifetime() {
    let memory = test_spill_memory("reserve-transfer");
    let project_path = memory.spill_directory.with_extension("project");
    let _ = std::fs::remove_dir_all(&project_path);
    let project =
        ProjectFileDescriptors::acquire_with_capacity_limit(&project_path, 4, true).unwrap();
    let base_io = project.spill_io_context();
    base_io.create_dir_all(&memory.spill_directory).unwrap();

    // Reserve 2 descriptors through the production SpillIoBackend adapter, then
    // exhaust the remaining 2 descriptors externally so only the transferred
    // reservation inventory can satisfy subsequent opens.
    let (reservation, reserved_io) = base_io.reserve_descriptors(2).unwrap();
    assert_eq!(project.metrics().reserved, 2);
    let external_fill = project.reserve(2).unwrap();
    assert_eq!(project.metrics().reserved, 4);

    let file_path = memory.spill_directory.join("reserved-transfer.spill");
    // Base context without the reservation inventory is rejected at capacity.
    assert!(base_io.open_create_new_write(&file_path).is_err());

    // Reserved context draws from the transferred inventory and keeps the slot
    // charged across the boxed `Write` handle's lifetime.
    let mut writer = reserved_io.open_create_new_write(&file_path).unwrap();
    assert_eq!(project.metrics().open, 1);
    assert_eq!(project.metrics().reserved, 3);
    writer.write_all(b"hawdb-spill").unwrap();
    writer.flush().unwrap();
    drop(writer);
    assert_eq!(project.metrics().open, 0);
    assert_eq!(project.metrics().reserved, 4);

    // The same transferred context works across a worker thread while the
    // reservation remains alive, and boxed `Read` drop returns the slot.
    let reader_io = reserved_io.clone();
    let reader_path = file_path.clone();
    let mut reader = std::thread::spawn(move || reader_io.open_read(&reader_path).unwrap())
        .join()
        .unwrap();
    assert_eq!(project.metrics().open, 1);
    assert_eq!(project.metrics().reserved, 3);
    let mut payload = Vec::new();
    reader.read_to_end(&mut payload).unwrap();
    assert_eq!(payload, b"hawdb-spill");
    drop(reader);
    assert_eq!(project.metrics().open, 0);
    assert_eq!(project.metrics().reserved, 4);

    drop(reservation);
    assert_eq!(project.metrics().reserved, 2);
    drop(external_fill);
    assert_eq!(project.metrics().reserved, 0);
    assert_eq!(project.metrics().open, 0);
    assert!(project.metrics().high_water <= 4);

    base_io.remove_file(&file_path).unwrap();
    std::fs::remove_dir_all(&memory.spill_directory).unwrap();
    std::fs::remove_dir(&project_path).unwrap();
}
