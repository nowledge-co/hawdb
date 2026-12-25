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

use super::*;
use crate::binding::Binding;
use crate::kernel::SpillBudgetTracker;
use crate::{ExecutionMemoryConfig, QueryMemoryLedger};
use hawdb_core::{HawDBError, RuntimeCancellationToken, Value};
use std::num::NonZeroU64;
use std::panic::{catch_unwind, AssertUnwindSafe};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Mutex;

struct Fixture {
    memory: ExecutionMemoryConfig,
    ledger: QueryMemoryLedger,
}

impl Fixture {
    fn new() -> Self {
        static NEXT: AtomicU64 = AtomicU64::new(0);
        let directory = loop {
            let path = std::env::temp_dir().join(format!(
                "hawdb-compaction-oracle-{}-{}",
                std::process::id(),
                NEXT.fetch_add(1, Ordering::Relaxed)
            ));
            match std::fs::create_dir(&path) {
                Ok(()) => break path,
                Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => continue,
                Err(error) => panic!("create compaction fixture: {error}"),
            }
        };
        let memory = ExecutionMemoryConfig {
            spill_directory: directory,
            min_spill_free_bytes: NonZeroU64::MIN,
            ..ExecutionMemoryConfig::default()
        };
        Self {
            ledger: QueryMemoryLedger::new(memory.query_memory_bytes),
            memory,
        }
    }

    fn budget(&self) -> SpillBudgetTracker {
        SpillBudgetTracker::with_ledger("CompactionOracle", &self.memory, &self.ledger)
    }

    fn assert_released(&self) {
        assert_eq!(self.ledger.snapshot().used_bytes, 0);
        let pool = self.memory.spill_pool_snapshot().unwrap();
        assert_eq!(pool.active_runs, 0);
        assert_eq!(pool.active_bytes, 0);
        assert_eq!(pool.pending_write_bytes, 0);
        assert_eq!(
            std::fs::read_dir(&self.memory.spill_directory)
                .unwrap()
                .count(),
            0
        );
    }
}

impl Drop for Fixture {
    fn drop(&mut self) {
        // Do not hide leaked files with recursive fixture cleanup.
        std::fs::remove_dir(&self.memory.spill_directory).unwrap();
    }
}

fn write_run(values: &[u64], budget: &mut SpillBudgetTracker) -> Result<SpillRun> {
    let (run, mut writer) = budget.create_run("compaction-oracle")?;
    for &value in values {
        writer.write(
            value,
            &Binding::scalar("value", Value::Int(value as i64)),
            budget,
        )?;
    }
    writer.finish()?;
    Ok(run)
}

fn read_run(run: &SpillRun) -> Result<Vec<u64>> {
    let mut reader = run.reader()?;
    let mut values = Vec::new();
    while let Some((ordinal, binding)) = reader.read(1024)? {
        assert_eq!(
            binding,
            Binding::scalar("value", Value::Int(ordinal as i64))
        );
        values.push(ordinal);
    }
    Ok(values)
}

type Pair = (Vec<u64>, Vec<u64>);

fn reference(mut runs: Vec<Vec<u64>>, final_count: usize) -> (Vec<Vec<u64>>, Vec<Pair>) {
    let mut pairs = Vec::new();
    while runs.len() > final_count {
        runs = runs
            .chunks(2)
            .map(|chunk| {
                if chunk.len() == 2 {
                    pairs.push((chunk[0].clone(), chunk[1].clone()));
                }
                chunk.concat()
            })
            .collect();
    }
    (runs, pairs)
}

#[derive(Clone, Copy)]
enum Exit {
    Complete,
    Error(usize),
    Panic(usize),
    RunBudget(usize),
    ByteBudget,
    Cancel,
}

/// Runs one compaction case at a given worker limit. The merge closure below
/// must satisfy `Fn + Sync` regardless of `worker_limit`, so bookkeeping
/// (`observed`, injection matching) uses thread-safe primitives even for a
/// forced-serial (`worker_limit = NonZeroUsize::MIN`) run, where exactly one
/// worker ever calls it and the extra synchronization is a no-op in practice.
///
/// Call-order-exact assertions (`observed.len() == at + 1`) only hold when
/// `worker_limit` forces serial execution: with more than one worker, a
/// pair claimed after the injected failure can still finish concurrently
/// before the failure propagates, so those checks are skipped and replaced
/// with the weaker (but still meaningful under concurrency) "the injected
/// pair was in fact observed" check.
fn check_case(values: Vec<Vec<u64>>, final_count: usize, worker_limit: NonZeroUsize, exit: Exit) {
    let serial = worker_limit == NonZeroUsize::MIN;
    let fixture = Fixture::new();
    let mut budget = fixture.budget();
    let runs = values
        .iter()
        .map(|values| write_run(values, &mut budget).unwrap())
        .collect();
    let seeded_runs = budget.run_count();
    let (expected, expected_pairs) = reference(values, final_count);
    if let Exit::RunBudget(allowed) = exit {
        budget.max_runs = seeded_runs + allowed;
    }
    if matches!(exit, Exit::ByteBudget) {
        budget.max_bytes = budget.used_bytes();
    }
    let token = RuntimeCancellationToken::new();
    let context = RuntimeTaskContext::without_deadline(token.clone());
    let observed = Mutex::new(Vec::new());
    let blocking = fixture.ledger.account(
        crate::QueryMemoryClass::BlockingState,
        "compaction oracle",
        fixture.memory.blocking_operator_bytes,
    );
    let outcome = catch_unwind(AssertUnwindSafe(|| {
        compact_runs_with_memory(
            runs,
            NonZeroUsize::new(final_count).unwrap(),
            CompactionMemory {
                blocking: &blocking,
                spill: &budget,
                worker_limit,
            },
            Some(&context),
            |left, right, child, budget| {
                let _lease = child.reserve(child.budget_bytes().get())?;
                runtime_checkpoint(Some(&context))?;
                let pair = (read_run(left)?, read_run(right)?);
                let injected_at = match exit {
                    Exit::Error(at) | Exit::Panic(at) if pair == expected_pairs[at] => Some(at),
                    _ => None,
                };
                observed
                    .lock()
                    .expect("compaction oracle observed lock should not be poisoned")
                    .push(pair.clone());
                let (output, mut writer) = budget.create_run("compaction-oracle-merge")?;
                for value in pair.0.into_iter().chain(pair.1) {
                    writer.write(
                        value,
                        &Binding::scalar("value", Value::Int(value as i64)),
                        budget,
                    )?;
                    if injected_at.is_some() {
                        match exit {
                            Exit::Error(_) => {
                                return Err(HawDBError::Execution("injected merge failure".into()))
                            }
                            Exit::Panic(_) => panic!("injected merge panic"),
                            _ => unreachable!("injected_at only set for Error/Panic"),
                        }
                    }
                }
                writer.finish()?;
                if matches!(exit, Exit::Cancel) {
                    token.cancel();
                }
                Ok(output)
            },
        )
    }));
    let observed = observed
        .into_inner()
        .expect("compaction oracle observed lock should not be poisoned");
    match exit {
        Exit::Complete => {
            let runs = outcome.unwrap().unwrap();
            assert_eq!(
                runs.iter()
                    .map(|run| read_run(run).unwrap())
                    .collect::<Vec<_>>(),
                expected
            );
            // Concurrent dispatch preserves the *set* of merges a level
            // performs (the pairing itself is still formed up front,
            // sequentially); only the order in which they complete and get
            // recorded here is no longer guaranteed to match `expected_pairs`.
            let mut observed_sorted = observed.clone();
            observed_sorted.sort();
            let mut expected_sorted = expected_pairs.clone();
            expected_sorted.sort();
            assert_eq!(observed_sorted, expected_sorted);
            if serial {
                assert_eq!(observed, expected_pairs);
            }
            assert_eq!(budget.run_count(), seeded_runs + observed.len());
            assert_eq!(
                fixture.memory.spill_pool_snapshot().unwrap().active_runs,
                runs.len()
            );
            drop(runs);
        }
        Exit::Panic(at) => {
            let payload = outcome.err().expect("merge must unwind");
            assert_eq!(
                payload.downcast_ref::<&str>(),
                Some(&"injected merge panic")
            );
            // Dispatched siblings may finish, but later waves never start
            // after failure. The injected pair must have been attempted.
            assert!(observed.contains(&expected_pairs[at]));
        }
        _ => {
            let error = outcome
                .unwrap()
                .err()
                .expect("compaction must fail closed")
                .to_string();
            let expected_error = match exit {
                Exit::Error(at) => {
                    assert!(observed.contains(&expected_pairs[at]));
                    "injected merge failure"
                }
                Exit::RunBudget(allowed) => {
                    // #730's CAS-based admission is a hard upper bound
                    // regardless of how many pairs race to create a run
                    // concurrently; it is not a promise that exactly
                    // `allowed` extra runs get created before every other
                    // in-flight pair also observes the cap and fails.
                    assert!(budget.run_count() <= seeded_runs + allowed);
                    "max_spill_runs"
                }
                Exit::ByteBudget => "max_spill_bytes",
                Exit::Cancel => "cancel",
                _ => unreachable!(),
            };
            assert!(
                error.contains(expected_error),
                "unexpected failure: {error}"
            );
        }
    }
    fixture.assert_released();
}

fn values(count: usize, seed: u64) -> Vec<Vec<u64>> {
    (0..count)
        .map(|index| vec![seed + index as u64, index as u64 % 3])
        .collect()
}

/// A handful of workers, deliberately larger than any test's level width, so
/// every pair in a level is dispatched concurrently rather than degenerating
/// back to sequential admission.
fn concurrent_worker_limit() -> NonZeroUsize {
    NonZeroUsize::new(8).unwrap()
}

fn copy_pair(left: &SpillRun, right: &SpillRun, budget: &SpillBudgetTracker) -> Result<SpillRun> {
    let (output, mut writer) = budget.create_run("accounted-merge")?;
    for input in [left, right] {
        writer.note_merge_record_bytes(input.merge_record_bytes());
        for value in read_run(input)? {
            writer.write(
                value,
                &Binding::scalar("value", Value::Int(value as i64)),
                budget,
            )?;
        }
    }
    writer.finish()?;
    Ok(output)
}

#[test]
fn independent_merge_allowances_admit_real_concurrency_and_preserve_large_items() {
    use crate::concurrent::SharedExecutorPool;
    use std::sync::Condvar;
    use std::time::Duration;

    let worker_limit = NonZeroUsize::new(2).unwrap();
    // Use a dedicated pool with its own occupancy accounting so parallel tests
    // in the same binary cannot saturate the shared pool and force serial
    // fallback while this barrier asserts two admitted merges overlap.
    let dedicated_pool = SharedExecutorPool::new(worker_limit).ok();

    for tight in [false, true] {
        let fixture = Fixture::new();
        let mut budget = fixture.budget();
        let runs: Vec<_> = (0..4)
            .map(|i| write_run(&[i], &mut budget).unwrap())
            .collect();
        let pair_bytes = runs[0].merge_record_bytes() * 2;
        let parent_bytes = if tight {
            pair_bytes + 1
        } else {
            pair_bytes * 2 + 1
        };
        let blocking = fixture.ledger.account(
            crate::QueryMemoryClass::BlockingState,
            "concurrent merges",
            NonZeroUsize::new(parent_bytes).unwrap(),
        );
        // Models DISTINCT's schema state, retained throughout compaction.
        let retained = blocking.reserve(1).unwrap();
        let can_overlap = !tight
            && dedicated_pool
                .as_ref()
                .is_some_and(|pool| pool.worker_count() >= 2);
        let arrivals = Mutex::new(0usize);
        let ready = Condvar::new();
        let outputs = compact_runs_with_memory_on_pool(
            runs,
            NonZeroUsize::new(2).unwrap(),
            CompactionMemory {
                blocking: &blocking,
                spill: &budget,
                worker_limit,
            },
            None,
            dedicated_pool.as_ref(),
            |left, right, child, spill| {
                assert_eq!(child.budget_bytes().get(), pair_bytes);
                // A complete merge fits even when its records exceed a naive
                // parent_budget / worker_count / fan_in item allowance.
                let _lease = child.reserve(pair_bytes)?;
                assert!(child.reserve(1).is_err());
                assert!(blocking.peak_bytes() <= parent_bytes);
                let mut count = arrivals.lock().unwrap();
                *count += 1;
                ready.notify_all();
                if can_overlap {
                    let (count, timeout) = ready
                        .wait_timeout_while(count, Duration::from_secs(10), |count| *count < 2)
                        .unwrap();
                    assert!(!timeout.timed_out(), "two admitted merges must overlap");
                    drop(count);
                } else {
                    drop(count);
                }
                copy_pair(left, right, spill)
            },
        )
        .unwrap();
        assert_eq!(*arrivals.lock().unwrap(), 2);
        assert_eq!(
            outputs
                .iter()
                .map(|run| read_run(run).unwrap())
                .collect::<Vec<_>>(),
            vec![vec![0, 1], vec![2, 3]]
        );
        assert_eq!(blocking.peak_bytes(), parent_bytes);
        assert_eq!(fixture.ledger.snapshot().used_bytes, 1);
        assert_eq!(budget.run_count(), 6);
        drop((outputs, retained));
        fixture.assert_released();
    }
}

#[test]
fn conservative_root_bounds_fall_back_without_rejecting_a_serial_working_set() {
    let mut fixture = Fixture::new();
    let row_bytes = crate::binding::binding_memory_bytes(&Binding::scalar("value", Value::Int(0)));
    let staging_bytes =
        crate::spill::binding_record_encoded_len(&Binding::scalar("value", Value::Int(0))).unwrap();
    // Both row heads and one staging payload fit. Reserving maxima for two
    // payloads does not; the original serial query must still succeed.
    fixture.ledger =
        QueryMemoryLedger::new(NonZeroUsize::new(row_bytes * 2 + staging_bytes).unwrap());
    let mut budget = fixture.budget();
    let runs = (0..4)
        .map(|i| write_run(&[i], &mut budget).unwrap())
        .collect();
    let blocking = fixture.ledger.account(
        crate::QueryMemoryClass::BlockingState,
        "tight root",
        fixture.memory.blocking_operator_bytes,
    );
    let output = compact_runs_with_memory(
        runs,
        NonZeroUsize::new(2).unwrap(),
        CompactionMemory {
            blocking: &blocking,
            spill: &budget,
            worker_limit: default_compaction_worker_limit(),
        },
        None,
        |left, right, child, spill| {
            assert_eq!(child.budget_bytes(), blocking.budget_bytes());
            let _rows = child.reserve(row_bytes * 2)?;
            copy_pair(left, right, spill)
        },
    )
    .unwrap();
    // Spill writes encode into the existing IO buffer, so the merge never
    // stages a second payload copy beside both row heads.
    assert_eq!(fixture.ledger.snapshot().peak_bytes, row_bytes * 2);
    assert_eq!(budget.run_count(), 6);
    drop(output);
    fixture.assert_released();
}

#[test]
fn unequal_run_bounds_survive_multiple_levels_and_shared_staging_limits() {
    for staging_cap in [64, 1024] {
        let fixture = Fixture::new();
        let budget = SpillBudgetTracker::with_ledger_staging_budget(
            "compaction",
            &fixture.memory,
            &fixture.ledger,
            NonZeroUsize::new(staging_cap).unwrap(),
        );
        let runs = (0..9)
            .map(|i| {
                let (run, mut writer) = budget.create_run("unequal").unwrap();
                writer.note_merge_record_bytes(544 + i * 32);
                writer
                    .write(
                        i as u64,
                        &Binding::scalar("value", Value::Int(i as i64)),
                        &budget,
                    )
                    .unwrap();
                writer.finish().unwrap();
                run
            })
            .collect();
        let blocking = fixture.ledger.account(
            crate::QueryMemoryClass::BlockingState,
            "unequal",
            NonZeroUsize::new(4096).unwrap(),
        );
        let output = compact_runs_with_memory(
            runs,
            NonZeroUsize::MIN,
            CompactionMemory {
                blocking: &blocking,
                spill: &budget,
                worker_limit: default_compaction_worker_limit(),
            },
            None,
            |left, right, child, spill| {
                let expected = left.merge_record_bytes() + right.merge_record_bytes();
                assert_eq!(child.budget_bytes().get(), expected);
                let _rows = child.reserve(expected)?;
                let _staging = spill.reserve_staging(1)?;
                copy_pair(left, right, spill)
            },
        )
        .unwrap();
        assert_eq!(read_run(&output[0]).unwrap(), (0..9).collect::<Vec<_>>());
        assert_eq!(budget.run_count(), 17);
        assert!(budget.staging_peak_bytes() <= staging_cap);
        drop(output);
        fixture.assert_released();
    }
}

#[test]
fn real_runs_match_pairwise_reference_at_both_final_fanins() {
    for count in 0..=17 {
        for final_count in [1, 2] {
            for worker_limit in [NonZeroUsize::MIN, concurrent_worker_limit()] {
                check_case(
                    values(count, 100),
                    final_count,
                    worker_limit,
                    Exit::Complete,
                );
                check_case(
                    vec![Vec::new(); count],
                    final_count,
                    worker_limit,
                    Exit::Complete,
                );
            }
        }
    }
}

/// The acceptance criterion this issue was opened for: a forced-serial run
/// and a forced-concurrent run over the same input produce byte-identical
/// compacted output, not just each independently matching the reference.
#[test]
fn concurrent_compaction_matches_serial_byte_for_byte() {
    for count in 0..=17 {
        for final_count in [1, 2] {
            let input = values(count, 100);
            let fixture = Fixture::new();
            let mut budget = fixture.budget();
            let blocking = fixture.ledger.account(
                crate::QueryMemoryClass::BlockingState,
                "parity",
                fixture.memory.blocking_operator_bytes,
            );
            let mut run_case = |worker_limit| {
                let runs = input
                    .iter()
                    .map(|values| write_run(values, &mut budget).unwrap())
                    .collect();
                let output = compact_runs_with_memory(
                    runs,
                    NonZeroUsize::new(final_count).unwrap(),
                    CompactionMemory {
                        blocking: &blocking,
                        spill: &budget,
                        worker_limit,
                    },
                    None,
                    |left, right, _, spill| copy_pair(left, right, spill),
                )
                .unwrap();
                output
                    .iter()
                    .map(|run| std::fs::read(run.lease.path()).unwrap())
                    .collect::<Vec<_>>()
            };
            let serial_values = run_case(NonZeroUsize::MIN);
            let concurrent_values = run_case(concurrent_worker_limit());
            fixture.assert_released();

            assert_eq!(
                serial_values, concurrent_values,
                "concurrent compaction must match serial byte-for-byte (count={count}, final_count={final_count})"
            );
        }
    }
}

#[test]
fn every_merge_failure_and_unwind_releases_partial_outputs_and_pending_inputs() {
    for final_count in [1, 2] {
        let input = values(9, 200);
        let (_, pairs) = reference(input.clone(), final_count);
        for at in 0..pairs.len() {
            for worker_limit in [NonZeroUsize::MIN, concurrent_worker_limit()] {
                check_case(input.clone(), final_count, worker_limit, Exit::Error(at));
                check_case(input.clone(), final_count, worker_limit, Exit::Panic(at));
                check_case(
                    input.clone(),
                    final_count,
                    worker_limit,
                    Exit::RunBudget(at),
                );
            }
        }
        for worker_limit in [NonZeroUsize::MIN, concurrent_worker_limit()] {
            check_case(input.clone(), final_count, worker_limit, Exit::ByteBudget);
            check_case(input.clone(), final_count, worker_limit, Exit::Cancel);
        }
    }
}

#[test]
fn cancelled_levels_release_runs_without_calling_the_merger() {
    for worker_limit in [NonZeroUsize::MIN, concurrent_worker_limit()] {
        let fixture = Fixture::new();
        let mut budget = fixture.budget();
        let runs = (0..5)
            .map(|index| write_run(&[index], &mut budget).unwrap())
            .collect();
        let token = RuntimeCancellationToken::new();
        token.cancel();
        let context = RuntimeTaskContext::without_deadline(token);
        let blocking = fixture.ledger.account(
            crate::QueryMemoryClass::BlockingState,
            "cancelled",
            fixture.memory.blocking_operator_bytes,
        );
        let result = compact_runs_with_memory(
            runs,
            NonZeroUsize::MIN,
            CompactionMemory {
                blocking: &blocking,
                spill: &budget,
                worker_limit,
            },
            Some(&context),
            |_, _, _, _| panic!("a cancelled level must not invoke its merger"),
        );
        assert!(result.is_err());
        fixture.assert_released();
    }
}

#[test]
#[ignore = "local deterministic spill-file compaction campaign"]
fn compaction_differential_campaign() {
    let mut state = 220u64;
    let mut failures = 0;
    for _ in 0..128 {
        state = state.wrapping_mul(6364136223846793005).wrapping_add(1);
        let count = (state >> 32) as usize % 33;
        for final_count in [1, 2] {
            let input = values(count, state % 10_000);
            for worker_limit in [NonZeroUsize::MIN, concurrent_worker_limit()] {
                check_case(input.clone(), final_count, worker_limit, Exit::Complete);
                let (_, pairs) = reference(input.clone(), final_count);
                if !pairs.is_empty() {
                    let at = state as usize % pairs.len();
                    for exit in [Exit::Error(at), Exit::RunBudget(at), Exit::ByteBudget] {
                        check_case(input.clone(), final_count, worker_limit, exit);
                        failures += 1;
                    }
                }
                // Cancellation must precede another checkpoint, not the final return.
                if pairs.len() > 1 {
                    check_case(input.clone(), final_count, worker_limit, Exit::Cancel);
                    failures += 1;
                }
            }
        }
    }
    println!(
        "Spill compaction differential: 512 successful and {failures} failing real-file fixtures, both final fan-ins and worker limits"
    );
}

#[test]
fn elastic_parallel_compaction_preowns_io_before_dispatch() {
    use hawdb_qos::unstable::{ElasticMemoryPolicy, ElasticMemoryPool};
    let n = |bytes| NonZeroU64::new(bytes).unwrap();
    let pool = ElasticMemoryPool::new(n(128 * 1024), n(1), NonZeroUsize::new(4).unwrap()).unwrap();
    let owner = pool
        .request(ElasticMemoryPolicy::new(n(1), n(1), n(128 * 1024)).unwrap())
        .unwrap()
        .try_admit()
        .unwrap()
        .unwrap();
    let task = owner
        .bind_task_context(hawdb_core::RuntimeTaskContext::default())
        .unwrap();
    let mut fixture = Fixture::new();
    fixture.memory.query_memory_bytes = NonZeroUsize::new(128 * 1024).unwrap();
    fixture.memory.blocking_operator_bytes = NonZeroUsize::new(16 * 1024).unwrap();
    fixture.ledger = QueryMemoryLedger::for_query(&fixture.memory, Some(&task)).unwrap();
    let spill = fixture.budget();
    let runs = (0..8)
        .map(|value| {
            let (run, mut writer) = spill.create_run("preowned").unwrap();
            writer
                .write(
                    value,
                    &Binding::scalar("value", Value::Int(value as i64)),
                    &spill,
                )
                .unwrap();
            writer.finish().unwrap();
            run
        })
        .collect();
    let blocking = fixture.ledger.account(
        crate::QueryMemoryClass::BlockingState,
        "preowned",
        fixture.memory.blocking_operator_bytes,
    );
    let output = compact_runs_with_memory(
        runs,
        NonZeroUsize::MIN,
        CompactionMemory {
            blocking: &blocking,
            spill: &spill,
            worker_limit: NonZeroUsize::new(4).unwrap(),
        },
        Some(&task),
        |left, right, child, spill| {
            assert!(child.is_prepaid());
            assert!(
                spill.merge_buffers().is_some(),
                "I/O must be admitted before dispatch"
            );
            let workspace = super::super::workspace::MergeWorkspace::new(
                spill,
                [left, right].into_iter(),
                true,
            )?;
            let (run, mut writer) = workspace.create_run(spill, "preowned-merge")?;
            for input in [left, right] {
                writer.note_merge_record_bytes(input.merge_record_bytes());
                let mut reader = workspace.reader(input)?;
                while let Some((ordinal, binding)) = reader.read(usize::MAX)? {
                    writer.write(ordinal, &binding, spill)?;
                }
            }
            writer.finish()?;
            Ok(run)
        },
    )
    .unwrap();
    assert_eq!(read_run(&output[0]).unwrap(), (0..8).collect::<Vec<_>>());
    drop(output);
    fixture.assert_released();
    assert_eq!(owner.snapshot().used_bytes, 0);
    drop(owner);
    assert_eq!(pool.snapshot().granted_bytes, 0);
}

#[test]
fn elastic_aggregate_spill_preserves_partial_and_distinct_counts() {
    use crate::pipeline::{BatchControl, BindingBatch, BindingBatchSource};
    use hawdb_plan_cypher::{
        AggregateFunction, AggregateTarget, Aggregation, PhysicalPlan, Projection,
        ProjectionExpression,
    };
    use hawdb_qos::unstable::{ElasticMemoryPolicy, ElasticMemoryPool};
    struct Rows(Vec<Binding>);
    impl BindingBatchSource for Rows {
        fn execute(
            &mut self,
            _: &PhysicalPlan,
            _: crate::ExecutionLimit,
            emit: &mut dyn FnMut(BindingBatch) -> Result<BatchControl>,
        ) -> Result<BatchControl> {
            emit(std::mem::take(&mut self.0))
        }
    }
    #[derive(Default)]
    struct Report(std::sync::atomic::AtomicBool);
    impl crate::observer::ExecutionObserver for Report {
        fn record_blocking_memory_report(&self, report: crate::BlockingOperatorMemoryReport) {
            if report.spill_run_count > 0 {
                self.0.store(true, Ordering::Relaxed);
            }
        }
    }
    let n = |bytes| NonZeroU64::new(bytes).unwrap();
    let pool = ElasticMemoryPool::new(n(256 * 1024), n(64), NonZeroUsize::new(4).unwrap()).unwrap();
    let owner = pool
        .request(ElasticMemoryPolicy::new(n(64), n(64), n(128 * 1024)).unwrap())
        .unwrap()
        .try_admit()
        .unwrap()
        .unwrap();
    let other = pool
        .request(ElasticMemoryPolicy::new(n(128 * 1024), n(128 * 1024), n(128 * 1024)).unwrap())
        .unwrap()
        .try_admit()
        .unwrap()
        .unwrap();
    let task = owner
        .bind_task_context(hawdb_core::RuntimeTaskContext::default())
        .unwrap();
    for distinct in [false, true] {
        for context in [None, Some(&task)] {
            let mut fixture = Fixture::new();
            fixture.memory.query_memory_bytes = NonZeroUsize::new(128 * 1024).unwrap();
            fixture.memory.blocking_operator_bytes = NonZeroUsize::new(2048).unwrap();
            fixture.memory.batch_payload_bytes = NonZeroUsize::new(2048).unwrap();
            fixture.memory.batch_rows = NonZeroUsize::new(4).unwrap();
            fixture.memory.max_spill_runs = NonZeroUsize::new(512).unwrap();
            fixture.ledger = QueryMemoryLedger::for_query(&fixture.memory, context).unwrap();
            let group = [Projection {
                expression: ProjectionExpression::Column("key".into()),
                name: "key".into(),
            }];
            let items = [Aggregation {
                function: AggregateFunction::Count,
                target: AggregateTarget::Expression(ProjectionExpression::Column("key".into())),
                distinct,
                name: "count".into(),
            }];
            let mut source = Rows(
                (0..128)
                    .map(|value| Binding::scalar("key", Value::Int(value % 64)))
                    .collect(),
            );
            let report = Report::default();
            let mut output = Vec::new();
            crate::blocking::stream_aggregate_batches(
                &PhysicalPlan::EmptyExec,
                &group,
                &items,
                &mut source,
                crate::blocking::BlockingExecutionContext {
                    catalog: &hawdb_core::Catalog::default(),
                    memory: &fixture.memory,
                    memory_ledger: &fixture.ledger,
                    task_context: context,
                    observer: &report,
                    graph: None,
                },
                crate::ExecutionLimit::unlimited(),
                &mut |batch| {
                    output.extend(batch);
                    Ok(BatchControl::Continue)
                },
            )
            .unwrap();
            let mut actual = output
                .iter()
                .map(|row| (row.values["key"].clone(), row.values["count"].clone()))
                .collect::<Vec<_>>();
            actual.sort();
            assert_eq!(
                actual,
                (0..64)
                    .map(|key| (Value::Int(key), Value::Int(if distinct { 1 } else { 2 })))
                    .collect::<Vec<_>>()
            );
            assert!(report.0.load(Ordering::Relaxed));
            fixture.assert_released();
        }
    }
    drop((owner, other));
    assert_eq!(pool.snapshot().granted_bytes, 0);
}

#[test]
fn elastic_initial_writer_retains_admission_through_finish_failure_and_close() {
    use hawdb_qos::unstable::{ElasticMemoryPolicy, ElasticMemoryPool};
    for fail_write in [false, true] {
        let n = |bytes| NonZeroU64::new(bytes).unwrap();
        let pool =
            ElasticMemoryPool::new(n(64 * 1024), n(1), NonZeroUsize::new(4).unwrap()).unwrap();
        let owner = pool
            .request(ElasticMemoryPolicy::new(n(1), n(1), n(64 * 1024)).unwrap())
            .unwrap()
            .try_admit()
            .unwrap()
            .unwrap();
        let task = owner
            .bind_task_context(hawdb_core::RuntimeTaskContext::default())
            .unwrap();
        let mut fixture = Fixture::new();
        fixture.memory.max_spill_runs = NonZeroUsize::MIN;
        if fail_write {
            fixture.memory.max_spill_bytes = NonZeroU64::MIN;
        }
        fixture.ledger = QueryMemoryLedger::for_query(&fixture.memory, Some(&task)).unwrap();
        let spill = fixture.budget();
        let (run, mut writer) = spill.create_run("initial").unwrap();
        let held = fixture.ledger.snapshot().used_bytes;
        assert!(held > 0);
        assert_eq!(owner.snapshot().used_bytes, held as u64);
        let accounts = fixture.ledger.snapshot().account_count;
        assert!(spill.create_run("run-quota").is_err());
        assert_eq!(fixture.ledger.snapshot().account_count, accounts);
        assert_eq!(fixture.ledger.snapshot().used_bytes, held);
        assert_eq!(spill.run_count(), 1);
        let result = writer.write(7, &Binding::scalar("value", Value::Int(7)), &spill);
        assert_eq!(result.is_err(), fail_write);
        let held_after_write = fixture.ledger.snapshot().used_bytes;
        assert!(held_after_write >= held);
        drop(owner);
        assert_eq!(pool.snapshot().granted_bytes, held_after_write as u64);
        if fail_write {
            drop(writer);
        } else {
            writer.finish().unwrap();
        }
        let retained_metadata = fixture.ledger.snapshot().used_bytes;
        assert!(retained_metadata > 0 && retained_metadata < held_after_write);
        assert_eq!(pool.snapshot().granted_bytes, retained_metadata as u64);
        drop(run);
        assert_eq!(pool.snapshot().granted_bytes, 0);
        fixture.assert_released();
    }
}

#[test]
fn elastic_random_reader_retains_run_and_metadata_after_owner_close() {
    use hawdb_qos::unstable::{ElasticMemoryPolicy, ElasticMemoryPool};
    use std::io::SeekFrom;
    let n = |bytes| NonZeroU64::new(bytes).unwrap();
    let pool = ElasticMemoryPool::new(n(64 * 1024), n(1), NonZeroUsize::new(2).unwrap()).unwrap();
    let owner = pool
        .request(ElasticMemoryPolicy::new(n(1), n(1), n(64 * 1024)).unwrap())
        .unwrap()
        .try_admit()
        .unwrap()
        .unwrap();
    let task = owner
        .bind_task_context(hawdb_core::RuntimeTaskContext::default())
        .unwrap();
    let mut fixture = Fixture::new();
    fixture.ledger = QueryMemoryLedger::for_query(&fixture.memory, Some(&task)).unwrap();
    let spill = fixture.budget();
    let (run, mut writer) = spill.create_run("random-custody").unwrap();
    writer.write_fixed(b"0123456789", &spill).unwrap();
    writer.finish().unwrap();
    let run_bytes = fixture.ledger.snapshot().used_bytes;
    assert!(run_bytes > 0 && run_bytes < crate::spill::SPILL_IO_BUFFER_BYTES);
    let mut reader = run.random_reader().unwrap();
    let reader_bytes = fixture.ledger.snapshot().used_bytes;
    assert!(reader_bytes > run_bytes);
    drop(owner);
    assert!(run.random_reader().is_err());
    assert_eq!(fixture.ledger.snapshot().used_bytes, reader_bytes);
    drop(run);
    assert_eq!(fixture.memory.spill_pool_snapshot().unwrap().active_runs, 1);
    assert_eq!(pool.snapshot().granted_bytes, reader_bytes as u64);
    reader.seek(SeekFrom::Start(7)).unwrap();
    let mut tail = [0u8; 3];
    reader.read_exact(&mut tail).unwrap();
    assert_eq!(&tail, b"789");
    drop(reader);
    assert_eq!(pool.snapshot().granted_bytes, 0);
    fixture.assert_released();
}

#[test]
fn elastic_cartesian_replay_preserves_products_limits_and_cleanup() {
    use crate::pipeline::{BatchControl, BindingBatch, BindingBatchSource};
    use hawdb_plan_cypher::PhysicalPlan;
    use hawdb_qos::unstable::{ElasticMemoryPolicy, ElasticMemoryPool};
    struct Inputs(std::collections::VecDeque<Vec<Binding>>);
    impl BindingBatchSource for Inputs {
        fn execute(
            &mut self,
            _: &PhysicalPlan,
            _: crate::ExecutionLimit,
            emit: &mut dyn FnMut(BindingBatch) -> Result<BatchControl>,
        ) -> Result<BatchControl> {
            emit(self.0.pop_front().unwrap())
        }
    }
    let n = |bytes| NonZeroU64::new(bytes).unwrap();
    for elastic in [false, true] {
        for limit in [None, Some(3)] {
            let pool = ElasticMemoryPool::new(n(256 * 1024), n(64), NonZeroUsize::new(4).unwrap())
                .unwrap();
            let owner = pool
                .request(ElasticMemoryPolicy::new(n(64), n(64), n(128 * 1024)).unwrap())
                .unwrap()
                .try_admit()
                .unwrap()
                .unwrap();
            let other = pool
                .request(
                    ElasticMemoryPolicy::new(n(128 * 1024), n(128 * 1024), n(128 * 1024)).unwrap(),
                )
                .unwrap()
                .try_admit()
                .unwrap()
                .unwrap();
            let task = owner
                .bind_task_context(hawdb_core::RuntimeTaskContext::default())
                .unwrap();
            let context = elastic.then_some(&task);
            let mut fixture = Fixture::new();
            fixture.memory.query_memory_bytes = NonZeroUsize::new(128 * 1024).unwrap();
            fixture.memory.blocking_operator_bytes = NonZeroUsize::new(2048).unwrap();
            fixture.memory.batch_payload_bytes = NonZeroUsize::new(2048).unwrap();
            fixture.memory.batch_rows = NonZeroUsize::new(4).unwrap();
            fixture.ledger = QueryMemoryLedger::for_query(&fixture.memory, context).unwrap();
            let mut inputs = Inputs(std::collections::VecDeque::from([
                (0..64)
                    .map(|i| Binding::scalar("right", Value::Int(i)))
                    .collect(),
                (0..3)
                    .map(|i| Binding::scalar("left", Value::Int(i)))
                    .collect(),
            ]));
            let mut actual = Vec::new();
            crate::blocking::stream_cartesian_product_batches(
                &PhysicalPlan::EmptyExec,
                &PhysicalPlan::EmptyExec,
                &mut inputs,
                crate::blocking::BlockingExecutionContext {
                    catalog: &hawdb_core::Catalog::default(),
                    memory: &fixture.memory,
                    memory_ledger: &fixture.ledger,
                    task_context: context,
                    observer: &crate::observer::NoopExecutionObserver,
                    graph: None,
                },
                crate::ExecutionLimit { output_rows: limit },
                &mut |batch| {
                    // Runs must really exist: otherwise this would only test
                    // the in-memory Cartesian path.
                    assert!(fixture.memory.spill_pool_snapshot().unwrap().active_runs > 0);
                    actual.extend(
                        batch
                            .into_iter()
                            .map(|row| (row.values["left"].clone(), row.values["right"].clone())),
                    );
                    Ok(BatchControl::Continue)
                },
            )
            .unwrap();
            let expected = (0..3)
                .flat_map(|left| (0..64).map(move |right| (Value::Int(left), Value::Int(right))))
                .take(limit.unwrap_or(192))
                .collect::<Vec<_>>();
            assert_eq!(actual, expected);
            fixture.assert_released();
            assert_eq!(owner.snapshot().used_bytes, 0);
            drop((owner, other));
            assert_eq!(pool.snapshot().granted_bytes, 0);
        }
    }
}

#[test]
fn observed_compaction_counts_levels_not_pairs_and_retains_failed_progress() {
    use hawdb_qos::unstable::{ElasticMemoryPolicy, ElasticMemoryPool};
    for serial in [false, true] {
        for fail in [false, true] {
            let mut fixture = Fixture::new();
            let limit = NonZeroU64::new(fixture.memory.query_memory_bytes.get() as u64).unwrap();
            let pool = ElasticMemoryPool::new(limit, NonZeroU64::MIN, NonZeroUsize::MIN).unwrap();
            let query = pool
                .request(ElasticMemoryPolicy::new(NonZeroU64::MIN, limit, limit).unwrap())
                .unwrap()
                .try_admit()
                .unwrap()
                .unwrap();
            let task = query
                .bind_task_context(RuntimeTaskContext::default())
                .unwrap();
            fixture.ledger = QueryMemoryLedger::for_query(&fixture.memory, Some(&task)).unwrap();
            let mut budget = fixture.budget();
            let runs = (0..8)
                .map(|value| write_run(&[value], &mut budget).unwrap())
                .collect();
            let calls = AtomicU64::new(0);
            let merge = |left: &SpillRun, right: &SpillRun, budget: &SpillBudgetTracker| {
                if fail && calls.fetch_add(1, Ordering::Relaxed) == 4 {
                    return Err(HawDBError::Execution("second level failed".into()));
                }
                let (run, mut writer) = budget.create_run("observed-pass")?;
                for value in read_run(left)?.into_iter().chain(read_run(right)?) {
                    writer.write(
                        value,
                        &Binding::scalar("value", Value::Int(value as i64)),
                        budget,
                    )?;
                }
                writer.finish()?;
                Ok(run)
            };
            let blocking = fixture.ledger.account(
                crate::QueryMemoryClass::BlockingState,
                "observed compaction",
                fixture.memory.blocking_operator_bytes,
            );
            let result = if serial {
                compact_runs_serial(
                    runs,
                    &budget,
                    NonZeroUsize::new(2).unwrap(),
                    Some(&task),
                    |left, right| merge(left, right, &budget),
                )
            } else {
                compact_runs_with_memory(
                    runs,
                    NonZeroUsize::new(2).unwrap(),
                    CompactionMemory {
                        blocking: &blocking,
                        spill: &budget,
                        worker_limit: NonZeroUsize::MIN,
                    },
                    Some(&task),
                    |left, right, _, budget| merge(left, right, budget),
                )
            };
            assert_eq!(result.is_err(), fail);
            if let Ok(runs) = &result {
                assert_eq!(
                    runs.iter()
                        .flat_map(|run| read_run(run).unwrap())
                        .collect::<Vec<_>>(),
                    (0..8).collect::<Vec<_>>()
                );
            }
            let events = query.memory_events();
            assert_eq!(events.completed_compaction_passes, if fail { 1 } else { 2 });
            assert_eq!(events.interrupted_compaction_passes, u64::from(fail));
            let report = query.observation().report();
            let attributed = report.spill_attribution.operators[0].unwrap();
            assert_eq!(attributed.operator, "CompactionOracle");
            assert_eq!(
                attributed.counters.completed_compaction_passes,
                events.completed_compaction_passes
            );
            assert_eq!(
                attributed.counters.interrupted_compaction_passes,
                events.interrupted_compaction_passes
            );
            // A live tracker has not yet published its final byte/run summary.
            assert_eq!(attributed.counters.settled_trackers, 0);
            drop((result, budget, blocking));
            fixture.assert_released();
        }
    }
}
