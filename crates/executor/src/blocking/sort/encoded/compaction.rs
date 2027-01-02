// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

use super::*;
use crate::concurrent::BoundedExecutor;

const MAX_DIRECT_RUNS: usize = 8;

struct Group {
    start: usize,
    count: usize,
    keys: QueryMemoryAccount,
    payloads: SpillBudgetTracker,
    buffers: Buffers,
    working_bytes: usize,
}

pub(super) fn compact(
    merge: &Merge<'_>,
    mut runs: Vec<spill::SpillRun>,
    budget: NonZeroUsize,
    account: &QueryMemoryAccount,
    direct_output: bool,
) -> Result<(Vec<spill::SpillRun>, Option<Replay>)> {
    let workers = spill::default_compaction_worker_limit();
    let elastic = account.is_elastic();
    while runs.len() > 2 {
        if direct_output && runs.len() <= MAX_DIRECT_RUNS {
            runtime_checkpoint(merge.task)?;
            if let Some(replay) = merge.try_replay(runs.iter(), budget.get())? {
                return Ok((runs, Some(replay)));
            }
        }
        let pass = merge.spill.begin_compaction_pass();
        let _benefit = merge.task.and_then(|task| {
            if !task.memory_benefit_enabled() || runs.len() < 8 || !runs.len().is_power_of_two() {
                return None;
            }
            let benefit = merge_benefit(
                &runs,
                direct_output,
                budget.get(),
                projected_workspace(task, account, budget) as u64,
            )?;
            task.observe_memory_benefit(benefit)
        });
        let mut pending = runs.into_iter();
        let mut merged = Vec::new();
        while pending.len() > 1 {
            runtime_checkpoint(merge.task)?;
            // Completed outputs and untouched inputs share the same ordinal
            // space. Stop rewriting the tail when all remaining heads fit.
            // Keep both inventories intact until replay admission succeeds.
            let replay_budget = if elastic {
                merge
                    .task
                    .map(|task| projected_workspace(task, account, budget))
            } else {
                Some(budget.get())
            };
            if direct_output
                && !merged.is_empty()
                && merged.len() + pending.len() <= MAX_DIRECT_RUNS
                && let Some(replay_budget) = replay_budget
                && let Some(replay) =
                    merge.try_replay(merged.iter().chain(pending.as_slice()), replay_budget)?
            {
                merged.extend(pending);
                pass.complete();
                return Ok((merged, Some(replay)));
            }
            let mut wave = Vec::with_capacity(workers.get());
            // Descriptor guards stay on the admitting thread. Each worker gets
            // its own captured inventory; all guards outlive the joined wave.
            let mut descriptors = Vec::with_capacity(workers.get());
            let mut offset = 0;
            let mut wave_bytes = 0usize;
            'wave: while pending.len() - offset > 1 && wave.len() < workers.get() {
                let mut admitted = None;
                // A seven-run tail split as 4 + 2 + 1 forces another full
                // pass. Try the exact tail first under the same reservations.
                let remaining = pending.len() - offset;
                let tail = match remaining {
                    6 | 7 if elastic => remaining,
                    // Keep a lone run for final replay if 2+1 or 4+1
                    // already finishes this level with two outputs.
                    3 | 5 if elastic && (offset != 0 || !merged.is_empty()) => remaining,
                    _ => 0,
                };
                // Prefer fan-ins that retain at least 512 B per I/O stream
                // before falling back to sub-512 B buffers on tiny budgets.
                'fan_in: for prefer_io in [true, false] {
                    for count in [8, tail, 4, 2] {
                        if count == 0 || remaining < count {
                            continue;
                        }
                        let inputs = &pending.as_slice()[offset..offset + count];
                        if inputs.iter().any(|run| run.sort_key_bytes() == 0) {
                            continue;
                        }
                        let key_bytes = inputs
                            .iter()
                            .fold(0usize, |sum, run| sum.saturating_add(run.sort_key_bytes()));
                        let payload_bytes = inputs
                            .iter()
                            .fold(0usize, |sum, run| sum.saturating_add(run.staging_bytes()));
                        let head_bytes = key_bytes.saturating_add(payload_bytes);
                        let io_limit = budget
                            .get()
                            .saturating_sub(wave_bytes)
                            .saturating_sub(head_bytes);
                        let required_io = if prefer_io {
                            Workspace::preferred_bytes(count)
                        } else {
                            Workspace::minimum_bytes(count)
                        };
                        if io_limit < required_io {
                            if !wave.is_empty() {
                                break 'wave;
                            }
                            continue;
                        }
                        let admission = (|| {
                            let keys =
                                account.sub_account(NonZeroUsize::new(key_bytes).unwrap())?;
                            let payloads = merge
                                .spill
                                .for_merge(NonZeroUsize::new(payload_bytes.max(1)).unwrap())?;
                            let workspace = Workspace::new(
                                merge.spill,
                                merge.io_account.as_ref(),
                                count,
                                0,
                                true,
                                Some(io_limit),
                            )?;
                            let (buffers, descriptors) = workspace.into_parts();
                            Ok((
                                Group {
                                    start: offset,
                                    count,
                                    keys,
                                    payloads,
                                    working_bytes: head_bytes.saturating_add(buffers.bytes),
                                    buffers,
                                },
                                descriptors,
                            ))
                        })();
                        match admission {
                            Ok(group) => {
                                admitted = Some(group);
                                break 'fan_in;
                            }
                            Err(error) if workspace::is_capacity_error(&error) => {
                                // Prefer another full fan-in wave over extra merge
                                // passes caused only by currently in-flight groups.
                                if !wave.is_empty() {
                                    break 'wave;
                                }
                            }
                            Err(error) => return Err(error),
                        }
                    }
                }
                let Some((group, guard)) = admitted else {
                    break;
                };
                offset += group.count;
                wave_bytes = wave_bytes.saturating_add(group.working_bytes);
                descriptors.push(guard);
                wave.push(group);
            }
            if wave.is_empty() {
                // Maxima can occur at different positions, or a caller may not
                // provide key bounds. Retain two-way actual-allocation admission.
                let pair = &pending.as_slice()[..2];
                let output = merge.compact(
                    &[&pair[0], &pair[1]],
                    OperatorMemoryTracker::with_blocking_account(budget, account.clone()),
                )?;
                for input in pending.by_ref().take(2) {
                    drop(input);
                }
                merged.push(output);
                continue;
            }
            let execute = |group: &Group| {
                let mut tracker = OperatorMemoryTracker::with_blocking_account(
                    group.keys.budget_bytes(),
                    group.keys.clone(),
                );
                let refs: Vec<_> = pending.as_slice()[group.start..group.start + group.count]
                    .iter()
                    .collect();
                Merge::new(merge.items, &group.payloads, merge.task).compact_admitted(
                    &refs,
                    &mut tracker,
                    &group.buffers,
                )
            };
            let executor = BoundedExecutor::new(workers);
            let outputs: Vec<Result<spill::SpillRun>> = match merge.task {
                Some(task) => executor
                    .map_ordered_with_context(&wave, task, execute)
                    .map_err(HawDBError::RuntimeTaskStopped)?,
                None => executor.map_ordered(&wave, execute),
            };
            let outputs = outputs.into_iter().collect::<Result<Vec<_>>>()?;
            // Every dispatched sibling has joined and flushed before releasing
            // its reservation or replacing an input. Errors publish no output.
            drop(wave);
            drop(descriptors);
            for input in pending.by_ref().take(offset) {
                drop(input);
            }
            merged.extend(outputs);
        }
        merged.extend(pending);
        runs = merged;
        pass.complete();
    }
    Ok((runs, None))
}

// Optional work must fit after accounting for other live query charges
// and outstanding demand from peers. Actual reservations still arbitrate.
fn projected_workspace(
    task: &RuntimeTaskContext,
    account: &QueryMemoryAccount,
    budget: NonZeroUsize,
) -> usize {
    let hard = account.query_budget_bytes().get();
    let target = task.memory_benefit_target(hard as u64) as usize;
    let used = hard.saturating_sub(account.query_available_bytes());
    target.saturating_sub(used).min(budget.get())
}

fn merge_benefit(
    runs: &[spill::SpillRun],
    direct_output: bool,
    budget: usize,
    target: u64,
) -> Option<hawdb_core::RuntimeMemoryBenefit> {
    // Restrict the estimate to complete merge trees with known head bounds.
    // Unknown or skewed shapes retain the ordinary fair allocation policy.
    let mut head = 0usize;
    let mut remaining = 0u64;
    let mut record = 0;
    for run in runs {
        if run.sort_key_bytes() == 0 {
            return None;
        }
        if direct_output {
            if run.staging_bytes() == 0 || run.merge_record_bytes() == 0 {
                return None;
            }
            record = record.max(run.merge_record_bytes());
        }
        head = head.max(run.sort_key_bytes().checked_add(run.staging_bytes())?);
        remaining = remaining.checked_add(run.flushed_bytes())?;
    }
    benefit_for_shape(
        runs.len(),
        head,
        remaining,
        budget,
        target,
        direct_output.then_some(record),
    )
}

fn benefit_for_shape(
    runs: usize,
    head: usize,
    remaining: u64,
    budget: usize,
    target: u64,
    output_record: Option<usize>,
) -> Option<hawdb_core::RuntimeMemoryBenefit> {
    let workspace = |fan_in: usize| {
        head.checked_mul(fan_in)?
            .checked_add(Workspace::minimum_bytes(fan_in))
    };
    let baseline_fan_in = [8, 4, 2]
        .into_iter()
        .find(|&fan_in| workspace(fan_in).is_some_and(|bytes| bytes as u64 <= target))
        .unwrap_or(2);
    let baseline = workspace(baseline_fan_in)?;
    // The observation expires after this level. Compare the two resulting
    // trees at ordinary fan-in, allowing the same final replay as try_replay.
    // Admission still rechecks actual heads, descriptors and shared credit.
    let passes = |first: usize| {
        let mut count = runs.div_ceil(first);
        let mut passes = 1;
        while count > 2 {
            if count <= MAX_DIRECT_RUNS
                && output_record.is_some_and(|record| {
                    workspace(count)
                        .and_then(|bytes| bytes.checked_add(record.checked_mul(2)?))
                        .is_some_and(|bytes| bytes <= budget)
                })
            {
                break;
            }
            count = count.div_ceil(baseline_fan_in);
            passes += 1;
        }
        passes
    };
    for fan_in in [4, 8] {
        let wider = workspace(fan_in)?;
        if wider <= budget && wider as u64 > target && passes(fan_in) < passes(baseline_fan_in) {
            // Advertise at most one avoided read/write pass, using flushed
            // bytes. This is an advisory estimate, never an allocation grant.
            return hawdb_core::RuntimeMemoryBenefit::new(
                wider.checked_sub(baseline)? as u64,
                remaining.checked_mul(2)?,
                remaining,
            );
        }
    }
    None
}

#[cfg(test)]
mod benefit_tests {
    use super::*;

    #[test]
    fn direct_output_skips_a_write_level_only_when_replay_fits() {
        let head = 4096;
        let bytes = |n| head * n + Workspace::minimum_bytes(n);
        let estimate = |runs, record| {
            benefit_for_shape(runs, head, 100_000, bytes(8), bytes(4) as u64, record)
        };
        // Sixteen runs become four or two. Both can replay immediately.
        assert!(estimate(16, Some(head)).is_none());
        assert!(estimate(16, None).is_some());
        assert!(estimate(16, Some(3 * head)).is_some());
        // Eight outputs need two extra records, but four outputs fit.
        assert!(estimate(32, Some(head)).is_some());
    }

    #[test]
    fn only_an_additional_affordable_pass_reduction_has_benefit() {
        let head = 4096;
        let bytes = |n| head * n + Workspace::minimum_bytes(n);
        let benefit = benefit_for_shape(8, head, 100_000, bytes(4), bytes(2) as u64, None)
            .expect("four-way merge removes one pass");
        assert_eq!(benefit.additional_bytes(), (bytes(4) - bytes(2)) as u64);
        assert_eq!(benefit.avoided_spill_bytes(), 200_000);
        assert_eq!(benefit.remaining_input_bytes(), 100_000);
        assert!(benefit_for_shape(8, head, 100_000, bytes(4) - 1, bytes(2) as u64, None).is_none());
        // Four and eight both finish eight input runs in one compaction pass.
        assert!(benefit_for_shape(8, head, 100_000, bytes(8), bytes(4) as u64, None).is_none());
        assert!(benefit_for_shape(32, head, 100_000, bytes(8), bytes(8) as u64, None).is_none());
        assert!(benefit_for_shape(8, usize::MAX, 100_000, usize::MAX, 0, None).is_none());
        assert!(benefit_for_shape(8, head, u64::MAX, bytes(8), 0, None).is_none());
        assert!(benefit_for_shape(8, head, 0, bytes(8), 0, None).is_none());
    }
}
