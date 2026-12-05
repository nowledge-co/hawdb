// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

//! Non-`cfg(test)` production benchmark for `RuntimeGovernor` admission,
//! permit binding, release, `working_memory_target`, and `LocalQosScheduler`
//! foreground hot paths.
//!
//! Uses only public `hawdb_qos` APIs so the exact same benchmark source
//! compiles and runs unmodified on both baseline and candidate revisions.

use hawdb_core::RuntimeTaskContext;
use hawdb_qos::{
    IoConcurrencyBudget, LocalQosPolicy, LocalQosScheduler, RuntimeGovernor, RuntimeGovernorConfig,
    RuntimeMemorySnapshot, RuntimeResourceBudget, RuntimeResourceSnapshot, RuntimeWorkRequest,
    WorkClass, WorkPriority, WorkRequest,
};
use std::hint::black_box;
use std::num::NonZeroUsize;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Barrier;
use std::time::Instant;

const WARMUP_ITERS: usize = 3;
const MEASURE_ITERS: usize = 11;

fn make_governor() -> RuntimeGovernor {
    RuntimeGovernor::new(
        RuntimeGovernorConfig::shared_host(),
        RuntimeResourceSnapshot::from_parts(
            RuntimeResourceBudget::from_limits(NonZeroUsize::new(16).unwrap(), None, None),
            RuntimeMemorySnapshot::from_limits(
                Some(16 * 1024 * 1024 * 1024),
                Some(16 * 1024 * 1024 * 1024),
                None,
                None,
                None,
            ),
        ),
        IoConcurrencyBudget::new(16, 4),
    )
}

fn bench_try_admit_release_no_bind(governor: &RuntimeGovernor, ops: usize) -> u64 {
    let request = RuntimeWorkRequest::foreground_query(64 * 1024, 0);
    let mut count = 0u64;
    for _ in 0..ops {
        let permit = governor.try_admit(request).expect("admit");
        count = count.wrapping_add(permit.request().memory_bytes);
        drop(permit);
    }
    count
}

fn bench_try_admit_bind_release(governor: &RuntimeGovernor, ops: usize) -> u64 {
    let request = RuntimeWorkRequest::foreground_query(64 * 1024, 0);
    let base_context = RuntimeTaskContext::default();
    let mut acc = 0u64;
    for _ in 0..ops {
        let permit = governor.try_admit(request).expect("admit");
        let task = permit.bind_task_context(base_context.clone());
        acc = acc.wrapping_add(task.working_memory_target(4096));
        drop(task);
        drop(permit);
    }
    acc
}

fn bench_admit_waiting_uncontended(governor: &RuntimeGovernor, ops: usize) -> u64 {
    let request = RuntimeWorkRequest::foreground_query(64 * 1024, 0);
    let context = RuntimeTaskContext::default();
    let mut acc = 0u64;
    for _ in 0..ops {
        let permit = governor
            .admit_waiting(request, &context, None)
            .expect("admit_waiting");
        acc = acc.wrapping_add(permit.request().memory_bytes);
        drop(permit);
    }
    acc
}

fn bench_working_memory_target_1t(governor: &RuntimeGovernor, ops: usize) -> u64 {
    let permit = governor
        .try_admit(RuntimeWorkRequest::foreground_query(64 * 1024, 0))
        .expect("admit");
    let task = permit.bind_task_context(RuntimeTaskContext::default());
    let mut acc = 0u64;
    for _ in 0..ops {
        acc = acc.wrapping_add(black_box(task.working_memory_target(4096)));
    }
    drop(task);
    drop(permit);
    acc
}

fn bench_concurrent_admit_bind_target(
    governor: &RuntimeGovernor,
    threads: usize,
    ops_per_thread: usize,
) -> u64 {
    let request = RuntimeWorkRequest::foreground_query(64 * 1024, 0);
    let barrier = Barrier::new(threads);
    let total = AtomicU64::new(0);
    std::thread::scope(|scope| {
        for _ in 0..threads {
            let barrier = &barrier;
            let total = &total;
            scope.spawn(move || {
                let base_context = RuntimeTaskContext::default();
                let mut local = 0u64;
                barrier.wait();
                for _ in 0..ops_per_thread {
                    let permit = governor
                        .admit_waiting(request, &base_context, None)
                        .expect("concurrent admit");
                    let task = permit.bind_task_context(base_context.clone());
                    for _ in 0..4 {
                        local = local.wrapping_add(task.working_memory_target(4096));
                    }
                    drop(task);
                    drop(permit);
                }
                total.fetch_add(local, Ordering::Relaxed);
            });
        }
    });
    total.load(Ordering::Relaxed)
}

fn bench_local_qos_foreground(ops: usize) -> u64 {
    let scheduler = LocalQosScheduler::new(LocalQosPolicy::default());
    let request = WorkRequest {
        class: WorkClass::Query,
        priority: WorkPriority::Foreground,
        estimated_operations: 1,
    };
    let mut count = 0u64;
    for _ in 0..ops {
        let permit = scheduler
            .try_start(request.clone())
            .expect("foreground admit");
        count = count.wrapping_add(1);
        drop(permit);
    }
    count
}

fn measure<F: FnMut() -> u64>(name: &str, mut f: F) {
    let mut expected = None;
    for _ in 0..WARMUP_ITERS {
        let digest = f();
        if let Some(prev) = expected {
            assert_eq!(digest, prev, "{name}: digest drift during warmup");
        }
        expected = Some(digest);
    }
    let mut samples_us = Vec::with_capacity(MEASURE_ITERS);
    for _ in 0..MEASURE_ITERS {
        let start = Instant::now();
        let digest = f();
        let elapsed_us = start.elapsed().as_secs_f64() * 1_000_000.0;
        assert_eq!(Some(digest), expected, "{name}: digest drift");
        samples_us.push(elapsed_us);
    }
    samples_us.sort_by(|a, b| a.total_cmp(b));
    let median_us = samples_us[samples_us.len() / 2];
    let min_us = samples_us[0];
    let max_us = samples_us[samples_us.len() - 1];
    println!(
        "BENCH name={name} median_us={median_us:.2} min_us={min_us:.2} max_us={max_us:.2} digest={}",
        expected.unwrap_or(0)
    );
}

fn main() {
    let governor = make_governor();
    measure("try_admit_release_1t_no_bind", || {
        bench_try_admit_release_no_bind(&governor, 50_000)
    });
    measure("try_admit_bind_release_1t_io0", || {
        bench_try_admit_bind_release(&governor, 50_000)
    });
    measure("admit_waiting_uncontended_1t", || {
        bench_admit_waiting_uncontended(&governor, 50_000)
    });
    measure("working_memory_target_1t", || {
        bench_working_memory_target_1t(&governor, 200_000)
    });
    measure("concurrent_8t_admit_bind_target", || {
        bench_concurrent_admit_bind_target(&governor, 8, 10_000)
    });
    measure("local_qos_foreground_admit_1t", || {
        bench_local_qos_foreground(200_000)
    });
}
