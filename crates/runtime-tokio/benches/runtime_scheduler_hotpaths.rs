// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

use hawdb_core::RuntimeTaskContext;
use hawdb_qos::{
    IoConcurrencyBudget, RuntimeGovernor, RuntimeGovernorConfig, RuntimeMemorySnapshot,
    RuntimeResourceBudget, RuntimeResourceSnapshot, RuntimeWorkRequest,
};
use hawdb_runtime_tokio::{TokioRuntimeAdapter, TokioRuntimeConfig};
use hawdb_scheduler::{Priority, TaskKey};
use hawdb_storage::scan::SegmentReadPool;
use std::hint::black_box;
use std::num::NonZeroUsize;
use std::time::Instant;

fn bench_case<F: FnMut() -> u64>(name: &str, warmup: usize, iters: usize, mut f: F) {
    let mut digest = 0u64;
    for _ in 0..warmup {
        digest = black_box(f());
    }
    let start = Instant::now();
    for _ in 0..iters {
        digest = black_box(f());
    }
    let elapsed_us = start.elapsed().as_secs_f64() * 1_000_000.0 / iters as f64;
    println!("BENCH {name} us_per_iter={elapsed_us:.3} digest=0x{digest:016x}");
}

fn make_governor(cpu: usize) -> RuntimeGovernor {
    let resources = RuntimeResourceSnapshot::from_parts(
        RuntimeResourceBudget::from_limits(NonZeroUsize::new(cpu).expect("non-zero"), None, None),
        RuntimeMemorySnapshot::from_limits(
            Some(8 * 1024 * 1024 * 1024),
            Some(4 * 1024 * 1024 * 1024),
            None,
            None,
            None,
        ),
    );
    let governor = RuntimeGovernor::new(
        RuntimeGovernorConfig::shared_host(),
        resources,
        IoConcurrencyBudget::new(4, 1),
    );
    governor.pin_resources();
    governor
}

fn main() {
    let governor = make_governor(4);
    let adapter = TokioRuntimeAdapter::owned(
        governor.clone(),
        TokioRuntimeConfig::from_governor(&governor),
    )
    .expect("owned runtime");

    bench_case("scheduled_query_uncontended_128", 5, 24, || {
        adapter
            .block_on(async {
                let mut acc = 0u64;
                for i in 0..128u64 {
                    let priority = if i % 4 == 0 {
                        Priority::High
                    } else {
                        Priority::Normal
                    };
                    let val: u64 = adapter
                        .execute_scheduled_with_reusable_state(
                            i,
                            |_, _| RuntimeWorkRequest::foreground_query(1, 0),
                            RuntimeTaskContext::default(),
                            (TaskKey::new(i % 16), priority),
                            |msg| msg,
                            |state, _| Ok(state.unwrap_or(0).wrapping_mul(3).wrapping_add(1)),
                        )
                        .await
                        .expect("scheduled query");
                    acc = acc.wrapping_mul(131).wrapping_add(val);
                }
                acc
            })
            .expect("block_on")
    });

    bench_case("blocking_admit_uncontended_128", 5, 24, || {
        adapter
            .block_on(async {
                let mut acc = 0u64;
                for i in 0..128u64 {
                    let val: u64 = adapter
                        .execute_blocking(
                            RuntimeWorkRequest::foreground_query(1, 0),
                            RuntimeTaskContext::default(),
                            move |_| Ok::<u64, String>(i.wrapping_mul(7).wrapping_add(3)),
                        )
                        .await
                        .expect("blocking query");
                    acc = acc.wrapping_mul(131).wrapping_add(val);
                }
                acc
            })
            .expect("block_on")
    });

    bench_case("segment_read_pool_bounded_lookup_1024", 5, 64, || {
        let mut acc = 0u64;
        for step in 0..1024usize {
            let limit = NonZeroUsize::new((step % 8) + 1).expect("non-zero");
            let pool = SegmentReadPool::shared_bounded(limit).expect("pool");
            acc = acc.wrapping_add(pool.worker_count().get() as u64);
        }
        acc
    });
}
