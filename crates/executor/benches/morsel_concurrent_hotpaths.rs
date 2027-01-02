// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

use hawdb_executor::{
    admit_morsels, BoundedExecutor, MorselAdmissionRequest, MorselOutput, MorselStreamControl,
    MorselStreamResources, PipelineId, QueryMemoryClass, QueryMemoryLedger, SharedExecutorPool,
    SharedPoolMorselScheduler,
};
use std::hint::black_box;
use std::num::NonZeroUsize;
use std::time::Instant;

fn mix64(mut x: u64) -> u64 {
    x ^= x >> 30;
    x = x.wrapping_mul(0xbf58_476d_1ce4_e5b9);
    x ^= x >> 27;
    x = x.wrapping_mul(0x94d0_49bb_1331_11eb);
    x ^ (x >> 31)
}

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

fn main() {
    let inputs_1024: Vec<u64> = (0..1024u64).collect();
    let inputs_4096: Vec<u64> = (0..4096u64).collect();

    bench_case("shared_executor_pool_bounded_lookup_1024", 5, 64, || {
        let mut acc = 0u64;
        for step in 0..1024usize {
            let limit = NonZeroUsize::new((step % 8) + 1).expect("non-zero");
            let pool = SharedExecutorPool::shared_bounded(limit).expect("pool");
            acc = acc.wrapping_add(pool.worker_count() as u64);
        }
        acc
    });

    bench_case("map_ordered_1worker_1024", 5, 256, || {
        let executor = BoundedExecutor::new(NonZeroUsize::MIN);
        let out = executor.map_ordered(&inputs_1024, |v| mix64(*v));
        out.iter()
            .fold(0u64, |acc, &v| acc.wrapping_mul(31).wrapping_add(v))
    });

    bench_case("map_ordered_4workers_4096", 5, 128, || {
        let executor = BoundedExecutor::new(NonZeroUsize::new(4).expect("non-zero"));
        let out = executor.map_ordered(&inputs_4096, |v| mix64(*v));
        out.iter()
            .fold(0u64, |acc, &v| acc.wrapping_mul(31).wrapping_add(v))
    });

    let pool4 =
        SharedExecutorPool::shared_bounded(NonZeroUsize::new(4).expect("non-zero")).expect("pool");
    let scheduler = SharedPoolMorselScheduler::new(pool4);
    let admission = admit_morsels(MorselAdmissionRequest {
        pipeline_id: PipelineId(1),
        input_rows: 128 * 256,
        target_rows: NonZeroUsize::new(256).expect("non-zero"),
        requested_parallelism: NonZeroUsize::new(4).expect("non-zero"),
        bytes_per_worker: NonZeroUsize::new(4096).expect("non-zero"),
        memory_budget_bytes: NonZeroUsize::new(1024 * 1024).expect("non-zero"),
    })
    .expect("admission");
    let ledger = QueryMemoryLedger::new(NonZeroUsize::new(4 * 1024 * 1024).expect("non-zero"));
    let output_account = ledger.account(
        QueryMemoryClass::MorselOutput,
        "bench_morsel_output",
        NonZeroUsize::new(2 * 1024 * 1024).expect("non-zero"),
    );

    bench_case("morsel_ordered_4workers_128_morsels", 5, 64, || {
        let mut digest = 0u64;
        let resources = MorselStreamResources {
            task_context: None,
            output_account: &output_account,
            output_reservation_bytes: NonZeroUsize::new(2048).expect("non-zero"),
        };
        let report = scheduler
            .execute_accounted_ordered(
                &admission,
                resources,
                |morsel| {
                    let mut sum = 0u64;
                    for row in morsel.start_row..(morsel.start_row + morsel.row_count) {
                        sum = sum.wrapping_add(mix64(row as u64));
                    }
                    Ok(MorselOutput::new(sum, 64))
                },
                |morsel, value| {
                    digest = digest
                        .wrapping_mul(131)
                        .wrapping_add(morsel.ordinal.0)
                        .wrapping_add(value);
                    Ok(MorselStreamControl::Continue)
                },
            )
            .expect("morsel stream");
        black_box(report.peak_reorder_entries);
        digest
    });
}
