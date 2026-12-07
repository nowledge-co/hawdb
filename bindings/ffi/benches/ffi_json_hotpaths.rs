// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

use std::ffi::c_char;
use std::hint::black_box;
use std::ptr;
use std::time::Instant;

use hawdb_ffi as ffi;

fn fnv1a(bytes: &[u8]) -> u64 {
    let mut hash = 0xcbf2_9ce4_8422_2325u64;
    for &b in bytes {
        hash ^= u64::from(b);
        hash = hash.wrapping_mul(0x0100_0000_01b3);
    }
    hash
}

fn empty_buf() -> ffi::HawdbBuffer {
    ffi::HawdbBuffer {
        ptr: ptr::null_mut(),
        len: 0,
    }
}

fn run_query(db: *mut ffi::HawdbDatabase, sql: bool, stmt: &str, params: &str) -> u64 {
    let mut out = empty_buf();
    let mut err = empty_buf();
    let ok = unsafe {
        if sql {
            ffi::hawdb_query_sql(
                db,
                stmt.as_ptr().cast::<c_char>(),
                stmt.len(),
                params.as_ptr().cast::<c_char>(),
                params.len(),
                &mut out,
                &mut err,
            )
        } else {
            ffi::hawdb_query(
                db,
                stmt.as_ptr().cast::<c_char>(),
                stmt.len(),
                params.as_ptr().cast::<c_char>(),
                params.len(),
                &mut out,
                &mut err,
            )
        }
    };
    if !ok {
        let msg = if !err.ptr.is_null() {
            let slice = unsafe { std::slice::from_raw_parts(err.ptr.cast::<u8>(), err.len) };
            String::from_utf8_lossy(slice).into_owned()
        } else {
            "unknown error".to_string()
        };
        unsafe {
            ffi::hawdb_buffer_free(&mut out);
            ffi::hawdb_buffer_free(&mut err);
        }
        panic!("FFI query failed ({stmt}): {msg}");
    }
    let slice = unsafe { std::slice::from_raw_parts(out.ptr.cast::<u8>(), out.len) };
    let digest = fnv1a(slice);
    unsafe {
        ffi::hawdb_buffer_free(&mut out);
        ffi::hawdb_buffer_free(&mut err);
    }
    digest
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
    let mut err = empty_buf();
    let db = unsafe { ffi::hawdb_open_in_memory(&mut err) };
    assert!(!db.is_null(), "open_in_memory failed");
    unsafe { ffi::hawdb_buffer_free(&mut err) };

    run_query(
        db,
        true,
        "CREATE TABLE items (id BIGINT PRIMARY KEY, name TEXT, score DOUBLE PRECISION, tag TEXT)",
        "[]",
    );
    for i in 0..500i64 {
        let params = format!(
            "[{i},\"item_payload_name_{i:04}\",{}.25,\"cat_{}\"]",
            i,
            i % 16
        );
        run_query(
            db,
            true,
            "INSERT INTO items (id, name, score, tag) VALUES ($1, $2, $3, $4)",
            &params,
        );
    }

    bench_case("ffi_sql_select_500_rows_json", 5, 48, || {
        run_query(
            db,
            true,
            "SELECT id, name, score, tag FROM items ORDER BY id",
            "[]",
        )
    });

    let rich_params = r#"{"id":9223372036854775807,"title":"hello_world_param","tags":["alpha","beta","gamma","delta"],"meta":{"author":"hawdb","region":"us-west-2","note":"plain text"},"raw":{"$binary":"AAECAwQFBgcICQoLDA0ODw=="}}"#;
    bench_case("ffi_cypher_rich_params_echo_64x", 5, 24, || {
        let mut acc = 0u64;
        for _ in 0..64 {
            acc ^= run_query(
                db,
                false,
                "UNWIND [1] AS s RETURN $id AS id, $title AS title, $tags AS tags, $meta AS meta, $raw AS raw",
                rich_params,
            );
        }
        acc
    });

    unsafe { ffi::hawdb_close(db) };
}
