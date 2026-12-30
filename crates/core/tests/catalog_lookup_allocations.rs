// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

//! Verifies that `Catalog` borrowed lookups allocate zero heap bytes (#2341/#1615/#2163).

use hawdb_core::{Catalog, IndexKind, PropertyType, TableKind};
use std::alloc::{GlobalAlloc, Layout, System};
use std::cell::Cell;

struct CountingAllocator;

thread_local! {
    static TRACK: Cell<bool> = const { Cell::new(false) };
    static ALLOCS: Cell<usize> = const { Cell::new(0) };
}

// SAFETY: delegates every allocation operation directly to `std::alloc::System`
// while incrementing a thread-local counter with no re-entrant allocation.
unsafe impl GlobalAlloc for CountingAllocator {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        if TRACK.with(Cell::get) {
            ALLOCS.with(|c| c.set(c.get() + 1));
        }
        // SAFETY: forwards caller's valid `layout` directly to `System::alloc`.
        unsafe { System.alloc(layout) }
    }

    unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
        if TRACK.with(Cell::get) {
            ALLOCS.with(|c| c.set(c.get() + 1));
        }
        // SAFETY: forwards caller's valid `layout` directly to `System::alloc_zeroed`.
        unsafe { System.alloc_zeroed(layout) }
    }

    unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, new_size: usize) -> *mut u8 {
        if TRACK.with(Cell::get) {
            ALLOCS.with(|c| c.set(c.get() + 1));
        }
        // SAFETY: forwards caller's valid pointer, layout, and new size to `System::realloc`.
        unsafe { System.realloc(ptr, layout, new_size) }
    }

    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        // SAFETY: forwards caller's valid pointer and layout to `System::dealloc`.
        unsafe { System.dealloc(ptr, layout) }
    }
}

#[global_allocator]
static ALLOCATOR: CountingAllocator = CountingAllocator;

fn count_allocs<T>(f: impl FnOnce() -> T) -> (T, usize) {
    ALLOCS.with(|c| c.set(0));
    TRACK.with(|t| t.set(true));
    let out = f();
    TRACK.with(|t| t.set(false));
    (out, ALLOCS.with(Cell::get))
}

#[test]
fn catalog_borrowed_lookups_and_idempotent_creates_are_zero_allocation() {
    let mut catalog = Catalog::default();
    let label = catalog.get_or_create_label("Memory");
    let node_table = catalog.get_or_create_table(TableKind::Node, "Memory");
    let rel_table = catalog.get_or_create_table(TableKind::Relationship, "LINKS");
    let node_prop = catalog.get_or_create_property(node_table, "score", PropertyType::Int, true);
    let rel_prop = catalog.get_or_create_property(rel_table, "weight", PropertyType::Int, true);
    let idx = catalog.get_or_create_property_index_with_kind(label, "score", IndexKind::Equality);
    let constraint = catalog.get_or_create_unique_constraint(label, "score");

    let (_, allocs) = count_allocs(|| {
        for _ in 0..64 {
            assert_eq!(
                catalog.table_id(TableKind::Node, "Memory"),
                Some(node_table)
            );
            assert_eq!(
                catalog.table_id(TableKind::Relationship, "LINKS"),
                Some(rel_table)
            );
            assert_eq!(catalog.table_id(TableKind::Node, "missing_table"), None);
            assert_eq!(
                catalog.property_descriptor_id(node_table, "score"),
                Some(node_prop)
            );
            assert_eq!(
                catalog.property_descriptor_id(rel_table, "weight"),
                Some(rel_prop)
            );
            assert_eq!(catalog.property_descriptor_id(node_table, "missing"), None);
            assert_eq!(catalog.property_index_id(label, "score"), Some(idx));
            assert_eq!(
                catalog.property_index_id_with_kind(label, "score", IndexKind::Range),
                None
            );
            assert_eq!(
                catalog.get_or_create_table(TableKind::Node, "Memory"),
                node_table
            );
            assert_eq!(
                catalog.get_or_create_property(node_table, "score", PropertyType::Int, true),
                node_prop
            );
            assert_eq!(
                catalog.get_or_create_property_index_with_kind(label, "score", IndexKind::Equality),
                idx
            );
            assert_eq!(
                catalog.get_or_create_unique_constraint(label, "score"),
                constraint
            );
        }
    });
    assert_eq!(
        allocs, 0,
        "expected zero heap allocations on catalog lookups"
    );
}
