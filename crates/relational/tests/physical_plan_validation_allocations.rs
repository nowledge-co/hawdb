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

use hawdb_optimizer::{RelationalAccessPathDescriptor, RelationalAccessPathKind};
use hawdb_relational::physical_plan::{
    base_access_matches_descriptor, join_access_matches_descriptor, RelationalAccessCandidate,
    RelationalBaseAccess, RelationalJoinAccess, RelationalJoinAccessCandidate,
};
use hawdb_sql::SqlColumnRef;
use hawdb_storage::relational::{RelationalKey, RelationalValue};
use std::alloc::{GlobalAlloc, Layout, System};
use std::cell::Cell;
use std::collections::BTreeSet;

struct CountingAllocator;

thread_local! {
    static TRACKING: Cell<bool> = const { Cell::new(false) };
    static ALLOC_CALLS: Cell<usize> = const { Cell::new(0) };
    static ALLOC_BYTES: Cell<usize> = const { Cell::new(0) };
}

fn record_alloc(bytes: usize) {
    let _ = TRACKING.try_with(|active| {
        if active.get() {
            let _ = ALLOC_CALLS.try_with(|c| c.set(c.get().saturating_add(1)));
            let _ = ALLOC_BYTES.try_with(|b| b.set(b.get().saturating_add(bytes)));
        }
    });
}

// SAFETY: Forwards unmodified layouts and pointers to the system allocator.
// Thread-local counters do not allocate and isolate concurrent tests.
unsafe impl GlobalAlloc for CountingAllocator {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        // SAFETY: Forward original layout unchanged.
        let ptr = unsafe { System.alloc(layout) };
        if !ptr.is_null() {
            record_alloc(layout.size());
        }
        ptr
    }

    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        // SAFETY: Pointer and layout came from System.
        unsafe { System.dealloc(ptr, layout) };
    }

    unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
        // SAFETY: Forward original layout unchanged.
        let ptr = unsafe { System.alloc_zeroed(layout) };
        if !ptr.is_null() {
            record_alloc(layout.size());
        }
        ptr
    }

    unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, new_size: usize) -> *mut u8 {
        // SAFETY: Forward original pointer, layout, and requested size.
        let ptr = unsafe { System.realloc(ptr, layout, new_size) };
        if !ptr.is_null() {
            record_alloc(new_size);
        }
        ptr
    }
}

#[global_allocator]
static ALLOCATOR: CountingAllocator = CountingAllocator;

struct AllocGuard;

impl AllocGuard {
    fn start_all() -> Self {
        ALLOC_CALLS.set(0);
        ALLOC_BYTES.set(0);
        TRACKING.set(true);
        Self
    }

    fn finish(self) -> (usize, usize) {
        let stats = (ALLOC_CALLS.get(), ALLOC_BYTES.get());
        drop(self);
        stats
    }
}

impl Drop for AllocGuard {
    fn drop(&mut self) {
        TRACKING.set(false);
    }
}

fn descriptor(
    kind: RelationalAccessPathKind,
    name: &str,
    cols: &[&str],
) -> RelationalAccessPathDescriptor {
    let index_columns: Vec<String> = cols.iter().map(|c| (*c).to_string()).collect();
    let access_columns: BTreeSet<String> = index_columns.iter().cloned().collect();
    RelationalAccessPathDescriptor {
        kind,
        name: name.to_string(),
        index_columns,
        access_columns,
        equality_prefix_len: cols.len(),
        order_prefix_len: 0,
        exclusive_range: false,
        range: None,
        reverse_order: false,
        unique_point: matches!(kind, RelationalAccessPathKind::PrimaryKey),
        covering: false,
        requires_row_fetch: true,
        estimated_rows: 1,
    }
}

#[test]
fn descriptor_access_matching_is_zero_allocation() {
    let pk_base = RelationalAccessCandidate {
        descriptor: descriptor(
            RelationalAccessPathKind::PrimaryKey,
            "PRIMARY",
            &["d_w_id", "d_id"],
        ),
        access: RelationalBaseAccess::PrimaryKey(RelationalKey(vec![
            RelationalValue::BigInt(1),
            RelationalValue::BigInt(1),
        ])),
    };
    let pk_in_base = RelationalAccessCandidate {
        descriptor: {
            let mut d = descriptor(
                RelationalAccessPathKind::PrimaryKey,
                "PRIMARY",
                &["d_w_id", "d_id"],
            );
            d.unique_point = false;
            d
        },
        access: RelationalBaseAccess::PrimaryKeyIn(vec![RelationalKey(vec![
            RelationalValue::BigInt(1),
            RelationalValue::BigInt(1),
        ])]),
    };
    let col_ref = |name: &str| SqlColumnRef {
        qualifier: None,
        name: name.to_string(),
    };
    let pk_join = RelationalJoinAccessCandidate {
        descriptor: descriptor(
            RelationalAccessPathKind::PrimaryKey,
            "PRIMARY",
            &["d_w_id", "d_id"],
        ),
        access: RelationalJoinAccess::PrimaryKey(vec![
            ("d_w_id".to_string(), col_ref("d_w_id")),
            ("d_id".to_string(), col_ref("d_id")),
        ]),
    };
    let idx_join = RelationalJoinAccessCandidate {
        descriptor: descriptor(
            RelationalAccessPathKind::Index,
            "idx_dist",
            &["d_w_id", "d_id"],
        ),
        access: RelationalJoinAccess::Index {
            name: "idx_dist".to_string(),
            columns: vec![
                ("d_w_id".to_string(), col_ref("d_w_id")),
                ("d_id".to_string(), col_ref("d_id")),
            ],
        },
    };
    let guard = AllocGuard::start_all();
    assert!(base_access_matches_descriptor(&pk_base));
    assert!(base_access_matches_descriptor(&pk_in_base));
    assert!(join_access_matches_descriptor(&pk_join));
    assert!(join_access_matches_descriptor(&idx_join));
    let (calls, bytes) = guard.finish();
    assert_eq!(
        (calls, bytes),
        (0, 0),
        "descriptor matching must perform zero heap allocations, got {calls} calls ({bytes} bytes)"
    );
}

#[test]
fn physical_join_plan_validate_is_zero_allocation_and_rejects_mismatches() {
    use hawdb_expression::BindingId;
    use hawdb_optimizer::{estimate_relational_access_path_cost, RelationalOperatorId};
    use hawdb_relational::physical_plan::{
        RelationalPhysicalAccess, RelationalPhysicalJoinNode, RelationalPhysicalJoinPlan,
        RelationalPhysicalOutputBinding, RelationalPhysicalOutputSchema,
    };
    use hawdb_sql::{Expr, ExprKind, SqlJoinKind, SqlSourceLocation, SqlSourceSpan};
    use std::sync::Arc;

    let pk_base = || {
        RelationalPhysicalAccess::Base(RelationalAccessCandidate {
            descriptor: descriptor(
                RelationalAccessPathKind::PrimaryKey,
                "PRIMARY",
                &["d_w_id", "d_id"],
            ),
            access: RelationalBaseAccess::PrimaryKey(RelationalKey(vec![
                RelationalValue::BigInt(1),
                RelationalValue::BigInt(1),
            ])),
        })
    };
    let single_node = RelationalPhysicalJoinNode::relation(
        BindingId::new(0),
        "district".to_string(),
        "d".to_string(),
        pk_base(),
    );
    let cost =
        estimate_relational_access_path_cost(single_node.first_relation().access.descriptor());
    let single_plan = RelationalPhysicalJoinPlan::new(single_node, cost);

    let span = SqlSourceSpan {
        start: SqlSourceLocation { line: 1, column: 1 },
        end: SqlSourceLocation { line: 1, column: 1 },
    };
    let pred = Expr {
        kind: ExprKind::Value(hawdb_sql::SqlValue::Literal(hawdb_core::Value::Bool(true))),
        span,
    };
    let left = RelationalPhysicalJoinNode::relation(
        BindingId::new(0),
        "district".to_string(),
        "d".to_string(),
        pk_base(),
    );
    let right = RelationalPhysicalJoinNode::relation(
        BindingId::new(1),
        "warehouse".to_string(),
        "w".to_string(),
        RelationalPhysicalAccess::Probe(RelationalJoinAccessCandidate {
            descriptor: descriptor(RelationalAccessPathKind::PrimaryKey, "PRIMARY", &["w_id"]),
            access: RelationalJoinAccess::PrimaryKey(vec![(
                "w_id".to_string(),
                SqlColumnRef {
                    qualifier: Some("d".to_string()),
                    name: "d_w_id".to_string(),
                },
            )]),
        }),
    );
    let join_node = RelationalPhysicalJoinNode::join(
        RelationalOperatorId::from_plan_index(1),
        SqlJoinKind::Inner,
        vec![pred],
        left,
        right,
    )
    .unwrap();
    let join_plan = RelationalPhysicalJoinPlan::new(join_node, cost);

    let guard = AllocGuard::start_all();
    single_plan.validate().unwrap();
    join_plan.validate().unwrap();
    let (calls, bytes) = guard.finish();
    assert_eq!(
        (calls, bytes),
        (0, 0),
        "physical plan validate() must perform zero heap allocations, got {calls} calls ({bytes} bytes)"
    );

    // Corrupt single-table output schema still rejected with identical message.
    let mut bad_single = single_plan.clone();
    if let RelationalPhysicalJoinNode::Relation(rel) = &mut bad_single.root {
        rel.output_schema = RelationalPhysicalOutputSchema {
            bindings: Arc::from([RelationalPhysicalOutputBinding {
                binding: BindingId::new(0),
                table: "district".to_string(),
                qualifier: "wrong".to_string(),
            }]),
        };
    }
    let err = bad_single.root.validate().unwrap_err().to_string();
    assert!(
        err.contains("physical relation d has an inconsistent output schema"),
        "{err}"
    );

    // Corrupt join output schema (wrong binding order) still rejected.
    let mut bad_join = join_plan.clone();
    if let RelationalPhysicalJoinNode::Join { output_schema, .. } = &mut bad_join.root {
        *output_schema =
            RelationalPhysicalOutputSchema::relation(BindingId::new(0), "district", "d");
    }
    let err = bad_join.root.validate().unwrap_err().to_string();
    assert!(
        err.contains("physical join has an inconsistent output schema"),
        "{err}"
    );
}
