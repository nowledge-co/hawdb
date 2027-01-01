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
use crate::compile_relational_statement_sql;
use hawdb_core::Value;
use hawdb_executor::ExecutionMemoryConfig;
use hawdb_sql::{BoundPlanParamShape, RelationalPlanTemplateCache};
use hawdb_storage::relational::{
    RelationalColumnSchema, RelationalHydrationBudget, RelationalIndexReadLimits,
    RelationalMutationLimits, RelationalOverflowConfig, RelationalRowPageSnapshotReadLimits,
    RelationalScalarType, RelationalState, RelationalTransaction, RelationalWrite,
};

fn wide_limits() -> RelationalQueryLimits {
    RelationalQueryLimits {
        max_output_rows: 10_000,
        max_intermediate_rows: 10_000,
        max_output_payload_bytes: 16 * 1024 * 1024,
        max_candidate_work: 50_000,
        hydration: RelationalHydrationBudget::default(),
        index_read: RelationalIndexReadLimits::default(),
        row_read: RelationalRowPageSnapshotReadLimits::default(),
    }
}

fn pushdown_join_state() -> RelationalState {
    let mut state = RelationalState::default();
    for sql in [
        "CREATE TABLE left_t (id BIGINT PRIMARY KEY, join_key BIGINT NOT NULL, active BIGINT NOT NULL, name TEXT NOT NULL)",
        "CREATE TABLE right_t (id BIGINT PRIMARY KEY, join_key BIGINT NOT NULL, tier BIGINT NOT NULL, label TEXT)",
        "INSERT INTO left_t (id, join_key, active, name) VALUES (1, 10, 1, 'a1'), (2, 10, 0, 'a2'), (3, 20, 1, 'a3'), (4, 30, 1, 'a4')",
        "INSERT INTO right_t (id, join_key, tier, label) VALUES (101, 10, 1, 'r1'), (102, 10, 2, 'r2'), (103, 20, 1, NULL)",
    ] {
        let tx = compile_relational_statement_sql(sql, &[], &state).expect("compile sql");
        state = state
            .stage_transaction(
                tx,
                RelationalMutationLimits::default(),
                RelationalOverflowConfig::default(),
            )
            .expect("stage sql");
    }
    state
}

fn prepare_select_for_test(sql: &str, state: &RelationalState) -> PreparedRelationalSelect {
    let prepared_sql = hawdb_sql::prepare_postgres_sql(sql).expect("parse sql");
    let SqlStatement::Select(select) = prepared_sql.statement else {
        panic!("expected SELECT statement");
    };
    prepare_relational_select(
        select,
        &[],
        state,
        RelationalQueryReadModes::new(
            RelationalIndexReadMode::<crate::RelationalMaterializedReader>::Materialized,
            RelationalRowReadMode::<crate::RelationalMaterializedReader>::CanonicalMemory,
        ),
        wide_limits(),
        RelationalJoinPlanningContext::default(),
        RelationalSqlStageTimings::default(),
    )
    .expect("prepare select")
}

#[test]
fn inner_join_pushes_single_table_where_predicates_to_both_leaves() {
    let state = pushdown_join_state();
    let sql = "SELECT l.id AS lid, r.id AS rid, l.name, r.label FROM left_t l INNER JOIN right_t r ON l.join_key = r.join_key WHERE l.active = 1 AND r.tier = 1";
    let memory = ExecutionMemoryConfig::default();
    let prepared = prepare_select_for_test(sql, &state);
    let plan = prepared
        .access_plan
        .physical_join_plan()
        .expect("physical join plan");
    let mut pushed_counts = std::collections::BTreeMap::new();
    plan.root.visit_relations(&mut |relation| {
        pushed_counts.insert(relation.table.clone(), relation.pushed_predicates.len());
    });
    assert_eq!(pushed_counts.get("left_t"), Some(&1));
    assert_eq!(pushed_counts.get("right_t"), Some(&1));

    let execution = prepared
        .execution
        .admit(
            &state,
            RelationalQueryReadModes::new(
                RelationalIndexReadMode::<crate::RelationalMaterializedReader>::Materialized,
                RelationalRowReadMode::<crate::RelationalMaterializedReader>::CanonicalMemory,
            ),
            RelationalQueryResourceContext::new(
                RelationalJoinEnumerationConfig::default(),
                wide_limits(),
                &memory,
                None,
            ),
        )
        .expect("admit inner join");
    let output = execute_select(&prepared, &[], execution).expect("execute inner join");
    let mut pairs: Vec<_> = output
        .rows
        .iter()
        .map(|row| (row["lid"].clone(), row["rid"].clone()))
        .collect();
    pairs.sort();
    assert_eq!(
        pairs,
        vec![
            (Value::Int(1), Value::Int(101)),
            (Value::Int(3), Value::Int(103)),
        ]
    );
}

#[test]
fn left_join_pushes_left_where_predicate_but_never_pushes_right_side_filter() {
    let state = pushdown_join_state();
    let sql = "SELECT l.id AS lid, r.label FROM left_t l LEFT JOIN right_t r ON l.join_key = r.join_key WHERE l.active = 1 AND r.label IS NULL";
    let memory = ExecutionMemoryConfig::default();
    let prepared = prepare_select_for_test(sql, &state);
    let plan = prepared
        .access_plan
        .physical_join_plan()
        .expect("physical join plan");
    let mut pushed_counts = std::collections::BTreeMap::new();
    plan.root.visit_relations(&mut |relation| {
        pushed_counts.insert(relation.table.clone(), relation.pushed_predicates.len());
    });
    assert_eq!(pushed_counts.get("left_t"), Some(&1));
    assert_eq!(pushed_counts.get("right_t"), Some(&0));

    let execution = prepared
        .execution
        .admit(
            &state,
            RelationalQueryReadModes::new(
                RelationalIndexReadMode::<crate::RelationalMaterializedReader>::Materialized,
                RelationalRowReadMode::<crate::RelationalMaterializedReader>::CanonicalMemory,
            ),
            RelationalQueryResourceContext::new(
                RelationalJoinEnumerationConfig::default(),
                wide_limits(),
                &memory,
                None,
            ),
        )
        .expect("admit left join");
    let output = execute_select(&prepared, &[], execution).expect("execute left join");
    // l.id=3 matches r.id=103 (which has label=NULL); l.id=4 has no right match (null-extended).
    // l.id=1 matches r1/r2 (both non-null labels), and l.id=2 has active=0.
    let mut lids: Vec<_> = output.rows.iter().map(|row| row["lid"].clone()).collect();
    lids.sort();
    assert_eq!(lids, vec![Value::Int(3), Value::Int(4)]);
}

#[test]
fn cached_bound_select_reuses_plan_across_params_and_invalidates_on_ddl() {
    let mut state = RelationalState::default();
    for sql in [
        "CREATE TABLE items (id BIGINT PRIMARY KEY, name TEXT NOT NULL, amount BIGINT NOT NULL)",
        "CREATE INDEX idx_items_amount ON items (amount)",
        "INSERT INTO items (id, name, amount) VALUES (1, 'one', 100), (2, 'two', 200), (3, 'three', 150)",
    ] {
        let tx = compile_relational_statement_sql(sql, &[], &state).expect("compile setup");
        state = state
            .stage_transaction(
                tx,
                RelationalMutationLimits::default(),
                RelationalOverflowConfig::default(),
            )
            .expect("stage setup");
    }
    let cache = RelationalPlanTemplateCache::new(Some(16));
    let memory = ExecutionMemoryConfig::default();
    let sql = "SELECT * FROM items WHERE id = $1";

    let first_prepared = cache.prepare(sql).expect("prepare first");
    let first = execute_prepared_relational_query_with_resources(
        first_prepared,
        &[Value::Int(1)],
        &state,
        RelationalQueryReadModes::new(
            RelationalIndexReadMode::<crate::RelationalMaterializedReader>::Materialized,
            RelationalRowReadMode::<crate::RelationalMaterializedReader>::CanonicalMemory,
        ),
        RelationalQueryResourceContext::new(
            RelationalJoinEnumerationConfig::default(),
            wide_limits(),
            &memory,
            None,
        ),
    )
    .expect("execute first");
    assert_eq!(first.rows.len(), 1);
    assert_eq!(first.rows[0]["name"], Value::String("one".to_string()));
    assert_eq!(first.rows[0].len(), 3);

    // Second execution hits template + bound-plan cache with a different parameter value.
    let second_prepared = cache.prepare(sql).expect("prepare second");
    assert_eq!(second_prepared.parse_nanos, 0);
    assert!(second_prepared
        .bound_plan
        .as_ref()
        .expect("cached query has bound plan slot")
        .get(
            state.schema_epoch(),
            BoundPlanParamShape::from_parameters(&[Value::Int(2)]).expect("param shape"),
        )
        .is_some());
    let second = execute_prepared_relational_query_with_resources(
        second_prepared,
        &[Value::Int(2)],
        &state,
        RelationalQueryReadModes::new(
            RelationalIndexReadMode::<crate::RelationalMaterializedReader>::Materialized,
            RelationalRowReadMode::<crate::RelationalMaterializedReader>::CanonicalMemory,
        ),
        RelationalQueryResourceContext::new(
            RelationalJoinEnumerationConfig::default(),
            wide_limits(),
            &memory,
            None,
        ),
    )
    .expect("execute second");
    assert_eq!(second.rows.len(), 1);
    assert_eq!(second.rows[0]["name"], Value::String("two".to_string()));

    // ALTER TABLE ADD COLUMN bumps schema_epoch and invalidates the cached bound plan,
    // so SELECT * reflects the newly added 4th column immediately.
    let epoch_before = state.schema_epoch();
    state = state
        .stage_transaction(
            RelationalTransaction {
                writes: vec![RelationalWrite::AddColumn {
                    table: "items".to_string(),
                    column: RelationalColumnSchema {
                        name: "note".to_string(),
                        scalar_type: RelationalScalarType::Text,
                        nullable: true,
                        default: None,
                    },
                }],
            },
            RelationalMutationLimits::default(),
            RelationalOverflowConfig::default(),
        )
        .expect("alter table add column");
    assert_ne!(state.schema_epoch(), epoch_before);

    let third_prepared = cache.prepare(sql).expect("prepare third");
    let third = execute_prepared_relational_query_with_resources(
        third_prepared,
        &[Value::Int(3)],
        &state,
        RelationalQueryReadModes::new(
            RelationalIndexReadMode::<crate::RelationalMaterializedReader>::Materialized,
            RelationalRowReadMode::<crate::RelationalMaterializedReader>::CanonicalMemory,
        ),
        RelationalQueryResourceContext::new(
            RelationalJoinEnumerationConfig::default(),
            wide_limits(),
            &memory,
            None,
        ),
    )
    .expect("execute third after DDL");
    assert_eq!(third.rows.len(), 1);
    assert_eq!(third.rows[0].len(), 4);
    assert_eq!(third.rows[0]["note"], Value::Null);

    // Ordered index streaming projection also runs through BoundStreamingProjection + QueryRowsBuilder.
    let ordered_prepared = cache
        .prepare(
            "SELECT id, name, amount FROM items WHERE amount >= $1 ORDER BY amount ASC LIMIT 2",
        )
        .expect("prepare ordered");
    let ordered = execute_prepared_relational_query_with_resources(
        ordered_prepared,
        &[Value::Int(100)],
        &state,
        RelationalQueryReadModes::new(
            RelationalIndexReadMode::<crate::RelationalMaterializedReader>::Materialized,
            RelationalRowReadMode::<crate::RelationalMaterializedReader>::CanonicalMemory,
        ),
        RelationalQueryResourceContext::new(
            RelationalJoinEnumerationConfig::default(),
            wide_limits(),
            &memory,
            None,
        ),
    )
    .expect("execute ordered index projection");
    assert_eq!(ordered.rows.len(), 2);
    assert_eq!(ordered.rows[0]["id"], Value::Int(1));
    assert_eq!(ordered.rows[1]["id"], Value::Int(3));
}

#[test]
fn cached_bound_select_revalidates_octet_length_parameter_types_on_empty_and_nonempty_tables() {
    let sql = "SELECT id FROM t WHERE octet_length($1) > 0";
    let memory = ExecutionMemoryConfig::default();

    let empty_state = {
        let state = RelationalState::default();
        let tx =
            compile_relational_statement_sql("CREATE TABLE t (id BIGINT PRIMARY KEY)", &[], &state)
                .expect("compile create table");
        state
            .stage_transaction(
                tx,
                RelationalMutationLimits::default(),
                RelationalOverflowConfig::default(),
            )
            .expect("stage create table")
    };
    let nonempty_state = {
        let tx = compile_relational_statement_sql(
            "INSERT INTO t (id) VALUES (1), (2)",
            &[],
            &empty_state,
        )
        .expect("compile insert");
        empty_state
            .stage_transaction(
                tx,
                RelationalMutationLimits::default(),
                RelationalOverflowConfig::default(),
            )
            .expect("stage insert")
    };

    let run_uncached = |state: &RelationalState, params: &[Value]| {
        execute_relational_query_sql_with_runtime(
            sql,
            params,
            state,
            RelationalQueryReadModes::new(
                RelationalIndexReadMode::<crate::RelationalMaterializedReader>::Materialized,
                RelationalRowReadMode::<crate::RelationalMaterializedReader>::CanonicalMemory,
            ),
            wide_limits(),
            &memory,
            None,
        )
    };
    let run_cached =
        |cache: &RelationalPlanTemplateCache, state: &RelationalState, params: &[Value]| {
            let prepared = cache.prepare(sql).expect("prepare cached");
            execute_prepared_relational_query_with_resources(
                prepared,
                params,
                state,
                RelationalQueryReadModes::new(
                    RelationalIndexReadMode::<crate::RelationalMaterializedReader>::Materialized,
                    RelationalRowReadMode::<crate::RelationalMaterializedReader>::CanonicalMemory,
                ),
                RelationalQueryResourceContext::new(
                    RelationalJoinEnumerationConfig::default(),
                    wide_limits(),
                    &memory,
                    None,
                ),
            )
        };

    let text_param = [Value::String("hello".to_string())];
    let text_param_2 = [Value::String("world".to_string())];
    let int_param = [Value::Int(42)];
    let text_shape = BoundPlanParamShape::from_parameters(&text_param).expect("text shape");
    let int_shape = BoundPlanParamShape::from_parameters(&int_param).expect("int shape");

    for (label, state, expected_rows) in [
        ("empty", &empty_state, 0usize),
        ("nonempty", &nonempty_state, 2usize),
    ] {
        let uncached_text = run_uncached(state, &text_param).expect("uncached text succeeds");
        assert_eq!(uncached_text.rows.len(), expected_rows, "{label}");
        let uncached_int_err = run_uncached(state, &int_param)
            .expect_err("uncached integer argument to octet_length must fail");
        assert!(
            matches!(uncached_int_err, HawDBError::Semantic(_)),
            "{label}: expected semantic error, got {uncached_int_err:?}"
        );
        let uncached_missing_err = run_uncached(state, &[])
            .expect_err("uncached missing parameter to octet_length must fail");
        assert!(
            matches!(uncached_missing_err, HawDBError::Semantic(_)),
            "{label}: expected semantic error for missing param, got {uncached_missing_err:?}"
        );

        // Order 1: warm with TEXT, then run INTEGER, then missing param, then TEXT again.
        let cache = RelationalPlanTemplateCache::new(Some(16));
        let first = run_cached(&cache, state, &text_param).expect("cached text succeeds");
        assert_eq!(first.rows, uncached_text.rows, "{label}");
        let warmed = cache.prepare(sql).expect("prepare warmed");
        assert_eq!(warmed.parse_nanos, 0, "{label}");
        let slot = warmed.bound_plan.as_ref().expect("bound plan slot");
        assert!(
            slot.get(state.schema_epoch(), text_shape).is_some(),
            "{label}"
        );
        assert!(
            slot.get(state.schema_epoch(), int_shape).is_none(),
            "{label}"
        );

        let int_after_text_err = run_cached(&cache, state, &int_param)
            .expect_err("text -> integer must fail identically to uncached");
        assert_eq!(
            int_after_text_err.to_string(),
            uncached_int_err.to_string(),
            "{label}: text -> integer error mismatch"
        );
        assert!(
            matches!(int_after_text_err, HawDBError::Semantic(_)),
            "{label}: expected semantic error"
        );

        let missing_after_text_err = run_cached(&cache, state, &[])
            .expect_err("text -> missing parameter must fail identically to uncached");
        assert_eq!(
            missing_after_text_err.to_string(),
            uncached_missing_err.to_string(),
            "{label}: text -> missing param error mismatch"
        );

        // The valid TEXT bound-plan slot remains intact and hits cleanly.
        assert!(
            slot.get(state.schema_epoch(), text_shape).is_some(),
            "{label}"
        );
        let second_text = run_cached(&cache, state, &text_param_2)
            .expect("cached text hit succeeds after rejected integer");
        assert_eq!(second_text.rows, uncached_text.rows, "{label}");

        // Order 2 (reverse): INTEGER first, then TEXT, then INTEGER again.
        let reverse_cache = RelationalPlanTemplateCache::new(Some(16));
        let first_int_err = run_cached(&reverse_cache, state, &int_param)
            .expect_err("integer first must fail identically to uncached");
        assert_eq!(
            first_int_err.to_string(),
            uncached_int_err.to_string(),
            "{label}: integer -> text initial error mismatch"
        );
        let reverse_slot = reverse_cache
            .prepare(sql)
            .expect("prepare reverse")
            .bound_plan
            .expect("bound plan slot");
        assert!(
            reverse_slot.get(state.schema_epoch(), int_shape).is_none(),
            "{label}: failed bind must not populate bound plan slot"
        );

        let text_after_int =
            run_cached(&reverse_cache, state, &text_param).expect("integer -> text must succeed");
        assert_eq!(text_after_int.rows, uncached_text.rows, "{label}");
        assert!(
            reverse_slot.get(state.schema_epoch(), text_shape).is_some(),
            "{label}"
        );

        let second_int_err = run_cached(&reverse_cache, state, &int_param)
            .expect_err("integer after warmed text must still fail identically to uncached");
        assert_eq!(
            second_int_err.to_string(),
            uncached_int_err.to_string(),
            "{label}: integer -> text -> integer error mismatch"
        );
    }
}

#[test]
fn secondary_index_trailing_pk_order_streams_without_blocking_sort() {
    let mut state = RelationalState::default();
    for sql in [
        "CREATE TABLE tpcc_customer (c_w_id BIGINT, c_d_id BIGINT, c_id BIGINT, c_first TEXT NOT NULL, c_last TEXT NOT NULL, c_balance BIGINT, PRIMARY KEY (c_w_id, c_d_id, c_id))",
        "CREATE INDEX tpcc_customer_name ON tpcc_customer (c_w_id, c_d_id, c_last, c_first)",
        "INSERT INTO tpcc_customer VALUES (1, 1, 30, 'alice', 'smith', 300), (1, 1, 10, 'alice', 'smith', 100), (1, 1, 20, 'bob', 'smith', 200), (1, 1, 5, 'alice', 'smith', 50)",
        "CREATE TABLE nullable_customer (c_w_id BIGINT, c_d_id BIGINT, c_id BIGINT, c_first TEXT, c_last TEXT, PRIMARY KEY (c_w_id, c_d_id, c_id))",
        "CREATE INDEX nullable_customer_name ON nullable_customer (c_w_id, c_d_id, c_last, c_first)",
        "INSERT INTO nullable_customer VALUES (1, 1, 30, 'alice', 'smith'), (1, 1, 10, NULL, 'smith'), (1, 1, 5, 'alice', 'smith')",
        "CREATE TABLE include_customer (c_w_id BIGINT, c_d_id BIGINT, c_id BIGINT, c_first TEXT NOT NULL, c_last TEXT NOT NULL, c_balance BIGINT, PRIMARY KEY (c_w_id, c_d_id, c_id))",
        "CREATE INDEX include_customer_name ON include_customer (c_w_id, c_d_id, c_last, c_first) INCLUDE (c_balance)",
        "INSERT INTO include_customer VALUES (1, 1, 30, 'alice', 'smith', 1), (1, 1, 10, 'alice', 'smith', 100), (1, 1, 20, 'bob', 'smith', 200), (1, 1, 5, 'alice', 'smith', 50)",
    ] {
        let tx = compile_relational_statement_sql(sql, &[], &state).expect("compile setup");
        state = state
            .stage_transaction(
                tx,
                RelationalMutationLimits::default(),
                RelationalOverflowConfig::default(),
            )
            .expect("stage setup");
    }

    let memory = ExecutionMemoryConfig::default();
    let modes = || {
        RelationalQueryReadModes::new(
            RelationalIndexReadMode::<crate::RelationalMaterializedReader>::Materialized,
            RelationalRowReadMode::<crate::RelationalMaterializedReader>::CanonicalMemory,
        )
    };
    let params = [Value::Int(1), Value::Int(1), Value::String("smith".into())];

    // Covering forward secondary index scan whose ORDER BY continues into trailing PK c_id.
    let covering_sql = "SELECT c_id FROM tpcc_customer WHERE c_w_id = $1 AND c_d_id = $2 AND c_last = $3 ORDER BY c_first, c_id";
    let cache = RelationalPlanTemplateCache::new(Some(16));
    let prepared = cache.prepare(covering_sql).expect("prepare covering");
    let covering = execute_prepared_relational_query_with_resources(
        prepared,
        &params,
        &state,
        modes(),
        RelationalQueryResourceContext::new(
            RelationalJoinEnumerationConfig::default(),
            wide_limits(),
            &memory,
            None,
        ),
    )
    .expect("execute covering trailing-pk order");
    assert_eq!(covering.access_path.name, "tpcc_customer_name");
    assert!(covering.access_path.covering);
    assert!(
        covering.blocking_operator_memory_reports.is_empty(),
        "covering trailing-PK index order must stream without blocking sort"
    );
    assert_eq!(
        covering.rows.value_rows().collect::<Vec<_>>(),
        vec![
            vec![Value::Int(5)],
            vec![Value::Int(10)],
            vec![Value::Int(30)],
            vec![Value::Int(20)],
        ]
    );

    // Non-covering forward secondary index scan also streams in (c_first, c_id) order without sort.
    let non_covering_sql = "SELECT c_id, c_balance FROM tpcc_customer WHERE c_w_id = $1 AND c_d_id = $2 AND c_last = $3 ORDER BY c_first, c_id";
    let non_covering = execute_relational_query_sql_with_runtime(
        non_covering_sql,
        &params,
        &state,
        modes(),
        wide_limits(),
        &memory,
        None,
    )
    .expect("execute non-covering trailing-pk order");
    assert_eq!(non_covering.access_path.name, "tpcc_customer_name");
    assert!(!non_covering.access_path.covering);
    assert!(
        non_covering.blocking_operator_memory_reports.is_empty(),
        "non-covering trailing-PK index order must stream without blocking sort"
    );
    assert_eq!(
        non_covering.rows.value_rows().collect::<Vec<_>>(),
        vec![
            vec![Value::Int(5), Value::Int(50)],
            vec![Value::Int(10), Value::Int(100)],
            vec![Value::Int(30), Value::Int(300)],
            vec![Value::Int(20), Value::Int(200)],
        ]
    );

    // Nullable c_first with explicit NULLS FIRST streams in index order; default NULLS LAST keeps sort.
    let nulls_first = execute_relational_query_sql_with_runtime(
        "SELECT c_id FROM nullable_customer WHERE c_w_id = $1 AND c_d_id = $2 AND c_last = $3 ORDER BY c_first NULLS FIRST, c_id",
        &params,
        &state,
        modes(),
        wide_limits(),
        &memory,
        None,
    )
    .expect("execute nullable NULLS FIRST trailing-pk order");
    assert!(nulls_first.blocking_operator_memory_reports.is_empty());
    assert_eq!(
        nulls_first.rows.value_rows().collect::<Vec<_>>(),
        vec![
            vec![Value::Int(10)],
            vec![Value::Int(5)],
            vec![Value::Int(30)]
        ]
    );

    let nulls_last = execute_relational_query_sql_with_runtime(
        "SELECT c_id FROM nullable_customer WHERE c_w_id = $1 AND c_d_id = $2 AND c_last = $3 ORDER BY c_first, c_id",
        &params,
        &state,
        modes(),
        wide_limits(),
        &memory,
        None,
    )
    .expect("execute nullable NULLS LAST trailing-pk order");
    assert_eq!(
        nulls_last.rows.value_rows().collect::<Vec<_>>(),
        vec![
            vec![Value::Int(5)],
            vec![Value::Int(30)],
            vec![Value::Int(10)]
        ]
    );

    // Descending ORDER BY must not assume reversed posting PKs; ties on c_first must still sort DESC.
    let desc_sql = "SELECT c_id FROM tpcc_customer WHERE c_w_id = $1 AND c_d_id = $2 AND c_last = $3 ORDER BY c_first DESC, c_id DESC";
    let desc = execute_relational_query_sql_with_runtime(
        desc_sql,
        &params,
        &state,
        modes(),
        wide_limits(),
        &memory,
        None,
    )
    .expect("execute descending trailing-pk order");
    assert_eq!(
        desc.rows.value_rows().collect::<Vec<_>>(),
        vec![
            vec![Value::Int(20)],
            vec![Value::Int(30)],
            vec![Value::Int(10)],
            vec![Value::Int(5)],
        ]
    );

    // Indexes with INCLUDE columns physically store (index_cols..., included_cols..., pk...),
    // so ties on c_first are ordered by c_balance before c_id. Both full ORDER BY and
    // ORDER BY ... LIMIT must keep the blocking sort rather than trusting posting order.
    let include_full = execute_relational_query_sql_with_runtime(
        "SELECT c_id FROM include_customer WHERE c_w_id = $1 AND c_d_id = $2 AND c_last = $3 ORDER BY c_first, c_id",
        &params,
        &state,
        modes(),
        wide_limits(),
        &memory,
        None,
    )
    .expect("execute INCLUDE trailing-pk order");
    assert_eq!(include_full.access_path.name, "include_customer_name");
    assert_eq!(
        include_full.rows.value_rows().collect::<Vec<_>>(),
        vec![
            vec![Value::Int(5)],
            vec![Value::Int(10)],
            vec![Value::Int(30)],
            vec![Value::Int(20)],
        ]
    );

    let include_limit = execute_relational_query_sql_with_runtime(
        "SELECT c_id FROM include_customer WHERE c_w_id = $1 AND c_d_id = $2 AND c_last = $3 ORDER BY c_first, c_id LIMIT 2",
        &params,
        &state,
        modes(),
        wide_limits(),
        &memory,
        None,
    )
    .expect("execute INCLUDE trailing-pk order with LIMIT");
    assert_eq!(include_limit.access_path.name, "include_customer_name");
    assert_eq!(
        include_limit.rows.value_rows().collect::<Vec<_>>(),
        vec![vec![Value::Int(5)], vec![Value::Int(10)]]
    );

    let include_covering_limit = execute_relational_query_sql_with_runtime(
        "SELECT c_id, c_balance FROM include_customer WHERE c_w_id = $1 AND c_d_id = $2 AND c_last = $3 ORDER BY c_first, c_id LIMIT 2",
        &params,
        &state,
        modes(),
        wide_limits(),
        &memory,
        None,
    )
    .expect("execute INCLUDE covering trailing-pk order with LIMIT");
    assert_eq!(
        include_covering_limit.access_path.name,
        "include_customer_name"
    );
    assert!(include_covering_limit.access_path.covering);
    assert_eq!(
        include_covering_limit.rows.value_rows().collect::<Vec<_>>(),
        vec![
            vec![Value::Int(5), Value::Int(50)],
            vec![Value::Int(10), Value::Int(100)],
        ]
    );
}

#[test]
fn primary_key_point_fast_path_works_with_secondary_indexes_and_preserves_contradictory_where() {
    let mut state = RelationalState::default();
    for sql in [
        "CREATE TABLE accounts (w_id BIGINT, id BIGINT, tag TEXT, balance BIGINT, PRIMARY KEY (w_id, id))",
        "CREATE INDEX accounts_tag ON accounts (w_id, tag)",
        "INSERT INTO accounts VALUES (1, 10, 'a', 500), (1, 20, 'b', 900)",
    ] {
        let tx = compile_relational_statement_sql(sql, &[], &state).expect("compile setup");
        state = state
            .stage_transaction(
                tx,
                RelationalMutationLimits::default(),
                RelationalOverflowConfig::default(),
            )
            .expect("stage setup");
    }

    let memory = ExecutionMemoryConfig::default();
    let modes = || {
        RelationalQueryReadModes::new(
            RelationalIndexReadMode::<crate::RelationalMaterializedReader>::Materialized,
            RelationalRowReadMode::<crate::RelationalMaterializedReader>::CanonicalMemory,
        )
    };

    let point = execute_relational_query_sql_with_runtime(
        "SELECT balance FROM accounts WHERE w_id = $1 AND id = $2",
        &[Value::Int(1), Value::Int(10)],
        &state,
        modes(),
        wide_limits(),
        &memory,
        None,
    )
    .expect("pk point query");
    assert_eq!(
        point.access_path.kind,
        hawdb_optimizer::RelationalAccessPathKind::PrimaryKey
    );
    assert_eq!(
        point.rows.value_rows().collect::<Vec<_>>(),
        vec![vec![Value::Int(500)]]
    );

    // Contradictory equality on a PK column must still be filtered by residual evaluation.
    let contradictory = execute_relational_query_sql_with_runtime(
        "SELECT balance FROM accounts WHERE w_id = $1 AND id = $2 AND id = $3",
        &[Value::Int(1), Value::Int(10), Value::Int(20)],
        &state,
        modes(),
        wide_limits(),
        &memory,
        None,
    )
    .expect("contradictory pk point query");
    assert!(contradictory.rows.is_empty());
}
