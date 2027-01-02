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

#[test]
fn relational_ddl_accepts_no_primary_key_and_rejects_duplicate_declarations() {
    let missing = hawdb_sql::prepare_postgres_sql(
        "CREATE TABLE documents (id TEXT NOT NULL, payload TEXT NOT NULL)",
    )
    .expect("valid PostgreSQL syntax");
    let compiled = compile_schema_statement(&missing.statement, &RelationalState::default())
        .expect("tables without a declared primary key use a hidden handle");
    let RelationalWrite::CreateTable(schema) = &compiled[0] else {
        panic!("expected table");
    };
    assert!(schema.primary_key.is_empty());
    assert_eq!(schema.columns.len(), 2);

    let duplicate = hawdb_sql::prepare_postgres_sql(
        "CREATE TABLE documents (tenant_id TEXT PRIMARY KEY, id TEXT PRIMARY KEY)",
    )
    .expect("parser preserves duplicate declarations for semantic validation");
    let error = compile_schema_statement(&duplicate.statement, &RelationalState::default())
        .expect_err("multiple primary-key declarations must be rejected");
    assert_eq!(
        error,
        HawDBError::Semantic("table declares more than one primary key".to_string())
    );
}

#[test]
fn table_level_composite_primary_key_is_not_nullable() {
    let prepared = hawdb_sql::prepare_postgres_sql(
        "CREATE TABLE documents (tenant_id TEXT, id TEXT, payload TEXT, \
         PRIMARY KEY (tenant_id, id))",
    )
    .expect("valid composite primary key");
    let writes = compile_schema_statement(&prepared.statement, &RelationalState::default())
        .expect("compiled schema");
    let [RelationalWrite::CreateTable(schema)] = writes.as_slice() else {
        panic!("expected one CREATE TABLE write");
    };

    assert_eq!(schema.primary_key, ["tenant_id", "id"]);
    assert!(!schema.columns[0].nullable);
    assert!(!schema.columns[1].nullable);
    assert!(schema.columns[2].nullable);
}

fn state() -> RelationalState {
    let empty = RelationalState::default();
    let transaction = compile_relational_statement_sql(
        "CREATE TABLE items (id BIGINT PRIMARY KEY, counter BIGINT NOT NULL DEFAULT 0, owner_id UUID, body BYTEA)",
        &[],
        &empty,
    )
    .unwrap();
    empty
        .stage_transaction(transaction, Default::default(), Default::default())
        .unwrap()
}

#[test]
fn schema_and_index_compilation_need_no_database_runtime() {
    let state = state();
    let schema = state.table_schema("items").unwrap();
    assert_eq!(schema.primary_key, ["id"]);
    assert!(!schema.columns[0].nullable);
    assert_eq!(schema.columns[2].scalar_type, RelationalScalarType::Uuid);
    assert_eq!(schema.columns[3].scalar_type, RelationalScalarType::Bytea);
    assert_eq!(
        compile_relational_statement_sql(
            "CREATE INDEX counter_idx ON items (counter, id)",
            &[],
            &state
        )
        .unwrap()
        .writes,
        [RelationalWrite::CreateIndex {
            table: "items".into(),
            index: RelationalIndexSchema {
                name: "counter_idx".into(),
                columns: vec!["counter".into(), "id".into()],
                included_columns: Vec::new(),
                unique: false,
                predicate: None,
            },
        }],
    );
    assert_eq!(
        compile_relational_statement_sql(
            "CREATE UNIQUE INDEX owner_idx ON items (owner_id) INCLUDE (counter, body)",
            &[],
            &state
        )
        .unwrap()
        .writes,
        [RelationalWrite::CreateIndex {
            table: "items".into(),
            index: RelationalIndexSchema {
                predicate: None,
                name: "owner_idx".into(),
                columns: vec!["owner_id".into()],
                included_columns: vec!["counter".into(), "body".into()],
                unique: true,
            },
        }],
    );
    let alter = compile_relational_statement_sql(
        "ALTER TABLE items ADD COLUMN label TEXT DEFAULT 'new'",
        &[],
        &state,
    )
    .unwrap();
    assert!(
        matches!(&alter.writes[..], [RelationalWrite::AddColumn { table, column }]
        if table == "items" && column.name == "label" && column.scalar_type == RelationalScalarType::Text)
    );
}

#[test]
fn partial_index_compilation_binds_a_deterministic_row_predicate() {
    let state = state();
    let transaction = compile_relational_statement_sql(
        "CREATE UNIQUE INDEX active_counter_idx ON items (counter) WHERE counter >= 0 AND owner_id IS NOT NULL",
        &[],
        &state,
    )
    .expect("compile partial index");
    let [RelationalWrite::CreateIndex { index, .. }] = transaction.writes.as_slice() else {
        panic!("expected CREATE INDEX write");
    };
    assert!(index.unique);
    assert!(matches!(
        index.predicate,
        Some(RelationalPredicate::And(_, _))
    ));

    let ordered = compile_relational_statement_sql(
        "CREATE INDEX ordered_counter_idx ON items (counter DESC)",
        &[],
        &state,
    )
    .expect_err("unsupported index ordering must not be discarded");
    assert!(ordered.to_string().contains("ordering and NULLS"));

    let expression = compile_relational_statement_sql(
        "CREATE INDEX expression_counter_idx ON items (counter) WHERE counter + 1 > 2",
        &[],
        &state,
    )
    .expect_err("partial-index arithmetic is outside the deterministic subset");
    assert!(expression.to_string().contains("partial-index predicates"));

    let binary = compile_relational_statement_sql(
        "CREATE INDEX binary_body_idx ON items (counter) WHERE body = 'raw'",
        &[],
        &state,
    )
    .expect_err("BYTEA comparison literals are outside the durable subset");
    let binary = binary.to_string();
    assert!(binary.contains("partial-index predicates"), "{binary}");

    for sql in [
        "CREATE INDEX parameterized_idx ON items (counter) WHERE counter > $1",
        "CREATE INDEX cross_column_idx ON items (counter) WHERE counter > id",
    ] {
        assert!(
            compile_relational_statement_sql(sql, &[], &state).is_err(),
            "unsupported predicate must be rejected: {sql}"
        );
    }
}

#[test]
fn foreign_key_binding_ignores_partial_unique_indexes() {
    let state = RelationalState::default()
        .stage_transaction(
            RelationalTransaction {
                writes: vec![RelationalWrite::CreateTable(RelationalTableSchema {
                    materialized_view: None,
                    name: "parents".into(),
                    columns: vec![
                        RelationalColumnSchema {
                            name: "id".into(),
                            scalar_type: RelationalScalarType::BigInt,
                            nullable: false,
                            default: None,
                        },
                        RelationalColumnSchema {
                            name: "a".into(),
                            scalar_type: RelationalScalarType::BigInt,
                            nullable: false,
                            default: None,
                        },
                        RelationalColumnSchema {
                            name: "b".into(),
                            scalar_type: RelationalScalarType::BigInt,
                            nullable: false,
                            default: None,
                        },
                    ],
                    primary_key: vec!["id".into()],
                    unique_constraints: Vec::new(),
                    foreign_keys: Vec::new(),
                    indexes: vec![
                        RelationalIndexSchema {
                            included_columns: Vec::new(),
                            name: "partial_b_a".into(),
                            columns: vec!["b".into(), "a".into()],
                            unique: true,
                            predicate: Some(RelationalPredicate::Compare {
                                column: "id".into(),
                                op: RelationalComparisonOp::Gt,
                                value: RelationalValue::BigInt(0),
                            }),
                        },
                        RelationalIndexSchema {
                            included_columns: Vec::new(),
                            name: "full_a_b".into(),
                            columns: vec!["a".into(), "b".into()],
                            unique: true,
                            predicate: None,
                        },
                    ],
                })],
            },
            Default::default(),
            Default::default(),
        )
        .unwrap();

    let transaction = compile_relational_statement_sql(
        "CREATE TABLE children (id BIGINT PRIMARY KEY, x BIGINT NOT NULL, y BIGINT NOT NULL, FOREIGN KEY (x, y) REFERENCES parents (a, b))",
        &[],
        &state,
    )
    .unwrap();
    let [RelationalWrite::CreateTable(schema)] = transaction.writes.as_slice() else {
        panic!("expected child table")
    };
    assert_eq!(schema.foreign_keys[0].columns, ["x", "y"]);
    assert_eq!(schema.foreign_keys[0].referenced_columns, ["a", "b"]);
}

#[test]
fn named_pk_and_fk_constraints_report_names_in_ddl_errors_and_reject_duplicates() {
    let state = state();
    let tx = compile_relational_statement_sql(
        "CREATE TABLE orders (
            w_id BIGINT,
            o_id BIGINT,
            item_id BIGINT,
            CONSTRAINT pk_orders PRIMARY KEY (w_id, o_id),
            CONSTRAINT fk_orders_item FOREIGN KEY (item_id) REFERENCES items (id)
        )",
        &[],
        &state,
    )
    .unwrap();
    let [RelationalWrite::CreateTable(schema)] = tx.writes.as_slice() else {
        panic!("expected CREATE TABLE")
    };
    assert_eq!(schema.primary_key, ["w_id", "o_id"]);
    assert_eq!(schema.foreign_keys.len(), 1);
    assert_eq!(schema.foreign_keys[0].referenced_table, "items");

    for (sql, needle) in [
        (
            "CREATE TABLE t (a BIGINT, b BIGINT, CONSTRAINT pk_t PRIMARY KEY (a), CONSTRAINT pk_t FOREIGN KEY (b) REFERENCES items (id))",
            "duplicate constraint name 'pk_t'",
        ),
        (
            "CREATE TABLE t (a BIGINT, CONSTRAINT pk_bad PRIMARY KEY (missing))",
            "primary key constraint 'pk_bad'",
        ),
        (
            "CREATE TABLE t (a BIGINT CONSTRAINT pk_one PRIMARY KEY, b BIGINT, CONSTRAINT pk_two PRIMARY KEY (b))",
            "constraint 'pk_two'",
        ),
        (
            "CREATE TABLE t (a BIGINT PRIMARY KEY, b BIGINT, CONSTRAINT fk_missing FOREIGN KEY (b) REFERENCES nope (id))",
            "foreign key constraint 'fk_missing'",
        ),
        (
            "CREATE TABLE t (a BIGINT PRIMARY KEY, b BIGINT, CONSTRAINT fk_arity FOREIGN KEY (a, b) REFERENCES items (id))",
            "foreign key constraint 'fk_arity'",
        ),
        (
            "CREATE TABLE t (a BIGINT PRIMARY KEY, b BIGINT, CONSTRAINT fk_nonuniq FOREIGN KEY (b) REFERENCES items (name))",
            "foreign key constraint 'fk_nonuniq'",
        ),
        (
            "CREATE TABLE t (a BIGINT PRIMARY KEY, b BIGINT CONSTRAINT fk_col_missing REFERENCES nope (id))",
            "foreign key constraint 'fk_col_missing'",
        ),
    ] {
        let err = compile_relational_statement_sql(sql, &[], &state).unwrap_err();
        assert!(err.to_string().contains(needle), "sql={sql}, err={err}");
    }
}

#[test]
fn returning_and_scalar_binding_stay_compilation_only() {
    let state = state();
    let id = hawdb_core::Uuid::parse_str("018f4e6a-7c1b-7cc8-8f4d-1234567890ab").unwrap();
    let compiled = compile_relational_statement_sql_with_result(
        "INSERT INTO items (body, owner_id, id) VALUES ($1, $2, $3) RETURNING id, owner_id",
        &[
            Value::Binary(vec![0, 128, 255]),
            Value::String(id.to_string()),
            Value::Int(42),
        ],
        &state,
    )
    .unwrap();
    assert_eq!(
        compiled.transaction.writes,
        [RelationalWrite::Insert {
            table: "items".into(),
            rows: vec![RelationalRow::new(vec![
                RelationalValue::BigInt(42),
                RelationalValue::BigInt(0),
                RelationalValue::Uuid(id),
                RelationalValue::Bytea(vec![0, 128, 255]),
            ])],
            mode: RelationalInsertMode::Error,
        }]
    );
    let returning = compiled.returning.unwrap();
    assert_eq!(returning.table, "items");
    assert_eq!(returning.columns, ["id", "owner_id"]);
    assert_eq!(state.materialized_row_count(), 0);
}

#[test]
fn invalid_schema_and_mutation_shapes_keep_the_existing_errors() {
    let state = state();
    for (sql, parameters, message) in [
        ("INSERT INTO items (id) VALUES ($1)", vec![], "requires 1 parameters"),
        ("INSERT INTO items (id, id) VALUES (1, 2)", vec![], "specified more than once"),
        ("INSERT INTO items (id, owner_id) VALUES (1, 'invalid')", vec![], "invalid UUID"),
        ("UPDATE items SET counter = 1", vec![], "unbounded relational UPDATE"),
        ("DELETE FROM items", vec![], "unbounded relational DELETE"),
        ("DELETE FROM items WHERE other.id = 1", vec![], "unknown qualifier"),
        ("UPDATE items SET missing = 1 WHERE id = 1", vec![], "has no column missing"),
        ("CREATE TABLE IF NOT EXISTS t (id BIGINT PRIMARY KEY)", vec![], "must not hide drift"),
        ("INSERT INTO items (id) VALUES (1) ON CONFLICT (id) DO UPDATE SET counter = 1 RETURNING missing", vec![], "has no column missing"),
    ] {
        let error = compile_relational_statement_sql(sql, &parameters, &state).unwrap_err();
        assert!(error.to_string().contains(message), "{sql}: {error}");
    }
    assert_eq!(state.materialized_row_count(), 0);
}

fn campaign(cases: usize) {
    let state = state();
    let insert =
        hawdb_sql::prepare_postgres_sql("INSERT INTO items (body, id) VALUES ($1, $2)").unwrap();
    let update =
        hawdb_sql::prepare_postgres_sql("UPDATE items SET counter = counter + $1 WHERE id = $2")
            .unwrap();
    let delete = hawdb_sql::prepare_postgres_sql("DELETE FROM items WHERE id = $1").unwrap();
    let mut seed = 0x418_d01d_21a1_u64;
    for case in 0..cases {
        seed ^= seed << 13;
        seed ^= seed >> 7;
        seed ^= seed << 17;
        let id = match case % 8 {
            0 => i64::MIN,
            1 => i64::MAX,
            _ => seed as i64,
        };
        let delta = (seed.rotate_left(17) as i64) / 2;
        let payload = seed.to_le_bytes().to_vec();
        let expected_row = RelationalRow::new(vec![
            RelationalValue::BigInt(id),
            RelationalValue::BigInt(0),
            RelationalValue::Null,
            RelationalValue::Bytea(payload.clone()),
        ]);
        let actual = compile_prepared_relational_statement_with_result(
            &insert,
            &[Value::Binary(payload), Value::Int(id)],
            &state,
        )
        .unwrap();
        assert_eq!(
            actual.transaction.writes,
            [RelationalWrite::Insert {
                table: "items".into(),
                rows: vec![expected_row],
                mode: RelationalInsertMode::Error,
            }],
            "case {case}"
        );
        let predicate = RelationalPredicate::Compare {
            column: "id".into(),
            op: RelationalComparisonOp::Eq,
            value: RelationalValue::BigInt(id),
        };
        let updated = compile_prepared_relational_statement_with_result(
            &update,
            &[Value::Int(delta), Value::Int(id)],
            &state,
        )
        .unwrap();
        assert_eq!(
            updated.transaction.writes,
            [RelationalWrite::UpdateWhere {
                table: "items".into(),
                assignments: vec![RelationalUpdateAssignment {
                    column: "counter".into(),
                    value: RelationalUpdateValue::Numeric(
                        hawdb_storage::relational::RelationalNumericExpression::Binary {
                            left: Box::new(
                                hawdb_storage::relational::RelationalNumericExpression::Column(
                                    "counter".into()
                                )
                            ),
                            op: hawdb_core::numeric::NumericBinaryOp::Add,
                            right: Box::new(
                                hawdb_storage::relational::RelationalNumericExpression::Value(
                                    RelationalValue::BigInt(delta)
                                )
                            ),
                        }
                    ),
                }],
                predicate: predicate.clone(),
            }],
            "case {case}"
        );
        let deleted =
            compile_prepared_relational_statement_with_result(&delete, &[Value::Int(id)], &state)
                .unwrap();
        assert_eq!(
            deleted.transaction.writes,
            [RelationalWrite::DeleteWhere {
                table: "items".into(),
                predicate,
            }],
            "case {case}"
        );
    }
    assert_eq!(state.materialized_row_count(), 0);
    println!("relational statement differential cases: {cases}");
}

#[test]
fn prepared_mutations_bind_current_schema_parameters_and_returning() {
    let state = state();
    let prepared =
        hawdb_sql::prepare_postgres_sql("INSERT INTO items (id) VALUES ($1) RETURNING id").unwrap();
    let alter = compile_relational_statement_sql(
        "ALTER TABLE items ADD COLUMN label TEXT DEFAULT 'new'",
        &[],
        &state,
    )
    .unwrap();
    let extended = state
        .stage_transaction(alter, Default::default(), Default::default())
        .unwrap();
    for (current, id, expected_columns) in [(&state, 1, 4), (&extended, 42, 5)] {
        let compiled = compile_prepared_relational_statement_with_result(
            &prepared,
            &[Value::Int(id)],
            current,
        )
        .unwrap();
        let [RelationalWrite::Insert { rows, .. }] = compiled.transaction.writes.as_slice() else {
            panic!("expected one INSERT");
        };
        assert_eq!(rows[0].values().len(), expected_columns);
        assert_eq!(rows[0].values()[0], RelationalValue::BigInt(id));
        if expected_columns == 5 {
            assert_eq!(rows[0].values()[4], RelationalValue::Text("new".into()));
        }
        assert_eq!(compiled.returning.unwrap().columns, ["id"]);
        assert_eq!(current.materialized_row_count(), 0);
    }
    assert!(compile_prepared_relational_statement_with_result(
        &prepared,
        &[Value::Int(1)],
        &RelationalState::default(),
    )
    .unwrap_err()
    .to_string()
    .contains("unknown relational table items"));
    for current in [&state, &RelationalState::default()] {
        assert!(
            compile_prepared_relational_statement_with_result(&prepared, &[], current)
                .unwrap_err()
                .to_string()
                .contains("requires 1 parameters")
        );
    }
}

#[test]
fn data_modifying_ctes_preserve_source_order_visibility() {
    let state = state();
    let forward = hawdb_sql::prepare_postgres_sql(
        "WITH before AS (SELECT id FROM changed), \
         changed AS (UPDATE items SET counter = 1 WHERE id = 1 RETURNING id) \
         SELECT id FROM before",
    )
    .unwrap();
    let error = compile_prepared_data_modifying_cte_query(&forward, &[], &state).unwrap_err();
    assert_eq!(
        error,
        HawDBError::Semantic(
            "common table expression before cannot reference later data-modifying CTE changed"
                .into()
        )
    );

    let ordered = hawdb_sql::prepare_postgres_sql(
        "WITH changed AS (UPDATE items SET counter = 1 WHERE id = 1 RETURNING id), \
         after AS (SELECT id FROM changed) SELECT id FROM after",
    )
    .unwrap();
    let compiled = compile_prepared_data_modifying_cte_query(&ordered, &[], &state)
        .unwrap()
        .expect("data-modifying CTE plan");
    assert_eq!(compiled.ctes.len(), 1);
    assert_eq!(compiled.ctes[0].name, "changed");
    assert_eq!(compiled.query.with.len(), 1);
    assert_eq!(compiled.query.with[0].name, "after");
}

#[test]
fn statement_compilation_differential_smoke() {
    campaign(16);
}

#[test]
#[ignore = "explicit local statement compilation fuzz campaign"]
fn statement_compilation_differential_campaign() {
    campaign(256);
}
