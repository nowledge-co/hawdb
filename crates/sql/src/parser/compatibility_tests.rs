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
fn row_constructor_comparisons_preserve_fields_and_reject_arity_mismatches() {
    for sql in [
        "SELECT id FROM t WHERE (tenant, created, id) > ($1, $2, $3)",
        "SELECT id FROM t WHERE ROW(tenant, created, id) <= ROW($1, $2, $3)",
        "SELECT id FROM t WHERE ((tenant, created, id)) > ((($1, $2, $3)))",
    ] {
        let SqlStatement::Select(select) = parse_postgres_sql(sql).unwrap() else {
            panic!("expected SELECT")
        };
        let ExprKind::RowCompare { left, op, right } = select.selection.unwrap().kind else {
            panic!("expected row comparison")
        };
        assert_eq!(left.len(), 3, "{sql}");
        assert_eq!(right.len(), 3, "{sql}");
        assert!(matches!(op, SqlComparisonOp::Gt | SqlComparisonOp::Lte));
    }
    for sql in [
        "SELECT id FROM t WHERE (tenant, id) > ($1)",
        "SELECT id FROM t WHERE ROW(tenant) = ROW($1, $2)",
        "SELECT id FROM t WHERE (tenant, id) = $1",
    ] {
        let error = parse_postgres_sql(sql).unwrap_err();
        assert!(
            error.to_string().contains("row comparison"),
            "{sql}: {error}"
        );
    }
}

#[test]
fn unlogged_tables_are_rejected_without_weakening_durability() {
    let error = parse_postgres_sql("CREATE UNLOGGED TABLE t (id BIGINT)").unwrap_err();
    assert!(matches!(error, HawDBError::Semantic(_)));
    assert!(error.to_string().contains("UNLOGGED"), "{error}");
}

#[test]
fn insert_columns_preserve_quoted_identifiers_and_reject_qualified_paths() {
    let statement = parse_postgres_sql(
        r#"INSERT INTO t ("Mixed", "with.dot", Plain) VALUES (1, 2, 3) RETURNING "Mixed""#,
    )
    .unwrap();
    let SqlStatement::Insert(insert) = statement else {
        panic!("expected INSERT")
    };
    assert_eq!(insert.columns, ["Mixed", "with.dot", "plain"]);
    assert_eq!(insert.returning[0].name, "Mixed");
    let error = parse_postgres_sql("INSERT INTO t (t.id) VALUES (1)").unwrap_err();
    assert!(
        error.to_string().contains("unqualified identifiers"),
        "{error}"
    );
}

#[test]
fn like_escape_preserves_literal_semantics_without_accepting_expressions() {
    for operator in ["LIKE", "ILIKE"] {
        for (suffix, expected) in [
            ("", SqlLikeEscape::Character('\\')),
            (" ESCAPE ''", SqlLikeEscape::Disabled),
            (" ESCAPE '!'", SqlLikeEscape::Character('!')),
            (" ESCAPE '\u{e9}'", SqlLikeEscape::Character('\u{e9}')),
        ] {
            let sql = format!("SELECT id FROM t WHERE title {operator} $1{suffix}");
            let SqlStatement::Select(select) = parse_postgres_sql(&sql).unwrap() else {
                unreachable!()
            };
            let ExprKind::Like { escape, .. } = select.selection.unwrap().kind else {
                unreachable!()
            };
            assert_eq!(escape, expected, "{sql}");
        }
        for escape in ["'ab'", "1", "NULL", "$2", "escape_column", "('!')"] {
            let sql = format!("SELECT id FROM t WHERE title {operator} $1 ESCAPE {escape}");
            assert!(parse_postgres_sql(&sql).is_err(), "{sql}");
        }
    }
}

// All rejections exercise source text through the public parser. There is no
// foreign parser AST for a host to mutate or smuggle unrecognized fields into.
#[test]
fn unsupported_alias_mutation_and_ordering_syntax_is_never_executed() {
    for sql in [
        "SELECT id FROM t AS data AT position",
        "INSERT INTO t (id) OUTPUT id VALUES (1)",
        "UPDATE t SET id=1 OUTPUT id",
        "DELETE FROM t OUTPUT id",
        "INSERT ALL INTO t (id) VALUES (1) SELECT 1",
        "INSERT FIRST WHEN condition THEN INTO t (id) VALUES (1) SELECT 1",
        "INSERT INTO t (id) VALUES (1) INTO other (id) VALUES (2)",
        "INSERT INTO t (id) VALUES (1) ELSE INTO other (id) VALUES (2)",
        "SELECT id FROM t ORDER BY id USING <",
        "CREATE INDEX ix ON t (id USING <)",
        "UPDATE t SET id=1 ORDER BY id DESC",
        "SELECT id AS (a,b) FROM t",
        "INSERT INTO t (id) VALUES (1) RETURNING id AS (a,b)",
    ] {
        assert!(
            parse_postgres_sql(sql).is_err(),
            "unsupported syntax was accepted: {sql}"
        );
        assert!(
            crate::prepare_postgres_sql(sql).is_err(),
            "unsupported syntax was prepared: {sql}"
        );
    }
    for sql in [
        "SELECT id FROM t ORDER BY id DESC",
        "CREATE INDEX ix ON t (id DESC)",
    ] {
        assert!(
            parse_postgres_sql(sql).is_ok(),
            "supported ordering rejected: {sql}"
        );
    }
}

#[test]
fn create_index_preserves_where_and_rejects_other_tail_clauses() {
    let statement = parse_postgres_sql(
        "CREATE UNIQUE INDEX active_items_idx ON items (tenant_id, id) WHERE deleted_at IS NULL",
    )
    .expect("PostgreSQL partial-index syntax");
    let SqlStatement::CreateIndex(index) = statement else {
        panic!("expected CREATE INDEX");
    };
    assert!(index.unique);
    assert!(index.predicate.is_some());

    for sql in [
        "CREATE INDEX items_idx ON items (id) WHERE id > 0 INCLUDE (payload)",
        "CREATE INDEX items_idx ON items USING btree (id)",
        "CREATE INDEX items_idx ON items (id) WITH (fillfactor = 70)",
    ] {
        assert!(
            parse_postgres_sql(sql).is_err(),
            "unsupported clause: {sql}"
        );
    }
}

#[test]
fn create_index_include_preserves_payload_columns_and_rejects_other_tails() {
    let SqlStatement::CreateIndex(index) = parse_postgres_sql(
        r#"CREATE UNIQUE INDEX events_tenant ON events (tenant, sequence) INCLUDE ("Payload", checksum) WHERE tenant IS NOT NULL"#,
    )
    .unwrap()
    else {
        panic!("expected CREATE INDEX")
    };
    assert!(index.unique);
    assert!(index.predicate.is_some());
    assert_eq!(
        index
            .columns
            .iter()
            .map(|column| column.column.name.as_str())
            .collect::<Vec<_>>(),
        ["tenant", "sequence"]
    );
    assert_eq!(index.included_columns, ["Payload", "checksum"]);

    for sql in [
        "CREATE INDEX ix ON events (tenant) INCLUDE (payload) INCLUDE (checksum)",
        "CREATE INDEX ix ON events (tenant) INCLUDE (events.payload)",
        "CREATE INDEX ix ON events (tenant) WHERE tenant IS NOT NULL WHERE tenant IS NULL",
        "CREATE INDEX ix ON events USING btree (tenant)",
        "CREATE INDEX CONCURRENTLY ix ON events (tenant)",
    ] {
        assert!(parse_postgres_sql(sql).is_err(), "{sql}");
        assert!(crate::prepare_postgres_sql(sql).is_err(), "{sql}");
    }
}

#[test]
fn postgres_type_aliases_keep_main_storage_types_and_precision_bounds() {
    for (declaration, expected) in [
        ("INT", SqlDataType::BigInt),
        ("INTEGER", SqlDataType::BigInt),
        ("INT2", SqlDataType::BigInt),
        ("INT4", SqlDataType::BigInt),
        ("SMALLINT", SqlDataType::BigInt),
        ("TINYINT", SqlDataType::BigInt),
        ("FLOAT", SqlDataType::DoublePrecision),
        ("FLOAT(25)", SqlDataType::DoublePrecision),
        ("FLOAT(53)", SqlDataType::DoublePrecision),
        ("VARCHAR", SqlDataType::Text),
        ("VARCHAR(12)", SqlDataType::Text),
        ("CHARACTER VARYING", SqlDataType::Text),
        ("CHAR VARYING(12)", SqlDataType::Text),
    ] {
        let sql = format!("CREATE TABLE aliases (value {declaration})");
        let SqlStatement::CreateTable(table) = parse_postgres_sql(&sql).unwrap() else {
            panic!("expected CREATE TABLE for {declaration}");
        };
        assert_eq!(table.columns[0].data_type, expected, "{declaration}");
    }
    for declaration in [
        "REAL",
        "FLOAT4",
        "FLOAT(0)",
        "FLOAT(24)",
        "FLOAT(54)",
        "FLOAT(25.0)",
        "VARCHAR(0)",
        "VARCHAR(MAX)",
        "VARCHAR(1 CHARACTERS)",
        "VARCHAR(18446744073709551616)",
        "INT(4)",
        "CHAR(12)",
    ] {
        let sql = format!("CREATE TABLE aliases (value {declaration})");
        assert!(parse_postgres_sql(&sql).is_err(), "{declaration}");
    }
}

#[test]
fn omitted_insert_columns_preserve_values_arity_validation() {
    let SqlStatement::Insert(insert) =
        parse_postgres_sql("INSERT INTO bag VALUES (1, 'one'), (2, 'two')").unwrap()
    else {
        panic!("expected INSERT");
    };
    assert!(insert.columns.is_empty());
    assert_eq!(insert.rows.len(), 2);
    assert!(insert.rows.iter().all(|row| row.len() == 2));
    for sql in [
        "INSERT INTO bag VALUES (1, 'one'), (2)",
        "INSERT INTO bag (id) VALUES (1, 'one')",
        "INSERT INTO bag (id, label) VALUES (1)",
    ] {
        let error = parse_postgres_sql(sql).unwrap_err();
        assert!(error.to_string().contains("equal length"), "{sql}: {error}");
    }
}

#[test]
fn parenthesized_scalar_arguments_keep_column_and_aggregate_semantics() {
    for sql in [
        "SELECT ((value)) FROM items",
        "SELECT COUNT(DISTINCT ((items.value))) FROM items",
    ] {
        assert!(parse_postgres_sql(sql).is_ok(), "{sql}");
    }
}

#[test]
fn bulk_values_fit_the_active_composite_lock_workload_without_raising_peg_limits() {
    for literal in ["1", "FALSE", "NULL", "-1", "'value'", "$1"] {
        let row = format!("({literal},{literal},{literal},{literal},{literal})");
        let sql = format!(
            "INSERT INTO bulk (a,b,c,d,e) VALUES {}",
            vec![row; 5001].join(",")
        );
        let SqlStatement::Insert(insert) = parse_postgres_sql(&sql).unwrap() else {
            panic!("expected INSERT");
        };
        assert_eq!(insert.rows.len(), 5001, "{literal}");
        assert!(insert.rows.iter().all(|row| row.len() == 5), "{literal}");
    }
    for (sql, expected) in [
        ("INSERT INTO bulk VALUES (1 + 2)", Value::Int(3)),
        ("INSERT INTO bulk VALUES (-NULL)", Value::Null),
    ] {
        let SqlStatement::Insert(insert) = parse_postgres_sql(sql).unwrap() else {
            panic!("expected INSERT");
        };
        assert_eq!(insert.rows.len(), 1);
        assert_eq!(insert.rows[0].len(), 1);
        assert_eq!(
            hawdb_expression::sql::bind_sql_value(&insert.rows[0][0], &[]).unwrap(),
            expected
        );
    }
    {
        let sql = "INSERT INTO bulk VALUES (upper('value'))";
        assert!(
            matches!(parse_postgres_sql(sql), Err(HawDBError::Semantic(_))),
            "{sql}"
        );
    }
}

#[test]
fn named_primary_and_foreign_key_constraints_keep_names_and_reject_unsupported_forms() {
    let sql = "CREATE TABLE orders (
        w_id BIGINT,
        o_id BIGINT,
        c_id BIGINT,
        CONSTRAINT pk_orders PRIMARY KEY (w_id, o_id),
        CONSTRAINT fk_orders_customer FOREIGN KEY (w_id, c_id) REFERENCES customer (w_id, c_id)
    )";
    let SqlStatement::CreateTable(table) = parse_postgres_sql(sql).unwrap() else {
        panic!("expected CREATE TABLE");
    };
    assert_eq!(table.constraints.len(), 2);
    assert!(matches!(
        &table.constraints[0],
        crate::ast::SqlTableConstraint::Named { name, constraint }
            if name == "pk_orders"
                && matches!(
                    constraint.as_ref(),
                    crate::ast::SqlTableConstraint::PrimaryKey(columns)
                        if columns == &["w_id".to_string(), "o_id".to_string()]
                )
    ));
    assert!(matches!(
        &table.constraints[1],
        crate::ast::SqlTableConstraint::Named { name, constraint }
            if name == "fk_orders_customer"
                && matches!(
                    constraint.as_ref(),
                    crate::ast::SqlTableConstraint::ForeignKey { columns, reference }
                        if columns == &["w_id".to_string(), "c_id".to_string()]
                            && reference.table.name == "customer"
                )
    ));

    let col_sql = "CREATE TABLE items (
        id BIGINT CONSTRAINT pk_item PRIMARY KEY,
        parent_id BIGINT CONSTRAINT fk_item_parent REFERENCES parent (id)
    )";
    let SqlStatement::CreateTable(col_table) = parse_postgres_sql(col_sql).unwrap() else {
        panic!("expected CREATE TABLE");
    };
    assert!(!col_table.columns[0].nullable);
    assert_eq!(col_table.constraints.len(), 2);
    assert!(matches!(
        &col_table.constraints[0],
        crate::ast::SqlTableConstraint::Named { name, constraint }
            if name == "pk_item"
                && matches!(
                    constraint.as_ref(),
                    crate::ast::SqlTableConstraint::PrimaryKey(columns)
                        if columns == &["id".to_string()]
                )
    ));
    assert!(matches!(
        &col_table.constraints[1],
        crate::ast::SqlTableConstraint::Named { name, constraint }
            if name == "fk_item_parent"
                && matches!(
                    constraint.as_ref(),
                    crate::ast::SqlTableConstraint::ForeignKey { columns, reference }
                        if columns == &["parent_id".to_string()]
                            && reference.table.name == "parent"
                )
    ));

    for (bad_sql, needle) in [
        (
            r#"CREATE TABLE t (id BIGINT, CONSTRAINT "" PRIMARY KEY (id))"#,
            "constraint name must not be empty",
        ),
        (
            "CREATE TABLE t (id BIGINT, CONSTRAINT u_id UNIQUE (id))",
            "named UNIQUE constraint 'u_id'",
        ),
        (
            "CREATE TABLE t (id BIGINT, CONSTRAINT c_pos CHECK (id > 0))",
            "CHECK and inline index constraint 'c_pos'",
        ),
        (
            "CREATE TABLE t (id BIGINT CONSTRAINT nn_id NOT NULL)",
            "named column constraint 'nn_id'",
        ),
    ] {
        let err = parse_postgres_sql(bad_sql).unwrap_err();
        assert!(
            err.to_string().contains(needle),
            "sql={bad_sql}, err={err}"
        );
    }
}
