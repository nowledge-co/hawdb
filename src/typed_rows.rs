// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

//! Owned projections over the existing SQL and Cypher result formats.
//! Schema binding runs once per result, including results without rows.
//!
//! ```
//! use hawdb::{impl_from_row, FromRow, QueryRows, Result};
//!
//! struct Header { id: String, latest: Option<bool> }
//! impl_from_row!(Header { id, latest });
//!
//! fn headers(rows: &QueryRows) -> Result<Vec<Header>> {
//!     Header::collect_rows(rows)
//! }
//! ```

use crate::{HawDBError, QueryRowRef, QueryRows, QuerySchema, Result, Value};

/// Resolve column positions once, then decode rows without name lookups.
/// Implement manually for custom projections or use [`crate::impl_from_row!`].
pub trait FromRow: Sized {
    fn bind(schema: &QuerySchema) -> Result<impl Fn(QueryRowRef<'_>) -> Result<Self>>;

    fn collect_rows(rows: &QueryRows) -> Result<Vec<Self>> {
        let decode = Self::bind(rows.schema())?;
        rows.iter().map(decode).collect()
    }
}

/// Strict scalar decoding. NULL is accepted only by Option or raw Value.
pub trait FromColumn: Sized {
    fn from_column(value: &Value, column: &str) -> Result<Self>;
}

impl FromColumn for Value {
    fn from_column(value: &Value, _: &str) -> Result<Self> {
        Ok(value.clone())
    }
}

impl<T: FromColumn> FromColumn for Option<T> {
    fn from_column(value: &Value, column: &str) -> Result<Self> {
        match value {
            Value::Null => Ok(None),
            other => T::from_column(other, column).map(Some),
        }
    }
}

macro_rules! scalar {
    ($ty:ty, $variant:ident) => {
        impl FromColumn for $ty {
            fn from_column(value: &Value, column: &str) -> Result<Self> {
                match value {
                    Value::$variant(inner) => Ok(inner.to_owned()),
                    _ => Err(HawDBError::Execution(format!(
                        "column {column} expected {}",
                        stringify!($variant)
                    ))),
                }
            }
        }
    };
}

scalar!(String, String);
scalar!(bool, Bool);
scalar!(i64, Int);
scalar!(f64, Float);
scalar!(Vec<u8>, Binary);

/// Implement [`FromRow`] for a struct using the named result columns.
/// Column order is immaterial. Use a query alias to rename a field.
/// Missing columns and incompatible values fail the complete projection.
#[macro_export]
macro_rules! impl_from_row {
    ($ty:ty { $($field:ident),+ $(,)? }) => {
        impl $crate::FromRow for $ty {
            fn bind(schema: &$crate::QuerySchema) -> $crate::Result<impl Fn($crate::QueryRowRef<'_>) -> $crate::Result<Self>> {
                $(let $field = schema.position(stringify!($field)).ok_or_else(||
                    $crate::HawDBError::Execution(concat!("missing result column ", stringify!($field)).into())
                )?;)+
                Ok(move |row: $crate::QueryRowRef<'_>| Ok(Self {
                    $($field: $crate::FromColumn::from_column(
                        row.value($field).ok_or_else(|| $crate::HawDBError::Execution(
                            concat!("missing row value ", stringify!($field)).into()
                        ))?, stringify!($field)
                    )?,)+
                }))
            }
        }
    };
}

#[cfg(feature = "nowledge-integration")]
impl crate::EmbeddedReadSnapshot<'_> {
    /// Execute a bounded Cypher query and decode its projected columns.
    pub fn query_cypher_as<T: FromRow>(
        &mut self,
        cypher: &str,
        parameters: &std::collections::BTreeMap<String, Value>,
        max_rows: usize,
    ) -> Result<Vec<T>> {
        T::collect_rows(&self.query_cypher(cypher, parameters, max_rows)?.rows)
    }

    /// Execute a bounded SQL query and decode its projected columns.
    pub fn query_sql_as<T: FromRow>(
        &mut self,
        sql: &str,
        parameters: &[Value],
        max_rows: usize,
    ) -> Result<Vec<T>> {
        T::collect_rows(&self.query_sql(sql, parameters, max_rows)?.rows)
    }
}

impl crate::PreparedSql<'_> {
    /// Decode the rows of one prepared execution. As with ordinary queries,
    /// propagate decoding failures to the transaction owner for rollback.
    pub fn query_as<T: FromRow>(&mut self, parameters: &[Value]) -> Result<Vec<T>> {
        T::collect_rows(&self.execute(parameters)?.output.rows)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{ConcurrentDatabase, Database, Row};

    #[derive(Debug, PartialEq)]
    struct Header {
        id: i64,
        body: Option<String>,
    }

    crate::impl_from_row!(Header { id, body });

    #[test]
    fn decode_by_name_with_nulls_and_reordered_columns() {
        let schema = QuerySchema::try_new(["body".into(), "id".into()]).unwrap();
        let rows = QueryRows::try_from_named_rows(
            schema,
            vec![
                Row::from([("id".into(), Value::Int(3)), ("body".into(), Value::Null)]),
                Row::from([
                    ("id".into(), Value::Int(4)),
                    ("body".into(), Value::String("hello".into())),
                ]),
            ],
        )
        .unwrap();
        assert_eq!(
            Header::collect_rows(&rows).unwrap(),
            [
                Header { id: 3, body: None },
                Header {
                    id: 4,
                    body: Some("hello".into())
                },
            ]
        );
    }

    #[test]
    fn missing_column_and_invalid_scalars_never_become_null() {
        let schema = QuerySchema::try_new(["id".into()]).unwrap();
        let empty = QueryRows::try_from_named_rows(schema, vec![]).unwrap();
        assert!(Header::collect_rows(&empty).is_err());
        let schema = QuerySchema::try_new(["id".into(), "body".into()]).unwrap();
        for (id, body) in [
            (Value::Int(1), Value::Bool(false)),
            (Value::Null, Value::Null),
        ] {
            let rows = QueryRows::try_from_named_rows(
                schema.clone(),
                vec![Row::from([("id".into(), id), ("body".into(), body)])],
            )
            .unwrap();
            assert!(Header::collect_rows(&rows).is_err());
        }
    }

    fn fixture() -> Database {
        let mut db = Database::new();
        db.query_sql("CREATE TABLE records (id BIGINT PRIMARY KEY, body TEXT)")
            .unwrap();
        db.query_sql("INSERT INTO records (id, body) VALUES (1, 'one'), (2, 'two')")
            .unwrap();
        db
    }

    #[test]
    fn transaction_convenience_api_streams_and_aborts_on_invalid_sql() {
        let db = ConcurrentDatabase::new(fixture());
        let mut tx = db.begin_transaction(Default::default()).unwrap();
        let params = [[Value::Int(1)], [Value::Int(2)]];
        assert_eq!(
            tx.execute_many("DELETE FROM records WHERE id = $1", &params)
                .unwrap(),
            2
        );
        assert!(tx
            .query_sql("SELECT id FROM records")
            .unwrap()
            .rows
            .is_empty());
        assert!(tx.execute_many("INSERT INTO", &params).is_err());
        assert!(tx.commit().is_err());
        assert_eq!(
            db.query_sql("SELECT id FROM records").unwrap().rows.len(),
            2
        );
    }

    #[test]
    fn prepared_query_returns_typed_rows() {
        let db = ConcurrentDatabase::new(fixture());
        let mut tx = db.begin_transaction(Default::default()).unwrap();
        let mut stmt = tx
            .prepare_sql("SELECT body, id FROM records WHERE id = $1")
            .unwrap();
        assert_eq!(
            stmt.query_as::<Header>(&[Value::Int(1)]).unwrap(),
            [Header {
                id: 1,
                body: Some("one".into())
            }]
        );
        assert!(stmt
            .query_as::<Header>(&[Value::Int(3)])
            .unwrap()
            .is_empty());
    }

    #[cfg(feature = "nowledge-integration")]
    #[test]
    fn typed_snapshot_preserves_sql_and_graph_limits() {
        use crate::embedded_store::{
            EmbeddedGraph, EmbeddedReadSnapshotBudget, EmbeddedStore, EmbeddedStoreHandle,
            GraphMode,
        };
        let mut db = fixture();
        db.query("CREATE (:Memory {id: 1, body: 'one'})").unwrap();
        let graph = EmbeddedGraph::from_database(db, GraphMode::WritableCutover);
        let handle = EmbeddedStoreHandle::new(EmbeddedStore::new(graph, None)).unwrap();
        let budget = EmbeddedReadSnapshotBudget {
            max_rows: 10,
            max_payload_bytes: 64 * 1024,
        };
        handle
            .with_bounded_read_snapshot(budget, |snapshot| {
                let sql = snapshot.query_sql_as::<Header>(
                    "SELECT id, body FROM records WHERE id = $1",
                    &[Value::Int(1)],
                    1,
                )?;
                let graph = snapshot.query_cypher_as::<Header>(
                    "MATCH (m:Memory) RETURN m.body AS body, m.id AS id",
                    &Default::default(),
                    1,
                )?;
                assert_eq!(sql, graph);
                assert_eq!(sql.len(), 1);
                Ok(())
            })
            .unwrap();
        assert!(handle
            .with_bounded_read_snapshot(budget, |snapshot| {
                snapshot.query_sql_as::<Header>("SELECT id, body FROM records", &[], 1)
            })
            .is_err());
    }
}
