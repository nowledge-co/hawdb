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

//! Library-first offline physical bulk import builder for empty HawDB databases.
//!
//! Unlike [`crate::bulk_import`] (which streams CSV files through live OLTP
//! `import_graph_rows_batch` commits), [`PhysicalBulkImportBuilder`] constructs
//! generation-1 physical storage artifacts directly without WAL appends, live
//! overlays, Graph Delta accumulation, or intermediate checkpoints:
//!
//! 1. Register relational and graph DDL schemas using HawDB's real SQL and
//!    Cypher parsers (`execute_sql_ddl`, `execute_cypher_ddl`).
//! 2. Split into concurrent [`RelationalBulkWriter`] and [`GraphBulkWriter`]
//!    handles plus a [`PhysicalBulkImportSealer`] via
//!    [`PhysicalBulkImportBuilder::into_writers`] (with `database_identity()`
//!    and `commit_epoch() == 1` available up front so an out-of-core Search
//!    generation can be built in parallel).
//! 3. Seal generation-1 physical artifacts atomically (`checkpoint.1.hawdb`,
//!    `wal.1.hawdb`, and `manifest.hawdb` published last), producing a standard
//!    HawDB database directory opened by [`crate::Database::open`] or
//!    [`crate::EmbeddedStore::open`].

use crate::{Database, HawDBError, Result, SchemaMigrationRegistry, SchemaMigrationReport, Value};
use hawdb_core::Uuid;
use hawdb_relational::system_schema::ENGINE_SYSTEM_SCHEMA_REGISTRY_TABLE;
use hawdb_storage::relational::{RelationalScalarType, RelationalValue};
use std::path::PathBuf;

#[cfg(test)]
mod tests;

pub use hawdb_storage::physical_bulk_import::{
    GraphBulkOutput, GraphBulkWriter, OrderIndependentDigest, PhysicalBulkImportOptions,
    PhysicalBulkImportReport, PhysicalBulkImportSealer, PhysicalGraphImportSummary,
    PhysicalTableImportSummary, PresortedTableBulkWriter, RelationalBulkOutput,
    RelationalBulkWriter, UnorderedTableBulkWriter, DEFAULT_GRAPH_UNIQUE_MEMORY_BYTES,
    DEFAULT_RELATIONAL_SORT_MEMORY_BYTES,
};

/// Builder that collects relational/graph DDL schemas and starts a concurrent
/// offline physical bulk import into an empty or non-existent target directory.
pub struct PhysicalBulkImportBuilder {
    target_dir: PathBuf,
    schema_db: Database,
    options: PhysicalBulkImportOptions,
    database_identity: Uuid,
    #[cfg(any(test, feature = "test-support"))]
    legacy_flat_row_directory: bool,
}

impl PhysicalBulkImportBuilder {
    /// Creates a new offline physical bulk import builder targeting
    /// `target_dir`. The target directory is validated and staged when
    /// [`Self::into_writers`] is called.
    pub fn new(target_dir: impl Into<PathBuf>, options: PhysicalBulkImportOptions) -> Self {
        let database_identity = options
            .search_projection_database_identity
            .unwrap_or_else(generate_database_identity);
        let mut options = options;
        options.search_projection_database_identity = Some(database_identity);
        Self {
            target_dir: target_dir.into(),
            schema_db: Database::new(),
            options,
            database_identity,
            #[cfg(any(test, feature = "test-support"))]
            legacy_flat_row_directory: false,
        }
    }

    /// Test-only switch to publish a legacy flat row-page directory instead of
    /// `SKRPGM06` so row-directory auto-migration tests can build legacy stores.
    #[cfg(any(test, feature = "test-support"))]
    pub fn with_legacy_flat_row_directory_for_test(mut self) -> Self {
        self.legacy_flat_row_directory = true;
        self
    }

    /// Database identity UUID that will be recorded in `checkpoint.1.hawdb` at
    /// seal so a parallel Search out-of-core generation can bind to it early.
    pub fn database_identity(&self) -> Uuid {
        self.database_identity
    }

    /// Target commit epoch written into generation-1 physical artifacts (`1`).
    pub const fn commit_epoch(&self) -> u64 {
        1
    }

    /// Executes a SQL DDL statement (`CREATE TABLE`, `CREATE INDEX`,
    /// `CREATE UNIQUE INDEX`, `ALTER TABLE`) against the builder's schema
    /// catalog using HawDB's native SQL parser. Refuses DML, queries,
    /// `strict_append` tables, materialized views, and search indexes so the
    /// schema staging database remains empty and fully representable.
    pub fn execute_sql_ddl(&mut self, sql: &str) -> Result<()> {
        let parsed = hawdb_sql::parse_postgres_sql(sql)?;
        match parsed {
            hawdb_sql::SqlStatement::CreateTable(create) => {
                if !matches!(create.storage, hawdb_sql::SqlTableStorage::RowPage) {
                    return Err(HawDBError::Semantic(
                        "execute_sql_ddl does not support strict_append tables in physical bulk import"
                            .to_string(),
                    ));
                }
            }
            hawdb_sql::SqlStatement::CreateIndex(_)
            | hawdb_sql::SqlStatement::AlterTableAddColumn(_)
            | hawdb_sql::SqlStatement::AlterTableRenameTable(_)
            | hawdb_sql::SqlStatement::AlterTableRenameColumn(_)
            | hawdb_sql::SqlStatement::AlterTableDropColumn(_) => {}
            hawdb_sql::SqlStatement::CreateMaterializedView(_) => {
                return Err(HawDBError::Semantic(
                    "execute_sql_ddl does not support CREATE MATERIALIZED VIEW in physical bulk import"
                        .to_string(),
                ));
            }
            hawdb_sql::SqlStatement::CreateSearchIndex(_) => {
                return Err(HawDBError::Semantic(
                    "execute_sql_ddl does not support CREATE SEARCH INDEX in physical bulk import"
                        .to_string(),
                ));
            }
            _ => {
                return Err(HawDBError::Semantic(
                    "execute_sql_ddl accepts only CREATE TABLE, CREATE INDEX, and ALTER TABLE DDL statements"
                        .to_string(),
                ));
            }
        }
        self.schema_db.query_sql(sql)?;
        Ok(())
    }

    /// Executes a Cypher schema DDL statement (such as `CREATE NODE TABLE`,
    /// `CREATE RELATIONSHIP TABLE`, `CREATE PROPERTY`, `ALTER NODE/PROPERTY`,
    /// `CREATE INDEX`, or `CREATE CONSTRAINT`) against the builder's graph
    /// catalog. Refuses graph data mutations (`CREATE (n)`, `MERGE`, etc.) and
    /// queries.
    pub fn execute_cypher_ddl(&mut self, cypher: &str) -> Result<()> {
        let parsed = hawdb_cypher::parse(cypher)?;
        let statement = match &parsed {
            hawdb_cypher::Statement::CypherQuery(query) => {
                if !query.system_variables.is_empty() {
                    return Err(HawDBError::Semantic(
                        "execute_cypher_ddl does not accept system variable assignments"
                            .to_string(),
                    ));
                }
                &query.statement
            }
            other => other,
        };
        let is_schema_ddl = matches!(
            statement,
            hawdb_cypher::Statement::CreateNodeLabel(_)
                | hawdb_cypher::Statement::CreateRelationshipType(_)
                | hawdb_cypher::Statement::CreateNodeTable(_)
                | hawdb_cypher::Statement::CreateNodeTableWithSchema(_)
                | hawdb_cypher::Statement::CreateRelationshipTable(_)
                | hawdb_cypher::Statement::CreateProperty(_)
                | hawdb_cypher::Statement::AlterTableState(_)
                | hawdb_cypher::Statement::AlterPropertyState(_)
                | hawdb_cypher::Statement::AlterPropertyDefault(_)
                | hawdb_cypher::Statement::CreateIndex(_)
                | hawdb_cypher::Statement::CreateCompositeIndex(_)
                | hawdb_cypher::Statement::CreateRangeIndex(_)
                | hawdb_cypher::Statement::CreateFullTextIndex(_)
                | hawdb_cypher::Statement::CreateUniqueConstraint(_)
                | hawdb_cypher::Statement::CreateNodePropertyExistsConstraint(_)
                | hawdb_cypher::Statement::CreateRelationshipUniqueConstraint(_)
                | hawdb_cypher::Statement::CreateRelationshipPropertyExistsConstraint(_)
        );
        if !is_schema_ddl {
            return Err(HawDBError::Semantic(
                "execute_cypher_ddl accepts only Cypher schema/index/constraint DDL statements"
                    .to_string(),
            ));
        }
        self.schema_db.query(cypher)?;
        Ok(())
    }

    /// Applies system schema migration registries (SQL tables, indexes, and
    /// Cypher graph indexes/constraints) against the builder's schema catalog.
    ///
    /// Recorded migration rows in `hawdb_schema_migrations` are automatically
    /// persisted into generation-1 relational row pages when
    /// [`Self::into_writers`] is called, so reopening with the same registries
    /// is idempotent and performs no schema writes.
    pub fn apply_schema_migration_registries(
        &mut self,
        registries: &[SchemaMigrationRegistry],
    ) -> Result<Vec<SchemaMigrationReport>> {
        self.schema_db.apply_schema_migration_registries(registries)
    }

    /// Freezes registered DDL schemas, creates the exclusive staging directory,
    /// and returns independent [`RelationalBulkWriter`], [`GraphBulkWriter`],
    /// and [`PhysicalBulkImportSealer`] handles.
    ///
    /// If [`Self::apply_schema_migration_registries`] was called, the
    /// `hawdb_schema_migrations` table is automatically populated and finished
    /// on the returned [`RelationalBulkWriter`].
    pub fn into_writers(
        mut self,
    ) -> Result<(
        RelationalBulkWriter,
        GraphBulkWriter,
        PhysicalBulkImportSealer,
    )> {
        let (catalog, relational_schemas) = self.schema_db.clone_schema_snapshot()?;
        let migration_rows = if let Some(table_schema) =
            relational_schemas.table_schema(ENGINE_SYSTEM_SCHEMA_REGISTRY_TABLE)
        {
            let output = self.schema_db.query_sql(&format!(
                "SELECT migration_id, owner, version, name, checksum FROM {ENGINE_SYSTEM_SCHEMA_REGISTRY_TABLE}"
            ))?;
            let col_types: Vec<RelationalScalarType> =
                table_schema.columns.iter().map(|c| c.scalar_type).collect();
            let mut rows = Vec::with_capacity(output.rows.len());
            for row in output.rows {
                let mut values = Vec::with_capacity(table_schema.columns.len());
                for (column, &scalar_type) in table_schema.columns.iter().zip(col_types.iter()) {
                    let value = row.get(&column.name).cloned().unwrap_or(Value::Null);
                    values.push(coerce_value_for_column(value, scalar_type)?);
                }
                rows.push(values);
            }
            Some(rows)
        } else {
            None
        };
        #[cfg_attr(not(any(test, feature = "test-support")), allow(unused_mut))]
        let mut session = hawdb_storage::physical_bulk_import::PhysicalBulkImportSession::new(
            &self.target_dir,
            relational_schemas,
            catalog,
            self.options,
        )?;
        #[cfg(any(test, feature = "test-support"))]
        if self.legacy_flat_row_directory {
            session = session.with_legacy_flat_row_directory_for_test();
        }
        let (mut relational, graph, sealer) = session.into_writers()?;
        if let Some(rows) = migration_rows {
            let mut table = relational.begin_table(ENGINE_SYSTEM_SCHEMA_REGISTRY_TABLE)?;
            for row in rows {
                table.push_row(row)?;
            }
            table.finish()?;
        }
        Ok((relational, graph, sealer))
    }
}

/// Converts a high-level [`Value`] to a [`RelationalValue`] coerced to the
/// target column's [`RelationalScalarType`].
pub fn coerce_value_for_column(
    value: Value,
    scalar_type: RelationalScalarType,
) -> Result<RelationalValue> {
    hawdb_relational::query_value::value_to_relational_as(value, scalar_type)
}

fn generate_database_identity() -> Uuid {
    hawdb_core::generate_uuidv7().unwrap_or_else(|_| {
        use std::sync::atomic::{AtomicU64, Ordering};
        use std::time::{SystemTime, UNIX_EPOCH};
        static SEQ: AtomicU64 = AtomicU64::new(1);
        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_or(0u128, |duration| duration.as_nanos());
        let seq = SEQ.fetch_add(1, Ordering::Relaxed);
        let pid = std::process::id();
        let mut hasher = hawdb_integrity::IntegrityHasher::new();
        hasher.update(b"HAWDB_FACADE_BULK_DB_ID_V1");
        hasher.update(&nanos.to_le_bytes());
        hasher.update(&seq.to_le_bytes());
        hasher.update(&pid.to_le_bytes());
        let digest = hasher.finish().sha256;
        let mut bytes = [0u8; 16];
        bytes.copy_from_slice(&digest.as_bytes()[..16]);
        bytes[6] = (bytes[6] & 0x0f) | 0x40;
        bytes[8] = (bytes[8] & 0x3f) | 0x80;
        Uuid::from_bytes(bytes)
    })
}
