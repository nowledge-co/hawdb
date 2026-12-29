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

use crate::{Database, HawDBError, Result, Value};
use hawdb_core::Uuid;
use hawdb_storage::relational::{RelationalScalarType, RelationalValue};
use std::path::PathBuf;

#[cfg(test)]
mod tests;

pub use hawdb_storage::physical_bulk_import::{
    GraphBulkOutput, GraphBulkWriter, OrderIndependentDigest, PhysicalBulkImportOptions,
    PhysicalBulkImportReport, PhysicalBulkImportSealer, PhysicalGraphImportSummary,
    PhysicalTableImportSummary, PresortedTableBulkWriter, RelationalBulkOutput,
    RelationalBulkWriter, UnorderedTableBulkWriter, DEFAULT_RELATIONAL_SORT_MEMORY_BYTES,
};

/// Builder that collects relational/graph DDL schemas and starts a concurrent
/// offline physical bulk import into an empty or non-existent target directory.
pub struct PhysicalBulkImportBuilder {
    target_dir: PathBuf,
    schema_db: Database,
    options: PhysicalBulkImportOptions,
    database_identity: Uuid,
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
        }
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
    /// catalog using HawDB's native SQL parser. Refuses DML/queries so the
    /// schema staging database remains empty.
    pub fn execute_sql_ddl(&mut self, sql: &str) -> Result<()> {
        let trimmed = sql.trim_start();
        let upper_prefix: String = trimmed
            .chars()
            .take(16)
            .collect::<String>()
            .to_ascii_uppercase();
        if !(upper_prefix.starts_with("CREATE ") || upper_prefix.starts_with("ALTER ")) {
            return Err(HawDBError::Semantic(
                "execute_sql_ddl accepts only CREATE/ALTER DDL statements".to_string(),
            ));
        }
        self.schema_db.query_sql(sql)?;
        Ok(())
    }

    /// Executes a Cypher schema DDL statement (such as `CREATE INDEX ON
    /// :Label(prop)` or composite/full-text index definitions) against the
    /// builder's graph catalog.
    pub fn execute_cypher_ddl(&mut self, cypher: &str) -> Result<()> {
        let trimmed = cypher.trim_start();
        let upper_prefix: String = trimmed
            .chars()
            .take(16)
            .collect::<String>()
            .to_ascii_uppercase();
        if !upper_prefix.starts_with("CREATE ") {
            return Err(HawDBError::Semantic(
                "execute_cypher_ddl accepts only CREATE schema DDL statements".to_string(),
            ));
        }
        self.schema_db.query(cypher)?;
        Ok(())
    }

    /// Freezes registered DDL schemas, creates the exclusive staging directory,
    /// and returns independent [`RelationalBulkWriter`], [`GraphBulkWriter`],
    /// and [`PhysicalBulkImportSealer`] handles.
    pub fn into_writers(
        self,
    ) -> Result<(
        RelationalBulkWriter,
        GraphBulkWriter,
        PhysicalBulkImportSealer,
    )> {
        let (catalog, relational_schemas) = self.schema_db.clone_schema_snapshot()?;
        let session = hawdb_storage::physical_bulk_import::PhysicalBulkImportSession::new(
            &self.target_dir,
            relational_schemas,
            catalog,
            self.options,
        )?;
        session.into_writers()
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
}
