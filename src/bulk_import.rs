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

//! Offline CSV bulk importer for empty HawDB graph databases.
//!
//! Supports two header conventions without extra third-party dependencies,
//! reusing [`hawdb_executor::load_csv::CsvRecordReader`] for streaming RFC 4180
//! decoding and [`GraphStore::import_graph_rows_batch`](crate::store::GraphStore::import_graph_rows_batch)
//! for durable, bounded-batch graph commits:
//!
//! - [`CsvHeaderFormat::Neo4jAdmin`]: `id:ID(Group)` / `:ID`, `:LABEL`,
//!   `:START_ID(Group)`, `:END_ID(Group)`, `:TYPE`, `:IGNORE`, and typed
//!   columns (`name:int|long|float|double|boolean|string|string[]|int[]|...`).
//! - [`CsvHeaderFormat::Plain`]: first column primary key (or explicit
//!   `id_column`), `source|target|props...` relationship files, `Int -> Float
//!   -> String` inference, `;`-delimited list columns, foreign-key column
//!   expansion into relationships, and the [`ldbc_snb_interactive_v1_plan`]
//!   directory preset.
//!
//! Target directories must not exist yet or must be empty directories. If
//! `target_dir` does not exist, data is built in a sibling staging directory
//! and published atomically with a no-replace rename only after validation,
//! batch import, checkpointing, and optional post-import Cypher statements
//! succeed.

mod header;
mod ldbc;
mod runner;
#[cfg(test)]
mod tests;

use std::collections::{BTreeMap, BTreeSet};
use std::num::NonZeroUsize;
use std::path::{Path, PathBuf};

use hawdb_core::Result;
pub use hawdb_executor::load_csv::CsvImportLimits;

pub use ldbc::ldbc_snb_interactive_v1_plan;

/// Header parsing convention for an input CSV file.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum CsvHeaderFormat {
    /// `neo4j-admin` header annotations (`:ID(Group)`, `:LABEL`,
    /// `:START_ID(Group)`, `:END_ID(Group)`, `:TYPE`, `name:type`, `:IGNORE`).
    #[default]
    Neo4jAdmin,
    /// Plain headers with `Int -> Float -> String` inference, optional
    /// explicit [`CsvColumnType`] overrides, list columns, and foreign-key
    /// expansion rules.
    Plain,
}

/// Explicit value type for a CSV property column.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CsvColumnType {
    String,
    Int,
    Long,
    Float,
    Double,
    Boolean,
    StringList,
    IntList,
    LongList,
    FloatList,
    DoubleList,
    BooleanList,
}

/// Expands a node CSV column holding a target node's external ID into an
/// outgoing relationship after all nodes have been loaded.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ForeignKeySpec {
    /// Source column name in the node CSV.
    pub column: String,
    /// Target ID group name matching the referenced node source.
    pub target_group: String,
    /// Relationship type to create.
    pub rel_type: String,
    /// Omit the foreign-key column from the source node's stored properties.
    pub drop_property: bool,
}

/// One node CSV input source.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NodeCsvSource {
    pub path: PathBuf,
    /// Fallback label when the file has no `:LABEL` column (required in
    /// [`CsvHeaderFormat::Plain`]).
    pub default_label: Option<String>,
    /// Default ID group when `:ID` omits `(Group)` or in plain mode. Empty
    /// string denotes the global unnamed group.
    pub id_group: Option<String>,
    /// Primary-key column name in [`CsvHeaderFormat::Plain`]; `None` selects
    /// column 0.
    pub id_column: Option<String>,
    pub format: CsvHeaderFormat,
    /// Optional per-file field delimiter overriding [`BulkImportOptions::delimiter`].
    pub delimiter: Option<u8>,
    /// Optional per-file array/list delimiter overriding [`BulkImportOptions::array_delimiter`].
    pub array_delimiter: Option<char>,
    /// Explicit column type overrides (primarily for [`CsvHeaderFormat::Plain`]).
    pub column_types: BTreeMap<String, CsvColumnType>,
    /// Columns parsed as delimited lists in [`CsvHeaderFormat::Plain`] (elements
    /// follow `column_types` if specified, otherwise `Int -> Float -> String`).
    pub list_columns: BTreeSet<String>,
    /// Foreign-key columns expanded into outgoing relationships after all nodes
    /// are validated and imported.
    pub foreign_keys: Vec<ForeignKeySpec>,
}

impl NodeCsvSource {
    /// Constructs a `neo4j-admin` node CSV source with default settings.
    pub fn neo4j_admin(path: impl Into<PathBuf>) -> Self {
        Self {
            path: path.into(),
            default_label: None,
            id_group: None,
            id_column: None,
            format: CsvHeaderFormat::Neo4jAdmin,
            delimiter: None,
            array_delimiter: None,
            column_types: BTreeMap::new(),
            list_columns: BTreeSet::new(),
            foreign_keys: Vec::new(),
        }
    }

    /// Constructs a plain node CSV source whose first column is the external ID.
    pub fn plain(path: impl Into<PathBuf>, label: impl Into<String>) -> Self {
        Self {
            path: path.into(),
            default_label: Some(label.into()),
            id_group: None,
            id_column: None,
            format: CsvHeaderFormat::Plain,
            delimiter: None,
            array_delimiter: None,
            column_types: BTreeMap::new(),
            list_columns: BTreeSet::new(),
            foreign_keys: Vec::new(),
        }
    }
}

/// One relationship CSV input source.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RelationshipCsvSource {
    pub path: PathBuf,
    /// Fallback relationship type when the file has no `:TYPE` column
    /// (required in [`CsvHeaderFormat::Plain`]).
    pub default_type: Option<String>,
    /// Default source ID group when `:START_ID` omits `(Group)` or in plain mode.
    pub source_group: Option<String>,
    /// Default target ID group when `:END_ID` omits `(Group)` or in plain mode.
    pub target_group: Option<String>,
    pub format: CsvHeaderFormat,
    /// Optional per-file field delimiter overriding [`BulkImportOptions::delimiter`].
    pub delimiter: Option<u8>,
    /// Optional per-file array/list delimiter overriding [`BulkImportOptions::array_delimiter`].
    pub array_delimiter: Option<char>,
    /// Explicit column type overrides (primarily for [`CsvHeaderFormat::Plain`]).
    pub column_types: BTreeMap<String, CsvColumnType>,
    /// Columns parsed as delimited lists in [`CsvHeaderFormat::Plain`].
    pub list_columns: BTreeSet<String>,
}

impl RelationshipCsvSource {
    /// Constructs a `neo4j-admin` relationship CSV source with default settings.
    pub fn neo4j_admin(path: impl Into<PathBuf>) -> Self {
        Self {
            path: path.into(),
            default_type: None,
            source_group: None,
            target_group: None,
            format: CsvHeaderFormat::Neo4jAdmin,
            delimiter: None,
            array_delimiter: None,
            column_types: BTreeMap::new(),
            list_columns: BTreeSet::new(),
        }
    }

    /// Constructs a plain `source|target|props...` relationship CSV source.
    pub fn plain(
        path: impl Into<PathBuf>,
        rel_type: impl Into<String>,
        source_group: impl Into<String>,
        target_group: impl Into<String>,
    ) -> Self {
        Self {
            path: path.into(),
            default_type: Some(rel_type.into()),
            source_group: Some(source_group.into()),
            target_group: Some(target_group.into()),
            format: CsvHeaderFormat::Plain,
            delimiter: None,
            array_delimiter: None,
            column_types: BTreeMap::new(),
            list_columns: BTreeSet::new(),
        }
    }
}

/// Tuning and post-import options for an offline bulk import session.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BulkImportOptions {
    /// Default ASCII field delimiter (defaults to `,`).
    pub delimiter: u8,
    /// Default delimiter for array/list property values (defaults to `;`).
    pub array_delimiter: char,
    /// Nodes or relationships committed per durable batch.
    pub batch_size: NonZeroUsize,
    /// Records committed between intermediate checkpoints.
    pub checkpoint_interval: NonZeroUsize,
    /// Streaming CSV bounds applied to each input file.
    pub csv_limits: CsvImportLimits,
    /// Optional Cypher statements (such as `CREATE INDEX ...`) run after data
    /// import and checkpointing succeed.
    pub post_import_cypher: Vec<String>,
}

impl Default for BulkImportOptions {
    fn default() -> Self {
        Self {
            delimiter: b',',
            array_delimiter: ';',
            batch_size: NonZeroUsize::new(4096).expect("nonzero"),
            checkpoint_interval: NonZeroUsize::new(200_000).expect("nonzero"),
            csv_limits: CsvImportLimits::default(),
            post_import_cypher: Vec::new(),
        }
    }
}

/// Complete offline CSV bulk import plan.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct BulkImportPlan {
    pub nodes: Vec<NodeCsvSource>,
    pub relationships: Vec<RelationshipCsvSource>,
    pub options: BulkImportOptions,
}

/// Summary returned after an offline bulk import completes and checkpoints.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BulkImportReport {
    pub nodes_imported: u64,
    pub relationships_imported: u64,
    pub foreign_key_relationships_imported: u64,
    pub labels: Vec<String>,
    pub relationship_types: Vec<String>,
    pub post_import_statements_executed: usize,
    pub checkpoints: u64,
}

/// Executes an offline bulk import into a non-existent or empty directory.
pub fn bulk_import(
    target_dir: impl AsRef<Path>,
    plan: &BulkImportPlan,
) -> Result<BulkImportReport> {
    runner::execute(target_dir.as_ref(), plan)
}

/// Convenience entrypoint for `neo4j-admin`-formatted node and relationship CSVs.
pub fn bulk_import_neo4j_admin(
    target_dir: impl AsRef<Path>,
    nodes: impl IntoIterator<Item = NodeCsvSource>,
    relationships: impl IntoIterator<Item = RelationshipCsvSource>,
    options: BulkImportOptions,
) -> Result<BulkImportReport> {
    let plan = BulkImportPlan {
        nodes: nodes.into_iter().collect(),
        relationships: relationships.into_iter().collect(),
        options,
    };
    bulk_import(target_dir, &plan)
}

/// Convenience entrypoint importing an LDBC SNB Interactive v1 Datagen
/// directory into a non-existent or empty HawDB database directory.
pub fn bulk_import_ldbc_snb_interactive_v1(
    data_dir: impl AsRef<Path>,
    target_dir: impl AsRef<Path>,
    options: BulkImportOptions,
) -> Result<BulkImportReport> {
    let plan = ldbc_snb_interactive_v1_plan(data_dir, options)?;
    bulk_import(target_dir, &plan)
}
