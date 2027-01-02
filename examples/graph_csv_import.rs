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

//! Offline bulk import of delimited node and relationship files into an
//! empty database directory.
//!
//! Two input conventions are supported:
//!
//! * neo4j-admin style headers: `id:ID(Group)`, `:START_ID(Group)`,
//!   `:END_ID(Group)`, `:TYPE`, `:LABEL`, and `name:int|long|float|double|
//!   boolean|string|string[]|int[]` property annotations.
//! * Plain headers (for example LDBC SNB Datagen output). The first column is
//!   the key; columns of relationship files are `source|target|properties...`.
//!   Unannotated property types are inferred per column: Int, then Float,
//!   otherwise String. Empty fields are omitted (NULL).
//!
//! Usage:
//!
//! ```text
//! graph_csv_import --database DIR [--delimiter C] [--array-delimiter C]
//!     [--batch-size N] [--checkpoint-interval N]
//!     [--nodes Label=FILE[,FILE..]]...
//!     [--relationships TYPE:SrcLabel:DstLabel=FILE[,FILE..]]...
//!     [--foreign-key Label.column=TYPE:OtherLabel[:in]]...
//!     [--list Label.column]... [--index Label.property]...
//!     [--datetime-millis column]... [--date-millis column]...
//! graph_csv_import --database DIR --ldbc-snb-interactive-v1 DATAGEN_DIR
//! ```
//!
//! `--foreign-key` turns a node column into a relationship from the row's
//! node to the referenced node (or the reverse with `:in`), as in Datagen's
//! merged-foreign-key layouts. `--list` splits a column on the array
//! delimiter into a List of inferred scalars.
//!
//! Input files are streamed line by line without buffering full CSV tables in
//! memory (#2161). Unannotated columns are inferred in a zero-retention scan
//! (exiting early once every inferred column widens to String). External IDs
//! are indexed in a compact per-group table with a zero-allocation `i64` fast
//! path for canonical decimal integers. Rows are committed in bounded batches
//! via [`GraphStore::import_graph_rows_batch`], checkpointed periodically,
//! and indexed before the final checkpoint with `CurrentOnly` retention.

#[cfg(test)]
use hawdb::Database;
use hawdb::{DurabilityPolicy, Value};
use hawdb_core::schema::Catalog;
use hawdb_storage::config::{
    CheckpointGenerationRetention, WalReplayConfig, DEFAULT_MAX_WAL_BATCH_OPERATIONS,
};
use hawdb_storage::store::{GraphSnapshotNodeImport, GraphSnapshotRelationshipImport, GraphStore};
use hawdb_storage::{NodeId, RelId};
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::fmt;
use std::fs::File;
use std::io::{BufRead, BufReader, Seek, SeekFrom};
use std::path::{Path, PathBuf};
use std::time::Instant;

type Error = Box<dyn std::error::Error>;
type Result<T> = std::result::Result<T, Error>;

const DEFAULT_BATCH_SIZE: usize = 16_384;
const DEFAULT_CHECKPOINT_INTERVAL: usize = 200_000;

#[derive(Default)]
struct Spec {
    database: Option<PathBuf>,
    delimiter: char,
    array_delimiter: char,
    batch_size: usize,
    checkpoint_interval: usize,
    nodes: Vec<(String, Vec<PathBuf>)>,
    relationships: Vec<(String, String, String, Vec<PathBuf>)>,
    foreign_keys: BTreeMap<(String, String), (String, String, bool)>,
    lists: BTreeSet<(String, String)>,
    indexes: Vec<(String, String)>,
    /// Column name -> declared type for otherwise unannotated columns, used
    /// for epoch-millisecond temporal columns.
    column_types: BTreeMap<String, ColumnType>,
}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum ColumnType {
    Inferred,
    Int,
    Float,
    Bool,
    String,
    IntArray,
    StringArray,
    /// Epoch milliseconds stored as a UTC `DateTime`.
    DateTimeMillis,
    /// Epoch milliseconds stored as a `Date` (UTC calendar day).
    DateMillis,
}

#[derive(Clone, Debug)]
enum Column {
    Property(String, ColumnType),
    /// Id group and the property name that keeps the external id.
    Id(String, String),
    StartId(String),
    EndId(String),
    Type,
    Label,
    Ignore,
}

/// Parses canonical base-10 signed 64-bit integers with zero allocation.
///
/// Non-canonical representations such as `"01"`, `"-0"`, `"+1"`, or values
/// overflowing `i64` return `None` so they remain distinct in the string table.
fn parse_canonical_i64(key: &str) -> Option<i64> {
    let bytes = key.as_bytes();
    if bytes.is_empty() {
        return None;
    }
    let digits = if bytes[0] == b'-' {
        if bytes.len() == 1 || bytes[1] == b'0' {
            return None;
        }
        &bytes[1..]
    } else {
        if bytes[0] == b'0' && bytes.len() > 1 {
            return None;
        }
        bytes
    };
    if !digits.iter().all(u8::is_ascii_digit) {
        return None;
    }
    key.parse::<i64>().ok()
}

enum CompactKey {
    Int(i64),
    Str(Box<str>),
}

impl CompactKey {
    fn from_key(key: &str) -> Self {
        match parse_canonical_i64(key) {
            Some(id) => Self::Int(id),
            None => Self::Str(Box::from(key)),
        }
    }
}

impl fmt::Display for CompactKey {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Int(id) => write!(f, "{id}"),
            Self::Str(s) => f.write_str(s),
        }
    }
}

#[derive(Default)]
struct GroupIds {
    ints: HashMap<i64, NodeId>,
    strs: HashMap<Box<str>, NodeId>,
}

impl GroupIds {
    fn get(&self, key: &str) -> Option<NodeId> {
        match parse_canonical_i64(key) {
            Some(id) => self.ints.get(&id).copied(),
            None => self.strs.get(key).copied(),
        }
    }

    fn get_compact(&self, key: &CompactKey) -> Option<NodeId> {
        match key {
            CompactKey::Int(id) => self.ints.get(id).copied(),
            CompactKey::Str(s) => self.strs.get(s.as_ref()).copied(),
        }
    }

    fn insert(&mut self, key: &str, node_id: NodeId) -> Option<NodeId> {
        match parse_canonical_i64(key) {
            Some(id) => self.ints.insert(id, node_id),
            None => self.strs.insert(Box::from(key), node_id),
        }
    }
}

#[derive(Default)]
struct IdMap {
    groups: HashMap<String, GroupIds>,
}

impl IdMap {
    fn group_mut(&mut self, group: &str) -> &mut GroupIds {
        if !self.groups.contains_key(group) {
            self.groups.insert(group.to_string(), GroupIds::default());
        }
        self.groups.get_mut(group).expect("inserted id group")
    }

    fn group(&self, group: &str) -> Option<&GroupIds> {
        self.groups.get(group)
    }
}

struct FkSpec {
    rel_type: String,
    target_group: String,
    incoming: bool,
}

struct PendingForeignKey {
    source_node: NodeId,
    target_key: CompactKey,
    spec_idx: u32,
}

/// Reusable field buffer eliminating per-row `Vec<String>` and `String`
/// allocations while streaming CSV rows.
#[derive(Default)]
struct LineFields {
    buf: Vec<String>,
    len: usize,
}

impl LineFields {
    fn clear(&mut self) {
        self.len = 0;
    }

    fn push_str(&mut self, value: &str) {
        if self.len < self.buf.len() {
            self.buf[self.len].clear();
            self.buf[self.len].push_str(value);
        } else {
            self.buf.push(value.to_string());
        }
        self.len += 1;
    }

    fn next_empty_slot(&mut self) -> &mut String {
        if self.len < self.buf.len() {
            self.buf[self.len].clear();
        } else {
            self.buf.push(String::new());
        }
        let slot = &mut self.buf[self.len];
        self.len += 1;
        slot
    }

    fn as_slice(&self) -> &[String] {
        &self.buf[..self.len]
    }
}

struct BatchWriter {
    store: GraphStore,
    catalog: Catalog,
    batch_size: usize,
    checkpoint_interval: u64,
    since_checkpoint: u64,
    node_batch: Vec<GraphSnapshotNodeImport>,
    rel_batch: Vec<GraphSnapshotRelationshipImport>,
}

impl BatchWriter {
    fn open(database: &Path, batch_size: usize, checkpoint_interval: usize) -> Result<Self> {
        let mut catalog = Catalog::default();
        let store = GraphStore::open_with_durability_and_replay_config(
            database,
            &mut catalog,
            DurabilityPolicy::SyncOnCheckpoint,
            WalReplayConfig {
                max_batch_operations: Some(batch_size.max(DEFAULT_MAX_WAL_BATCH_OPERATIONS)),
                // Large offline imports and final graph checkpoints can exceed
                // default online replay/checkpoint caps; lift them for this
                // offline session while still committing rows in bounded batches.
                max_record_bytes: None,
                max_entries: None,
                max_bytes: None,
                max_checkpoint_encoded_bytes: None,
                max_checkpoint_decoded_bytes: None,
                checkpoint_generation_retention: CheckpointGenerationRetention::CurrentOnly,
                ..WalReplayConfig::default()
            },
        )?;
        Ok(Self {
            store,
            catalog,
            batch_size,
            checkpoint_interval: checkpoint_interval as u64,
            since_checkpoint: 0,
            node_batch: Vec::new(),
            rel_batch: Vec::new(),
        })
    }

    fn push_node(&mut self, node: GraphSnapshotNodeImport) -> Result<()> {
        self.node_batch.push(node);
        if self.node_batch.len() >= self.batch_size {
            self.flush_nodes()?;
        }
        Ok(())
    }

    fn push_rel(&mut self, rel: GraphSnapshotRelationshipImport) -> Result<()> {
        self.rel_batch.push(rel);
        if self.rel_batch.len() >= self.batch_size {
            self.flush_rels()?;
        }
        Ok(())
    }

    fn flush_nodes(&mut self) -> Result<()> {
        if self.node_batch.is_empty() {
            return Ok(());
        }
        let batch = std::mem::take(&mut self.node_batch);
        let count = batch.len() as u64;
        self.store
            .import_graph_rows_batch(&mut self.catalog, batch, Vec::new())?;
        self.account_committed(count)
    }

    fn flush_rels(&mut self) -> Result<()> {
        if self.rel_batch.is_empty() {
            return Ok(());
        }
        let batch = std::mem::take(&mut self.rel_batch);
        let count = batch.len() as u64;
        self.store
            .import_graph_rows_batch(&mut self.catalog, Vec::new(), batch)?;
        self.account_committed(count)
    }

    fn account_committed(&mut self, count: u64) -> Result<()> {
        self.since_checkpoint += count;
        if self.since_checkpoint >= self.checkpoint_interval {
            self.store.checkpoint(&self.catalog)?;
            self.since_checkpoint = 0;
        }
        Ok(())
    }

    fn create_property_index(&mut self, label: &str, property: &str) -> Result<()> {
        self.store
            .create_property_index(&mut self.catalog, label, property)?;
        Ok(())
    }

    fn checkpoint(&mut self) -> Result<()> {
        self.store.checkpoint(&self.catalog)?;
        self.store.reclaim_obsolete_generations(None)?;
        self.since_checkpoint = 0;
        Ok(())
    }
}

fn main() -> Result<()> {
    let spec = parse_arguments(std::env::args().skip(1).collect())?;
    let database = spec.database.clone().ok_or("--database is required")?;
    if database.exists() && std::fs::read_dir(&database)?.next().is_some() {
        return Err(format!("{} must be empty or absent", database.display()).into());
    }
    let started = Instant::now();
    let (node_count, relationship_count, streamed, indexed) = {
        let mut writer = BatchWriter::open(&database, spec.batch_size, spec.checkpoint_interval)?;
        let (node_count, relationship_count) = stream_import(&spec, &mut writer)?;
        let streamed = started.elapsed();
        eprintln!(
            "streamed {node_count} nodes, {relationship_count} relationships in {streamed:?}"
        );
        // Create declared indexes before the final checkpoint so property
        // projections are built once instead of persisting a pre-index
        // generation and retaining it alongside the indexed generation.
        for (label, property) in &spec.indexes {
            writer.create_property_index(label, property)?;
        }
        let indexed = started.elapsed();
        eprintln!("indexes created at {indexed:?}");
        writer.checkpoint()?;
        eprintln!("graph checkpoint at {:?}", started.elapsed());
        (node_count, relationship_count, streamed, indexed)
    };
    let imported = started.elapsed();
    let _ = indexed;
    println!(
        "{{\"nodes\":{node_count},\"relationships\":{relationship_count},\"parse_ms\":{},\"import_ms\":{},\"total_ms\":{}}}",
        streamed.as_millis(),
        (imported - streamed).as_millis(),
        started.elapsed().as_millis()
    );
    Ok(())
}

fn parse_arguments(arguments: Vec<String>) -> Result<Spec> {
    let mut spec = Spec {
        delimiter: ',',
        array_delimiter: ';',
        batch_size: DEFAULT_BATCH_SIZE,
        checkpoint_interval: DEFAULT_CHECKPOINT_INTERVAL,
        ..Spec::default()
    };
    let mut iter = arguments.into_iter();
    while let Some(flag) = iter.next() {
        let mut value = || iter.next().ok_or_else(|| format!("{flag} needs a value"));
        match flag.as_str() {
            "--database" => spec.database = Some(PathBuf::from(value()?)),
            "--delimiter" => spec.delimiter = single_char(&value()?)?,
            "--array-delimiter" => spec.array_delimiter = single_char(&value()?)?,
            "--batch-size" => {
                let parsed: usize = value()?.parse()?;
                if parsed == 0 {
                    return Err("--batch-size must be greater than zero".into());
                }
                spec.batch_size = parsed;
            }
            "--checkpoint-interval" => {
                let parsed: usize = value()?.parse()?;
                if parsed == 0 {
                    return Err("--checkpoint-interval must be greater than zero".into());
                }
                spec.checkpoint_interval = parsed;
            }
            "--nodes" => {
                let value = value()?;
                let (label, files) = value.split_once('=').ok_or("--nodes Label=FILE")?;
                spec.nodes.push((label.to_string(), split_files(files)));
            }
            "--relationships" => {
                let value = value()?;
                let (head, files) = value
                    .split_once('=')
                    .ok_or("--relationships TYPE:Src:Dst=FILE")?;
                let parts: Vec<_> = head.split(':').collect();
                let [rel_type, source, target] = parts[..] else {
                    return Err("--relationships TYPE:Src:Dst=FILE".into());
                };
                spec.relationships.push((
                    rel_type.to_string(),
                    source.to_string(),
                    target.to_string(),
                    split_files(files),
                ));
            }
            "--foreign-key" => {
                let value = value()?;
                let (column, target) = value
                    .split_once('=')
                    .ok_or("--foreign-key Label.col=TYPE:Label[:in]")?;
                let (label, column) = column.split_once('.').ok_or("--foreign-key Label.col")?;
                let parts: Vec<_> = target.split(':').collect();
                let (rel_type, other, incoming) = match parts[..] {
                    [rel_type, other] => (rel_type, other, false),
                    [rel_type, other, "in"] => (rel_type, other, true),
                    _ => return Err("--foreign-key Label.col=TYPE:Label[:in]".into()),
                };
                spec.foreign_keys.insert(
                    (label.to_string(), column.to_string()),
                    (rel_type.to_string(), other.to_string(), incoming),
                );
            }
            "--list" => {
                let value = value()?;
                let (label, column) = value.split_once('.').ok_or("--list Label.col")?;
                spec.lists.insert((label.to_string(), column.to_string()));
            }
            "--datetime-millis" => {
                spec.column_types
                    .insert(value()?, ColumnType::DateTimeMillis);
            }
            "--date-millis" => {
                spec.column_types.insert(value()?, ColumnType::DateMillis);
            }
            "--index" => {
                let value = value()?;
                let (label, property) = value.split_once('.').ok_or("--index Label.prop")?;
                spec.indexes.push((label.to_string(), property.to_string()));
            }
            "--ldbc-snb-interactive-v1" => {
                let directory = PathBuf::from(value()?);
                ldbc_snb_interactive_v1(&mut spec, &directory)?;
            }
            other => return Err(format!("unknown argument {other}").into()),
        }
    }
    Ok(spec)
}

fn single_char(value: &str) -> Result<char> {
    let mut chars = value.chars();
    match (chars.next(), chars.next()) {
        (Some(c), None) => Ok(c),
        _ if value == "\\t" => Ok('\t'),
        _ => Err(format!("delimiter must be one character: {value:?}").into()),
    }
}

fn split_files(files: &str) -> Vec<PathBuf> {
    files.split(',').map(PathBuf::from).collect()
}

/// LDBC SNB Interactive v1 Datagen 1.0.0 `CsvCompositeMergeForeign` output.
/// Labels and relationship types follow the LDBC reference Cypher queries,
/// except that Post and Comment are separate labels without a shared
/// `Message` label (one label per imported node).
fn ldbc_snb_interactive_v1(spec: &mut Spec, root: &Path) -> Result<()> {
    spec.delimiter = '|';
    spec.array_delimiter = ';';
    let file = |dir: &str, name: &str| -> Result<Vec<PathBuf>> {
        let directory = root.join(dir);
        let mut files: Vec<_> = std::fs::read_dir(&directory)?
            .filter_map(|entry| entry.ok().map(|entry| entry.path()))
            .filter(|path| {
                path.file_name()
                    .and_then(|name| name.to_str())
                    .is_some_and(|file| {
                        file.strip_prefix(name)
                            .and_then(|rest| rest.strip_prefix('_'))
                            .is_some_and(|rest| {
                                rest.ends_with(".csv")
                                    && rest.chars().next().is_some_and(|c| c.is_ascii_digit())
                            })
                    })
            })
            .collect();
        files.sort();
        if files.is_empty() {
            return Err(format!("no {name}_*.csv in {}", directory.display()).into());
        }
        Ok(files)
    };
    for (label, dir, name) in [
        ("Place", "static", "place"),
        ("Organisation", "static", "organisation"),
        ("TagClass", "static", "tagclass"),
        ("Tag", "static", "tag"),
        ("Person", "dynamic", "person"),
        ("Forum", "dynamic", "forum"),
        ("Post", "dynamic", "post"),
        ("Comment", "dynamic", "comment"),
    ] {
        spec.nodes.push((label.to_string(), file(dir, name)?));
    }
    for (rel_type, source, target, name) in [
        ("HAS_TAG", "Comment", "Tag", "comment_hasTag_tag"),
        ("HAS_TAG", "Forum", "Tag", "forum_hasTag_tag"),
        ("HAS_TAG", "Post", "Tag", "post_hasTag_tag"),
        ("HAS_MEMBER", "Forum", "Person", "forum_hasMember_person"),
        ("HAS_INTEREST", "Person", "Tag", "person_hasInterest_tag"),
        ("KNOWS", "Person", "Person", "person_knows_person"),
        ("LIKES", "Person", "Comment", "person_likes_comment"),
        ("LIKES", "Person", "Post", "person_likes_post"),
        (
            "STUDY_AT",
            "Person",
            "Organisation",
            "person_studyAt_organisation",
        ),
        (
            "WORK_AT",
            "Person",
            "Organisation",
            "person_workAt_organisation",
        ),
    ] {
        spec.relationships.push((
            rel_type.to_string(),
            source.to_string(),
            target.to_string(),
            file("dynamic", name)?,
        ));
    }
    for (label, column, rel_type, other, incoming) in [
        ("Place", "isPartOf", "IS_PART_OF", "Place", false),
        ("Organisation", "place", "IS_LOCATED_IN", "Place", false),
        (
            "TagClass",
            "isSubclassOf",
            "IS_SUBCLASS_OF",
            "TagClass",
            false,
        ),
        ("Tag", "hasType", "HAS_TYPE", "TagClass", false),
        ("Person", "place", "IS_LOCATED_IN", "Place", false),
        ("Forum", "moderator", "HAS_MODERATOR", "Person", false),
        ("Post", "creator", "HAS_CREATOR", "Person", false),
        ("Post", "Forum.id", "CONTAINER_OF", "Forum", true),
        ("Post", "place", "IS_LOCATED_IN", "Place", false),
        ("Comment", "creator", "HAS_CREATOR", "Person", false),
        ("Comment", "place", "IS_LOCATED_IN", "Place", false),
        ("Comment", "replyOfPost", "REPLY_OF", "Post", false),
        ("Comment", "replyOfComment", "REPLY_OF", "Comment", false),
    ] {
        spec.foreign_keys.insert(
            (label.to_string(), column.to_string()),
            (rel_type.to_string(), other.to_string(), incoming),
        );
    }
    // LongDateFormatter: every timestamp is epoch milliseconds (UTC).
    for column in ["creationDate", "joinDate"] {
        spec.column_types
            .insert(column.to_string(), ColumnType::DateTimeMillis);
    }
    spec.column_types
        .insert("birthday".to_string(), ColumnType::DateMillis);
    for (label, column) in [("Person", "language"), ("Person", "email")] {
        spec.lists.insert((label.to_string(), column.to_string()));
    }
    for label in [
        "Place",
        "Organisation",
        "TagClass",
        "Tag",
        "Person",
        "Forum",
        "Post",
        "Comment",
    ] {
        spec.indexes.push((label.to_string(), "id".to_string()));
    }
    spec.indexes.push(("Tag".to_string(), "name".to_string()));
    spec.indexes
        .push(("TagClass".to_string(), "name".to_string()));
    spec.indexes.push(("Place".to_string(), "name".to_string()));
    Ok(())
}

/// Opens a delimited file, parses its header, and returns the reader positioned
/// at the first data row along with that byte offset for optional re-scan.
fn open_csv(
    path: &Path,
    delimiter: char,
    relationship: bool,
    line_buf: &mut String,
    fields: &mut LineFields,
) -> Result<(BufReader<File>, Vec<Column>, u64)> {
    let mut reader = BufReader::new(File::open(path)?);
    line_buf.clear();
    let n = reader.read_line(line_buf)?;
    if n == 0 {
        return Err(format!("{} is empty", path.display()).into());
    }
    let header_line = line_buf.trim_end_matches('\n').trim_end_matches('\r');
    split_line_into(header_line, delimiter, fields);
    let neo4j_style = fields.as_slice().iter().any(|name| name.contains(':'));
    let columns = fields
        .as_slice()
        .iter()
        .enumerate()
        .map(|(index, name)| {
            if neo4j_style {
                neo4j_column(name)
            } else if relationship && index == 0 {
                Ok(Column::StartId(String::new()))
            } else if relationship && index == 1 {
                Ok(Column::EndId(String::new()))
            } else if !relationship && index == 0 {
                Ok(Column::Id(String::new(), "id".to_string()))
            } else {
                Ok(Column::Property(name.clone(), ColumnType::Inferred))
            }
        })
        .collect::<Result<Vec<_>>>()?;
    let data_offset = reader.stream_position()?;
    Ok((reader, columns, data_offset))
}

/// Streams every non-empty row from `reader`, reusing `line_buf` and `fields`.
fn for_each_row(
    path: &Path,
    delimiter: char,
    expected_cols: usize,
    reader: &mut BufReader<File>,
    line_buf: &mut String,
    fields: &mut LineFields,
    mut on_row: impl FnMut(&[String]) -> Result<bool>,
) -> Result<()> {
    let mut line_no: u64 = 1;
    loop {
        line_buf.clear();
        let n = reader.read_line(line_buf)?;
        if n == 0 {
            break;
        }
        line_no += 1;
        let line = line_buf.trim_end_matches('\n').trim_end_matches('\r');
        if line.is_empty() {
            continue;
        }
        split_line_into(line, delimiter, fields);
        if fields.len != expected_cols {
            return Err(format!(
                "{}:{} has {} fields, header has {}",
                path.display(),
                line_no,
                fields.len,
                expected_cols
            )
            .into());
        }
        if !on_row(fields.as_slice())? {
            break;
        }
    }
    Ok(())
}

/// Splits one line into a reusable `LineFields` buffer, honouring double
/// quotes with `""` escapes.
fn split_line_into(line: &str, delimiter: char, out: &mut LineFields) {
    out.clear();
    if !line.contains('"') {
        for part in line.split(delimiter) {
            out.push_str(part);
        }
        return;
    }
    let mut field = out.next_empty_slot();
    let mut quoted = false;
    let mut chars = line.chars().peekable();
    while let Some(c) = chars.next() {
        match c {
            '"' if quoted && chars.peek() == Some(&'"') => {
                field.push('"');
                chars.next();
            }
            '"' => quoted = !quoted,
            c if c == delimiter && !quoted => {
                field = out.next_empty_slot();
            }
            c => field.push(c),
        }
    }
}

fn neo4j_column(name: &str) -> Result<Column> {
    let (field, annotation) = name.rsplit_once(':').unwrap_or((name, ""));
    let group = |annotation: &str, prefix: &str| {
        annotation.strip_prefix(prefix).map(|rest| {
            rest.trim_start_matches('(')
                .trim_end_matches(')')
                .to_string()
        })
    };
    if let Some(group) = group(annotation, "ID") {
        let property = if field.is_empty() { "id" } else { field };
        return Ok(Column::Id(group, property.to_string()));
    }
    if let Some(group) = group(annotation, "START_ID") {
        return Ok(Column::StartId(group));
    }
    if let Some(group) = group(annotation, "END_ID") {
        return Ok(Column::EndId(group));
    }
    let column_type = match annotation.to_ascii_lowercase().as_str() {
        "" => ColumnType::Inferred,
        "int" | "long" | "short" | "byte" => ColumnType::Int,
        "float" | "double" => ColumnType::Float,
        "boolean" => ColumnType::Bool,
        "string" | "char" => ColumnType::String,
        "int[]" | "long[]" => ColumnType::IntArray,
        "string[]" => ColumnType::StringArray,
        "type" => return Ok(Column::Type),
        "label" => return Ok(Column::Label),
        "ignore" => return Ok(Column::Ignore),
        other => return Err(format!("unsupported column type {other:?} in {name:?}").into()),
    };
    Ok(Column::Property(field.to_string(), column_type))
}

fn widen_scalar(current: ColumnType, value: &str) -> ColumnType {
    if value.is_empty() || current == ColumnType::String {
        return current;
    }
    let mut ty = current;
    if ty == ColumnType::Int && value.parse::<i64>().is_err() {
        ty = ColumnType::Float;
    }
    if ty == ColumnType::Float && value.parse::<f64>().is_err() {
        return ColumnType::String;
    }
    ty
}

fn convert(value: &str, column_type: ColumnType, array_delimiter: char) -> Result<Option<Value>> {
    if value.is_empty() {
        return Ok(None);
    }
    Ok(Some(match column_type {
        ColumnType::Int => Value::Int(value.parse()?),
        ColumnType::Float => Value::Float(value.parse()?),
        ColumnType::Bool => Value::Bool(value.eq_ignore_ascii_case("true")),
        ColumnType::String | ColumnType::Inferred => Value::String(value.to_string()),
        ColumnType::IntArray => Value::List(
            value
                .split(array_delimiter)
                .map(|item| item.parse().map(Value::Int))
                .collect::<std::result::Result<_, _>>()?,
        ),
        ColumnType::StringArray => Value::List(
            value
                .split(array_delimiter)
                .map(|item| Value::String(item.to_string()))
                .collect(),
        ),
        ColumnType::DateTimeMillis => {
            let millis: i64 = value.parse()?;
            hawdb::temporal::from_epoch_millis(millis)
                .map_err(|error| format!("bad epoch millis {value}: {error:?}"))?
        }
        ColumnType::DateMillis => {
            let millis: i64 = value.parse()?;
            let instant = hawdb::temporal::OffsetDateTime::from_unix_timestamp_nanos(
                i128::from(millis) * 1_000_000,
            )
            .map_err(|error| format!("bad epoch millis {value}: {error}"))?;
            Value::Date(instant.date())
        }
    }))
}

fn declared_type(spec: &Spec, name: &str, declared: ColumnType) -> ColumnType {
    if declared != ColumnType::Inferred {
        return declared;
    }
    spec.column_types.get(name).copied().unwrap_or(declared)
}

/// Resolves column types in a zero-retention streaming pass when at least one
/// column requires inference, rewinding `reader` back to `data_offset`.
#[allow(clippy::too_many_arguments)]
fn resolve_column_types(
    path: &Path,
    spec: &Spec,
    label: Option<&str>,
    columns: &[Column],
    reader: &mut BufReader<File>,
    data_offset: u64,
    line_buf: &mut String,
    fields: &mut LineFields,
) -> Result<Vec<ColumnType>> {
    let mut types = Vec::with_capacity(columns.len());
    let mut is_list = vec![false; columns.len()];
    let mut infer_indices = Vec::new();
    for (index, column) in columns.iter().enumerate() {
        match column {
            Column::Property(name, declared) => {
                if let Some(label) = label
                    && spec
                        .foreign_keys
                        .contains_key(&(label.to_string(), name.clone()))
                {
                    types.push(ColumnType::String);
                    continue;
                }
                let declared = declared_type(spec, name, *declared);
                if declared != ColumnType::Inferred {
                    types.push(declared);
                } else {
                    if let Some(label) = label
                        && spec.lists.contains(&(label.to_string(), name.clone()))
                    {
                        is_list[index] = true;
                    }
                    types.push(ColumnType::Int);
                    infer_indices.push(index);
                }
            }
            Column::Id(..) => {
                types.push(ColumnType::Int);
                infer_indices.push(index);
            }
            _ => types.push(ColumnType::String),
        }
    }

    if !infer_indices.is_empty() {
        let mut remaining = infer_indices.len();
        for_each_row(
            path,
            spec.delimiter,
            columns.len(),
            reader,
            line_buf,
            fields,
            |row| {
                for &index in &infer_indices {
                    if types[index] == ColumnType::String {
                        continue;
                    }
                    let before = types[index];
                    let after = if is_list[index] {
                        let mut ty = before;
                        for item in row[index].split(spec.array_delimiter) {
                            if !item.is_empty() {
                                ty = widen_scalar(ty, item);
                                if ty == ColumnType::String {
                                    break;
                                }
                            }
                        }
                        ty
                    } else {
                        widen_scalar(before, &row[index])
                    };
                    types[index] = after;
                    if after == ColumnType::String {
                        remaining -= 1;
                    }
                }
                Ok(remaining > 0)
            },
        )?;
        reader.seek(SeekFrom::Start(data_offset))?;
        for &index in &infer_indices {
            if is_list[index] {
                types[index] = match types[index] {
                    ColumnType::Int => ColumnType::IntArray,
                    _ => ColumnType::StringArray,
                };
            }
        }
    }
    Ok(types)
}

fn stream_import(spec: &Spec, writer: &mut BatchWriter) -> Result<(u64, u64)> {
    // Keys are (id group, external id); plain files use the node label as group.
    let mut node_ids = IdMap::default();
    let mut fk_specs: Vec<FkSpec> = Vec::new();
    let mut pending_foreign_keys: Vec<PendingForeignKey> = Vec::new();
    let mut next_node_id: u64 = 0;
    let mut line_buf = String::new();
    let mut fields = LineFields::default();

    for (label, files) in &spec.nodes {
        for path in files {
            let (mut reader, columns, data_offset) =
                open_csv(path, spec.delimiter, false, &mut line_buf, &mut fields)?;
            let types = resolve_column_types(
                path,
                spec,
                Some(label),
                &columns,
                &mut reader,
                data_offset,
                &mut line_buf,
                &mut fields,
            )?;

            // Precompute per-column FK spec index once per file header.
            let mut col_fk_idx: Vec<Option<u32>> = vec![None; columns.len()];
            for (index, column) in columns.iter().enumerate() {
                if let Column::Property(name, _) = column
                    && let Some((rel_type, other, incoming)) =
                        spec.foreign_keys.get(&(label.clone(), name.clone()))
                {
                    let spec_idx = u32::try_from(fk_specs.len())
                        .map_err(|_| "too many foreign-key specifications")?;
                    fk_specs.push(FkSpec {
                        rel_type: rel_type.clone(),
                        target_group: other.clone(),
                        incoming: *incoming,
                    });
                    col_fk_idx[index] = Some(spec_idx);
                }
            }

            // Precompute the ID column's group name once per file header.
            let mut col_id_group: Vec<Option<String>> = vec![None; columns.len()];
            for (index, column) in columns.iter().enumerate() {
                if let Column::Id(group, _) = column {
                    col_id_group[index] = Some(if group.is_empty() {
                        label.clone()
                    } else {
                        group.clone()
                    });
                }
            }

            for_each_row(
                path,
                spec.delimiter,
                columns.len(),
                &mut reader,
                &mut line_buf,
                &mut fields,
                |row| {
                    let id = NodeId(next_node_id);
                    next_node_id += 1;
                    let mut row_label: Option<String> = None;
                    let mut properties = BTreeMap::new();
                    for (index, column) in columns.iter().enumerate() {
                        let field = &row[index];
                        match column {
                            Column::Id(_, property) => {
                                let group = col_id_group[index].as_deref().expect("id group");
                                if node_ids.group_mut(group).insert(field, id).is_some() {
                                    return Err(format!("duplicate {label} id {field}").into());
                                }
                                if let Some(value) =
                                    convert(field, types[index], spec.array_delimiter)?
                                {
                                    properties.insert(property.clone(), value);
                                }
                            }
                            Column::Label => row_label = Some(field.clone()),
                            Column::Property(name, _) => {
                                if let Some(spec_idx) = col_fk_idx[index] {
                                    if !field.is_empty() {
                                        pending_foreign_keys.push(PendingForeignKey {
                                            source_node: id,
                                            target_key: CompactKey::from_key(field),
                                            spec_idx,
                                        });
                                    }
                                } else if let Some(value) =
                                    convert(field, types[index], spec.array_delimiter)?
                                {
                                    properties.insert(name.clone(), value);
                                }
                            }
                            _ => {}
                        }
                    }
                    let final_label = row_label.unwrap_or_else(|| label.clone());
                    writer.push_node((id, final_label, properties))?;
                    Ok(true)
                },
            )?;
        }
    }
    writer.flush_nodes()?;

    let mut next_rel_id: u64 = 0;
    for fk in pending_foreign_keys {
        let fk_spec = &fk_specs[fk.spec_idx as usize];
        let other = node_ids
            .group(&fk_spec.target_group)
            .and_then(|group| group.get_compact(&fk.target_key))
            .ok_or_else(|| format!("unknown {} id {}", fk_spec.target_group, fk.target_key))?;
        let (source, target) = if fk_spec.incoming {
            (other, fk.source_node)
        } else {
            (fk.source_node, other)
        };
        let id = RelId(next_rel_id);
        next_rel_id += 1;
        writer.push_rel((
            id,
            source,
            target,
            fk_spec.rel_type.clone(),
            BTreeMap::new(),
        ))?;
    }
    drop(fk_specs);

    for (rel_type, source_label, target_label, files) in &spec.relationships {
        for path in files {
            let (mut reader, columns, data_offset) =
                open_csv(path, spec.delimiter, true, &mut line_buf, &mut fields)?;
            let types = resolve_column_types(
                path,
                spec,
                None,
                &columns,
                &mut reader,
                data_offset,
                &mut line_buf,
                &mut fields,
            )?;

            let mut start_group_name = source_label.as_str();
            let mut end_group_name = target_label.as_str();
            for column in &columns {
                match column {
                    Column::StartId(group) if !group.is_empty() => start_group_name = group,
                    Column::EndId(group) if !group.is_empty() => end_group_name = group,
                    _ => {}
                }
            }
            let start_group = node_ids.group(start_group_name);
            let end_group = node_ids.group(end_group_name);

            for_each_row(
                path,
                spec.delimiter,
                columns.len(),
                &mut reader,
                &mut line_buf,
                &mut fields,
                |row| {
                    let mut source = None;
                    let mut target = None;
                    let mut row_type: Option<String> = None;
                    let mut properties = BTreeMap::new();
                    for (index, column) in columns.iter().enumerate() {
                        let field = &row[index];
                        match column {
                            Column::StartId(_) => {
                                source = Some(
                                    start_group.and_then(|group| group.get(field)).ok_or_else(
                                        || format!("unknown {start_group_name} id {field}"),
                                    )?,
                                );
                            }
                            Column::EndId(_) => {
                                target =
                                    Some(end_group.and_then(|group| group.get(field)).ok_or_else(
                                        || format!("unknown {end_group_name} id {field}"),
                                    )?);
                            }
                            Column::Type => row_type = Some(field.clone()),
                            Column::Property(name, _) => {
                                if let Some(value) =
                                    convert(field, types[index], spec.array_delimiter)?
                                {
                                    properties.insert(name.clone(), value);
                                }
                            }
                            _ => {}
                        }
                    }
                    let (Some(source), Some(target)) = (source, target) else {
                        return Err(format!("{} lacks start or end id", path.display()).into());
                    };
                    let id = RelId(next_rel_id);
                    next_rel_id += 1;
                    let final_type = row_type.unwrap_or_else(|| rel_type.clone());
                    writer.push_rel((id, source, target, final_type, properties))?;
                    Ok(true)
                },
            )?;
        }
    }
    writer.flush_rels()?;
    drop(node_ids);
    Ok((next_node_id, next_rel_id))
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicU64, Ordering};

    fn unique_temp_dir(label: &str) -> PathBuf {
        static SEQ: AtomicU64 = AtomicU64::new(0);
        let nanos = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let dir = std::env::temp_dir().join(format!(
            "hawdb_graph_csv_import_{label}_{}_{nanos}_{}",
            std::process::id(),
            SEQ.fetch_add(1, Ordering::Relaxed)
        ));
        std::fs::create_dir_all(&dir).unwrap();
        dir
    }

    #[test]
    fn canonical_i64_distinguishes_non_canonical_forms() {
        assert_eq!(parse_canonical_i64("0"), Some(0));
        assert_eq!(parse_canonical_i64("1"), Some(1));
        assert_eq!(parse_canonical_i64("-42"), Some(-42));
        assert_eq!(parse_canonical_i64("-9223372036854775808"), Some(i64::MIN));
        assert_eq!(parse_canonical_i64("9223372036854775807"), Some(i64::MAX));
        assert_eq!(parse_canonical_i64(""), None);
        assert_eq!(parse_canonical_i64("-"), None);
        assert_eq!(parse_canonical_i64("-0"), None);
        assert_eq!(parse_canonical_i64("00"), None);
        assert_eq!(parse_canonical_i64("01"), None);
        assert_eq!(parse_canonical_i64("-01"), None);
        assert_eq!(parse_canonical_i64("+1"), None);
        assert_eq!(parse_canonical_i64("9223372036854775808"), None);
        assert_eq!(parse_canonical_i64("p1"), None);
    }

    #[test]
    fn split_line_into_reuses_slots_and_handles_quotes() {
        let mut fields = LineFields::default();
        split_line_into("1|alice|30", '|', &mut fields);
        assert_eq!(fields.as_slice(), &["1", "alice", "30"]);

        split_line_into("2|\"bob|\"\"quoted\"\"\"|", '|', &mut fields);
        assert_eq!(fields.as_slice(), &["2", "bob|\"quoted\"", ""]);

        split_line_into("3|carol", '|', &mut fields);
        assert_eq!(fields.as_slice(), &["3", "carol"]);
    }

    #[test]
    fn streaming_import_preserves_types_fks_indexes_and_non_canonical_ids() {
        let root = unique_temp_dir("e2e");
        let places = root.join("places.csv");
        std::fs::write(&places, "id|name\n1|Earth\n2|Mars\n").unwrap();

        let people = root.join("people.csv");
        std::fs::write(
            &people,
            "id|name|score|home|langs|created\n\
             0|Zero|1|1|en;zh|1325376000000\n\
             -0|NegZero|2.5|2|fr|1325462400000\n\
             1|One|3|1|de|1325548800000\n\
             01|LeadingZero|4|2|ja|1325635200000\n\
             +1|PlusOne|5|1|es|1325721600000\n",
        )
        .unwrap();

        let knows = root.join("knows.csv");
        std::fs::write(
            &knows,
            "Person.id|Person.id|weight\n\
             0|-0|10\n\
             1|01|2.25\n\
             01|+1|30\n",
        )
        .unwrap();

        let db_dir = root.join("db");
        let spec = parse_arguments(vec![
            "--database".into(),
            db_dir.display().to_string(),
            "--delimiter".into(),
            "|".into(),
            "--batch-size".into(),
            "2".into(),
            "--checkpoint-interval".into(),
            "3".into(),
            "--nodes".into(),
            format!("Person={}", people.display()),
            "--nodes".into(),
            format!("Place={}", places.display()),
            "--relationships".into(),
            format!("KNOWS:Person:Person={}", knows.display()),
            "--foreign-key".into(),
            "Person.home=LIVES_IN:Place".into(),
            "--list".into(),
            "Person.langs".into(),
            "--datetime-millis".into(),
            "created".into(),
            "--index".into(),
            "Person.name".into(),
        ])
        .unwrap();

        let (nodes, rels) = {
            let mut writer =
                BatchWriter::open(&db_dir, spec.batch_size, spec.checkpoint_interval).unwrap();
            let counts = stream_import(&spec, &mut writer).unwrap();
            for (label, prop) in &spec.indexes {
                writer.create_property_index(label, prop).unwrap();
            }
            writer.checkpoint().unwrap();
            counts
        };
        assert_eq!(nodes, 7);
        assert_eq!(rels, 8); // 5 FK + 3 KNOWS

        let mut property_index_files = Vec::new();
        let mut dirs = vec![db_dir.clone()];
        let branches_dir = db_dir.join("branches");
        if branches_dir.is_dir() {
            for branch in std::fs::read_dir(&branches_dir).unwrap().flatten() {
                let data_dir = branch.path().join("data");
                if data_dir.is_dir() {
                    dirs.push(data_dir);
                }
            }
        }
        for dir in dirs {
            for file in std::fs::read_dir(dir).unwrap().flatten() {
                if let Some(name) = file.file_name().to_str()
                    && name.starts_with("property-index.")
                    && name.ends_with(".hawdb")
                    && !name.ends_with(".manifest.hawdb")
                {
                    property_index_files.push(name.to_string());
                }
            }
        }
        assert!(
            property_index_files.len() <= 1,
            "expected at most one property-index generation, found {property_index_files:?}"
        );

        let mut db = Database::open(&db_dir).unwrap();

        let count = db.query("MATCH (p:Person) RETURN count(p) AS c").unwrap();
        assert_eq!(count.rows[0]["c"], Value::Int(5));

        let chain = db
            .query(
                "MATCH (a:Person {name: 'One'})-[r1:KNOWS]->(b:Person)-[r2:KNOWS]->(c:Person) \
                 RETURN b.name AS mid, c.name AS end, r1.weight AS w1, a.score AS s1",
            )
            .unwrap();
        assert_eq!(chain.rows.len(), 1);
        assert_eq!(chain.rows[0]["mid"], Value::String("LeadingZero".into()));
        assert_eq!(chain.rows[0]["end"], Value::String("PlusOne".into()));
        assert_eq!(chain.rows[0]["w1"], Value::Float(2.25));
        assert_eq!(chain.rows[0]["s1"], Value::Float(3.0));

        let fk = db
            .query("MATCH (:Person {name: 'Zero'})-[:LIVES_IN]->(pl:Place) RETURN pl.name AS name")
            .unwrap();
        assert_eq!(fk.rows[0]["name"], Value::String("Earth".into()));

        drop(db);
        let _ = std::fs::remove_dir_all(&root);
    }

    #[test]
    fn duplicate_id_and_unknown_endpoint_fail() {
        let root = unique_temp_dir("errors");
        let dup = root.join("dup.csv");
        std::fs::write(&dup, "id|name\n1|A\n1|B\n").unwrap();
        let db1 = root.join("db1");
        let spec = parse_arguments(vec![
            "--database".into(),
            db1.display().to_string(),
            "--delimiter".into(),
            "|".into(),
            "--nodes".into(),
            format!("Person={}", dup.display()),
        ])
        .unwrap();
        let mut writer =
            BatchWriter::open(&db1, spec.batch_size, spec.checkpoint_interval).unwrap();
        let err = stream_import(&spec, &mut writer).unwrap_err();
        assert!(err.to_string().contains("duplicate Person id 1"), "{err}");

        let nodes = root.join("nodes.csv");
        std::fs::write(&nodes, "id|name\n1|A\n").unwrap();
        let rels = root.join("rels.csv");
        std::fs::write(&rels, "src|dst\n1|999\n").unwrap();
        let db2 = root.join("db2");
        let spec2 = parse_arguments(vec![
            "--database".into(),
            db2.display().to_string(),
            "--delimiter".into(),
            "|".into(),
            "--nodes".into(),
            format!("Person={}", nodes.display()),
            "--relationships".into(),
            format!("KNOWS:Person:Person={}", rels.display()),
        ])
        .unwrap();
        let mut writer2 =
            BatchWriter::open(&db2, spec2.batch_size, spec2.checkpoint_interval).unwrap();
        let err2 = stream_import(&spec2, &mut writer2).unwrap_err();
        assert!(err2.to_string().contains("unknown Person id 999"), "{err2}");
        let _ = std::fs::remove_dir_all(&root);
    }
}
