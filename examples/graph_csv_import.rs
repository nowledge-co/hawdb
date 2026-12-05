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
//! delimiter into a List of inferred scalars. The import uses the storage
//! layer's empty-graph snapshot path, checkpoints once, and then creates the
//! requested indexes through Cypher.

use hawdb::{Database, DurabilityPolicy, Value};
use hawdb_core::schema::Catalog;
use hawdb_storage::config::WalReplayConfig;
use hawdb_storage::store::{GraphSnapshotNodeImport, GraphSnapshotRelationshipImport, GraphStore};
use hawdb_storage::{NodeId, RelId};
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::fs::File;
use std::io::{BufRead, BufReader};
use std::path::{Path, PathBuf};
use std::time::Instant;

type Error = Box<dyn std::error::Error>;
type Result<T> = std::result::Result<T, Error>;

#[derive(Default)]
struct Spec {
    database: Option<PathBuf>,
    delimiter: char,
    array_delimiter: char,
    nodes: Vec<(String, Vec<PathBuf>)>,
    relationships: Vec<(String, String, String, Vec<PathBuf>)>,
    foreign_keys: BTreeMap<(String, String), (String, String, bool)>,
    lists: BTreeSet<(String, String)>,
    indexes: Vec<(String, String)>,
    /// Column name -> declared type for otherwise unannotated columns, used
    /// for epoch-millisecond temporal columns.
    column_types: BTreeMap<String, ColumnType>,
}

#[derive(Clone, Copy, PartialEq)]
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

#[derive(Clone)]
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

/// Rows of one file, kept as strings until every value of a column is seen.
struct Table {
    columns: Vec<Column>,
    rows: Vec<Vec<String>>,
}

fn main() -> Result<()> {
    let spec = parse_arguments(std::env::args().skip(1).collect())?;
    let database = spec.database.clone().ok_or("--database is required")?;
    if database.exists() && std::fs::read_dir(&database)?.next().is_some() {
        return Err(format!("{} must be empty or absent", database.display()).into());
    }
    let started = Instant::now();
    let (nodes, relationships) = build_rows(&spec)?;
    let parsed = started.elapsed();
    let node_count = nodes.len();
    let relationship_count = relationships.len();
    {
        let mut catalog = Catalog::default();
        // The import is offline and all-or-nothing: one batch, one checkpoint.
        let mut store = GraphStore::open_with_durability_and_replay_config(
            &database,
            &mut catalog,
            DurabilityPolicy::SyncOnCheckpoint,
            WalReplayConfig {
                max_batch_operations: Some(node_count + relationship_count),
                // The whole graph is a single WAL record; lift the per-record,
                // replay and checkpoint size caps for this offline session only.
                max_record_bytes: None,
                max_entries: None,
                max_bytes: None,
                max_checkpoint_encoded_bytes: None,
                max_checkpoint_decoded_bytes: None,
                ..WalReplayConfig::default()
            },
        )?;
        eprintln!("parsed {node_count} nodes, {relationship_count} relationships in {parsed:?}");
        store.import_graph_snapshot_rows(&mut catalog, nodes, relationships)?;
        eprintln!("snapshot rows applied at {:?}", started.elapsed());
        store.checkpoint(&catalog)?;
        eprintln!("graph checkpoint at {:?}", started.elapsed());
    }
    let imported = started.elapsed();
    let mut db = Database::open(&database)?;
    eprintln!("database opened at {:?}", started.elapsed());
    for (label, property) in &spec.indexes {
        db.query(&format!("CREATE INDEX ON :{label}({property})"))?;
    }
    eprintln!("indexes created at {:?}", started.elapsed());
    db.checkpoint()?;
    println!(
        "{{\"nodes\":{node_count},\"relationships\":{relationship_count},\"parse_ms\":{},\"import_ms\":{},\"total_ms\":{}}}",
        parsed.as_millis(),
        (imported - parsed).as_millis(),
        started.elapsed().as_millis()
    );
    Ok(())
}

fn parse_arguments(arguments: Vec<String>) -> Result<Spec> {
    let mut spec = Spec {
        delimiter: ',',
        array_delimiter: ';',
        ..Spec::default()
    };
    let mut iter = arguments.into_iter();
    while let Some(flag) = iter.next() {
        let mut value = || iter.next().ok_or_else(|| format!("{flag} needs a value"));
        match flag.as_str() {
            "--database" => spec.database = Some(PathBuf::from(value()?)),
            "--delimiter" => spec.delimiter = single_char(&value()?)?,
            "--array-delimiter" => spec.array_delimiter = single_char(&value()?)?,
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

fn read_table(path: &Path, delimiter: char, relationship: bool) -> Result<Table> {
    let mut lines = BufReader::new(File::open(path)?).lines();
    let header = lines
        .next()
        .ok_or_else(|| format!("{} is empty", path.display()))??;
    let header = split_line(header.trim_end_matches('\r'), delimiter);
    let neo4j_style = header.iter().any(|name| name.contains(':'));
    let columns = header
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
    let mut rows = Vec::new();
    for (number, line) in lines.enumerate() {
        let line = line?;
        let line = line.trim_end_matches('\r');
        if line.is_empty() {
            continue;
        }
        let fields = split_line(line, delimiter);
        if fields.len() != columns.len() {
            return Err(format!(
                "{}:{} has {} fields, header has {}",
                path.display(),
                number + 2,
                fields.len(),
                columns.len()
            )
            .into());
        }
        rows.push(fields);
    }
    Ok(Table { columns, rows })
}

/// Splits one line, honouring double quotes with `""` escapes.
fn split_line(line: &str, delimiter: char) -> Vec<String> {
    if !line.contains('"') {
        return line.split(delimiter).map(str::to_string).collect();
    }
    let mut fields = Vec::new();
    let mut field = String::new();
    let mut quoted = false;
    let mut chars = line.chars().peekable();
    while let Some(c) = chars.next() {
        match c {
            '"' if quoted && chars.peek() == Some(&'"') => {
                field.push('"');
                chars.next();
            }
            '"' => quoted = !quoted,
            c if c == delimiter && !quoted => fields.push(std::mem::take(&mut field)),
            c => field.push(c),
        }
    }
    fields.push(field);
    fields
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

fn infer(values: impl Iterator<Item = impl AsRef<str>>) -> ColumnType {
    let mut column_type = ColumnType::Int;
    for value in values {
        let value = value.as_ref();
        if value.is_empty() {
            continue;
        }
        if column_type == ColumnType::Int && value.parse::<i64>().is_err() {
            column_type = ColumnType::Float;
        }
        if column_type == ColumnType::Float && value.parse::<f64>().is_err() {
            return ColumnType::String;
        }
    }
    column_type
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

/// Resolves column types for a property column over all its rows.
fn resolve_type(
    table: &Table,
    index: usize,
    declared: ColumnType,
    list: bool,
    array_delimiter: char,
) -> ColumnType {
    if declared != ColumnType::Inferred {
        return declared;
    }
    if list {
        let items = table.rows.iter().flat_map(|row| {
            row[index]
                .split(array_delimiter)
                .filter(|item| !item.is_empty())
                .map(str::to_string)
                .collect::<Vec<_>>()
        });
        return match infer(items) {
            ColumnType::Int => ColumnType::IntArray,
            _ => ColumnType::StringArray,
        };
    }
    infer(table.rows.iter().map(|row| row[index].as_str()))
}

fn build_rows(
    spec: &Spec,
) -> Result<(
    Vec<GraphSnapshotNodeImport>,
    Vec<GraphSnapshotRelationshipImport>,
)> {
    // Keys are (id group, external id); plain files use the node label as group.
    let mut node_ids: HashMap<(String, String), NodeId> = HashMap::new();
    let mut nodes = Vec::new();
    let mut pending_foreign_keys = Vec::new();
    for (label, files) in &spec.nodes {
        for path in files {
            let table = read_table(path, spec.delimiter, false)?;
            let types: Vec<_> = table
                .columns
                .iter()
                .enumerate()
                .map(|(index, column)| match column {
                    Column::Property(name, declared) => {
                        let list = spec.lists.contains(&(label.clone(), name.clone()));
                        let declared = declared_type(spec, name, *declared);
                        resolve_type(&table, index, declared, list, spec.array_delimiter)
                    }
                    Column::Id(..) => infer(table.rows.iter().map(|row| row[index].as_str())),
                    _ => ColumnType::String,
                })
                .collect();
            for row in &table.rows {
                let id = NodeId(nodes.len() as u64);
                let mut row_label = label.clone();
                let mut properties = BTreeMap::new();
                for (index, column) in table.columns.iter().enumerate() {
                    let field = &row[index];
                    match column {
                        Column::Id(group, property) => {
                            let group = if group.is_empty() {
                                label.clone()
                            } else {
                                group.clone()
                            };
                            if node_ids.insert((group, field.clone()), id).is_some() {
                                return Err(format!("duplicate {label} id {field}").into());
                            }
                            if let Some(value) = convert(field, types[index], spec.array_delimiter)?
                            {
                                properties.insert(property.clone(), value);
                            }
                        }
                        Column::Label => row_label = field.clone(),
                        Column::Property(name, _) => {
                            if let Some(foreign_key) =
                                spec.foreign_keys.get(&(label.clone(), name.clone()))
                            {
                                if !field.is_empty() {
                                    pending_foreign_keys.push((id, field.clone(), foreign_key));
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
                nodes.push((id, row_label, properties));
            }
        }
    }
    let mut relationships = Vec::new();
    let lookup = |node_ids: &HashMap<(String, String), NodeId>, group: &str, key: &str| {
        node_ids
            .get(&(group.to_string(), key.to_string()))
            .copied()
            .ok_or_else(|| format!("unknown {group} id {key}"))
    };
    for (node, key, (rel_type, other, incoming)) in pending_foreign_keys {
        let other = lookup(&node_ids, other, &key)?;
        let (source, target) = if *incoming {
            (other, node)
        } else {
            (node, other)
        };
        let id = RelId(relationships.len() as u64);
        relationships.push((id, source, target, rel_type.clone(), BTreeMap::new()));
    }
    for (rel_type, source_label, target_label, files) in &spec.relationships {
        for path in files {
            let table = read_table(path, spec.delimiter, true)?;
            let types: Vec<_> = table
                .columns
                .iter()
                .enumerate()
                .map(|(index, column)| match column {
                    Column::Property(name, declared) => {
                        let declared = declared_type(spec, name, *declared);
                        resolve_type(&table, index, declared, false, spec.array_delimiter)
                    }
                    _ => ColumnType::String,
                })
                .collect();
            for row in &table.rows {
                let mut source = None;
                let mut target = None;
                let mut row_type = rel_type.clone();
                let mut properties = BTreeMap::new();
                for (index, column) in table.columns.iter().enumerate() {
                    let field = &row[index];
                    match column {
                        Column::StartId(group) => {
                            let group = if group.is_empty() {
                                source_label
                            } else {
                                group
                            };
                            source = Some(lookup(&node_ids, group, field)?);
                        }
                        Column::EndId(group) => {
                            let group = if group.is_empty() {
                                target_label
                            } else {
                                group
                            };
                            target = Some(lookup(&node_ids, group, field)?);
                        }
                        Column::Type => row_type = field.clone(),
                        Column::Property(name, _) => {
                            if let Some(value) = convert(field, types[index], spec.array_delimiter)?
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
                let id = RelId(relationships.len() as u64);
                relationships.push((id, source, target, row_type, properties));
            }
        }
    }
    Ok((nodes, relationships))
}
