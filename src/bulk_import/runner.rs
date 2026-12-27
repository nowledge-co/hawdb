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

//! Two-phase offline CSV import runner with fail-closed staging and rollback.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::fs::{self, File};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};

use hawdb_core::ids::{NodeId, RelId};
use hawdb_core::{HawDBError, Result, Value};
use hawdb_executor::load_csv::CsvRecordReader;

use super::header::{
    parse_node_header, parse_property_value, parse_relationship_header, semantic_error,
    NodeColumnRole, RelColumnRole,
};
use super::{
    BulkImportOptions, BulkImportPlan, BulkImportReport, NodeCsvSource, RelationshipCsvSource,
};
use crate::api::{Database, DatabaseConfig};
use crate::store::{DurabilityPolicy, GraphSnapshotNodeImport, GraphSnapshotRelationshipImport};

struct PendingForeignKey {
    source_file: PathBuf,
    line: u64,
    source_node: NodeId,
    target_group: String,
    target_key: String,
    rel_type: String,
}

enum TargetStage {
    NewPath {
        staging: PathBuf,
        destination: PathBuf,
        published: bool,
    },
    EmptyExistingDir {
        destination: PathBuf,
        committed: bool,
    },
}

impl TargetStage {
    fn prepare(destination: &Path) -> Result<Self> {
        match fs::symlink_metadata(destination) {
            Ok(meta) => {
                if !meta.is_dir() {
                    return Err(HawDBError::Storage(format!(
                        "bulk import: target '{}' exists and is not a directory",
                        destination.display()
                    )));
                }
                let mut entries = fs::read_dir(destination).map_err(|error| {
                    HawDBError::Storage(format!(
                        "bulk import: inspect target '{}': {error}",
                        destination.display()
                    ))
                })?;
                if entries.next().is_some() {
                    return Err(HawDBError::Storage(format!(
                        "bulk import: target directory '{}' is not empty",
                        destination.display()
                    )));
                }
                Ok(Self::EmptyExistingDir {
                    destination: destination.to_path_buf(),
                    committed: false,
                })
            }
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
                let name = destination.file_name().ok_or_else(|| {
                    HawDBError::Storage(format!(
                        "bulk import: target '{}' has no final path component",
                        destination.display()
                    ))
                })?;
                let parent = match destination.parent() {
                    Some(parent) if !parent.as_os_str().is_empty() => parent.to_path_buf(),
                    _ => PathBuf::from("."),
                };
                if !parent.is_dir() {
                    return Err(HawDBError::Storage(format!(
                        "bulk import: parent directory '{}' does not exist",
                        parent.display()
                    )));
                }
                static SEQUENCE: AtomicU64 = AtomicU64::new(0);
                let nonce = std::time::SystemTime::now()
                    .duration_since(std::time::UNIX_EPOCH)
                    .map_or(0, |elapsed| elapsed.as_nanos());
                let staging = parent.join(format!(
                    ".{}.hawdb-bulk-import-{}-{nonce}-{}",
                    name.to_string_lossy(),
                    std::process::id(),
                    SEQUENCE.fetch_add(1, Ordering::Relaxed)
                ));
                fs::create_dir(&staging).map_err(|error| {
                    HawDBError::Storage(format!(
                        "bulk import: create staging '{}': {error}",
                        staging.display()
                    ))
                })?;
                Ok(Self::NewPath {
                    staging,
                    destination: destination.to_path_buf(),
                    published: false,
                })
            }
            Err(error) => Err(HawDBError::Storage(format!(
                "bulk import: inspect target '{}': {error}",
                destination.display()
            ))),
        }
    }

    fn work_dir(&self) -> &Path {
        match self {
            Self::NewPath { staging, .. } => staging,
            Self::EmptyExistingDir { destination, .. } => destination,
        }
    }

    fn publish(mut self) -> Result<()> {
        match &mut self {
            Self::NewPath {
                staging,
                destination,
                published,
            } => {
                sync_directory(staging)?;
                if let Err(error) = hawdb_storage::file_io::rename_directory_new(
                    staging.as_path(),
                    destination.as_path(),
                ) {
                    if fs::symlink_metadata(staging).is_ok() {
                        return Err(HawDBError::Storage(format!(
                            "bulk import: publish '{}' failed ({error}); nothing was published",
                            destination.display()
                        )));
                    }
                    *published = true;
                    return Err(HawDBError::PublishOutcomeUnknown {
                        destination: destination.clone(),
                        message: format!("bulk import: the move reported {error}"),
                    });
                }
                *published = true;
                let parent = match destination.parent() {
                    Some(parent) if !parent.as_os_str().is_empty() => parent,
                    _ => Path::new("."),
                };
                sync_directory(parent).map_err(|error| HawDBError::PublishOutcomeUnknown {
                    destination: destination.clone(),
                    message: format!("bulk import: parent directory sync failed: {error}"),
                })?;
                Ok(())
            }
            Self::EmptyExistingDir {
                destination,
                committed,
            } => {
                sync_directory(destination)?;
                *committed = true;
                Ok(())
            }
        }
    }
}

impl Drop for TargetStage {
    fn drop(&mut self) {
        match self {
            Self::NewPath {
                staging,
                published: false,
                ..
            } => {
                let _ = fs::remove_dir_all(staging);
            }
            Self::EmptyExistingDir {
                destination,
                committed: false,
            } => {
                if let Ok(entries) = fs::read_dir(destination) {
                    for entry in entries.flatten() {
                        let path = entry.path();
                        if path.is_dir() {
                            let _ = fs::remove_dir_all(&path);
                        } else {
                            let _ = fs::remove_file(&path);
                        }
                    }
                }
            }
            _ => {}
        }
    }
}

#[cfg(unix)]
fn sync_directory(path: &Path) -> Result<()> {
    let dir = File::open(path).map_err(|error| {
        HawDBError::Storage(format!(
            "bulk import: open directory '{}' for sync: {error}",
            path.display()
        ))
    })?;
    dir.sync_all().map_err(|error| {
        HawDBError::Storage(format!(
            "bulk import: sync directory '{}': {error}",
            path.display()
        ))
    })
}

#[cfg(not(unix))]
fn sync_directory(_path: &Path) -> Result<()> {
    Ok(())
}

fn open_reader(
    path: &Path,
    delimiter: u8,
    options: &BulkImportOptions,
) -> Result<CsvRecordReader<File>> {
    let file = File::open(path).map_err(|error| {
        HawDBError::Storage(format!("bulk import: open '{}': {error}", path.display()))
    })?;
    let meta = file.metadata().map_err(|error| {
        HawDBError::Storage(format!("bulk import: stat '{}': {error}", path.display()))
    })?;
    if !meta.is_file() {
        return Err(HawDBError::Semantic(format!(
            "bulk import: '{}' is not a regular file",
            path.display()
        )));
    }
    if meta.len() > options.csv_limits.max_file_bytes {
        return Err(HawDBError::Semantic(format!(
            "bulk import: '{}' exceeds max_file_bytes {}",
            path.display(),
            options.csv_limits.max_file_bytes
        )));
    }
    CsvRecordReader::new(file, delimiter, options.csv_limits)
}

pub(super) fn execute(destination: &Path, plan: &BulkImportPlan) -> Result<BulkImportReport> {
    let stage = TargetStage::prepare(destination)?;
    let options = &plan.options;

    // Phase 1: open and strictly parse every node and relationship file BEFORE
    // publishing any database files so CSV/type/ID/endpoint errors leave an
    // existing empty target directory untouched.
    let mut id_map: HashMap<(String, String), NodeId> = HashMap::new();
    let mut nodes_out: Vec<GraphSnapshotNodeImport> = Vec::new();
    let mut pending_fks: Vec<PendingForeignKey> = Vec::new();
    let mut labels = BTreeSet::new();
    let mut rel_types = BTreeSet::new();
    let mut next_node_id: u64 = 1;

    for source in &plan.nodes {
        load_node_source(
            source,
            options,
            &mut id_map,
            &mut nodes_out,
            &mut pending_fks,
            &mut labels,
            &mut next_node_id,
        )?;
    }

    let mut rels_out: Vec<GraphSnapshotRelationshipImport> = Vec::new();
    let mut next_rel_id: u64 = 1;

    for source in &plan.relationships {
        load_relationship_source(
            source,
            options,
            &id_map,
            &mut rels_out,
            &mut rel_types,
            &mut next_rel_id,
        )?;
    }

    let mut fk_count: u64 = 0;
    for fk in pending_fks {
        let target_node = id_map
            .get(&(fk.target_group.clone(), fk.target_key.clone()))
            .copied()
            .ok_or_else(|| {
                semantic_error(
                    &fk.source_file,
                    Some(fk.line),
                    format!(
                        "foreign key references missing target node '{}' in group '{}'",
                        fk.target_key, fk.target_group
                    ),
                )
            })?;
        let rel_id = next_id(&mut next_rel_id, &fk.source_file, fk.line, "relationship")?;
        rel_types.insert(fk.rel_type.clone());
        rels_out.push((
            rel_id,
            fk.source_node,
            target_node,
            fk.rel_type,
            BTreeMap::new(),
        ));
        fk_count += 1;
    }

    let nodes_imported = nodes_out.len() as u64;
    let relationships_imported = rels_out.len() as u64;

    // Phase 2: open target database with SyncOnCheckpoint durability and commit
    // validated rows in bounded batches.
    let mut config = DatabaseConfig::default();
    if let Some(parent) = destination
        .parent()
        .filter(|parent| !parent.as_os_str().is_empty())
    {
        config.namespace_durability_anchor = Some(parent.to_path_buf());
    }
    let mut db = Database::open_with_durability_and_config(
        stage.work_dir(),
        DurabilityPolicy::SyncOnCheckpoint,
        config,
    )?;

    let batch_size = options.batch_size.get();
    let checkpoint_interval = options.checkpoint_interval.get() as u64;
    let mut since_checkpoint: u64 = 0;
    let mut checkpoints: u64 = 0;

    let mut nodes_iter = nodes_out.into_iter();
    loop {
        let batch: Vec<_> = nodes_iter.by_ref().take(batch_size).collect();
        if batch.is_empty() {
            break;
        }
        let count = batch.len() as u64;
        db.logical_dump_import_graph_batch(batch, Vec::new())?;
        since_checkpoint += count;
        if since_checkpoint >= checkpoint_interval {
            db.checkpoint()?;
            checkpoints += 1;
            since_checkpoint = 0;
        }
    }

    let mut rels_iter = rels_out.into_iter();
    loop {
        let batch: Vec<_> = rels_iter.by_ref().take(batch_size).collect();
        if batch.is_empty() {
            break;
        }
        let count = batch.len() as u64;
        db.logical_dump_import_graph_batch(Vec::new(), batch)?;
        since_checkpoint += count;
        if since_checkpoint >= checkpoint_interval {
            db.checkpoint()?;
            checkpoints += 1;
            since_checkpoint = 0;
        }
    }

    db.checkpoint()?;
    checkpoints += 1;

    let mut post_import_statements_executed = 0usize;
    for statement in &options.post_import_cypher {
        let trimmed = statement.trim();
        if trimmed.is_empty() {
            continue;
        }
        db.query(trimmed)?;
        post_import_statements_executed += 1;
    }
    if post_import_statements_executed > 0 {
        db.checkpoint()?;
        checkpoints += 1;
    }

    drop(db);
    stage.publish()?;

    Ok(BulkImportReport {
        nodes_imported,
        relationships_imported,
        foreign_key_relationships_imported: fk_count,
        labels: labels.into_iter().collect(),
        relationship_types: rel_types.into_iter().collect(),
        post_import_statements_executed,
        checkpoints,
    })
}

fn load_node_source(
    source: &NodeCsvSource,
    options: &BulkImportOptions,
    id_map: &mut HashMap<(String, String), NodeId>,
    nodes_out: &mut Vec<GraphSnapshotNodeImport>,
    pending_fks: &mut Vec<PendingForeignKey>,
    labels: &mut BTreeSet<String>,
    next_node_id: &mut u64,
) -> Result<()> {
    let delimiter = source.delimiter.unwrap_or(options.delimiter);
    let array_delimiter = source.array_delimiter.unwrap_or(options.array_delimiter);
    let mut reader = open_reader(&source.path, delimiter, options)?;
    let header_fields = reader.next_record()?.ok_or_else(|| {
        semantic_error(
            &source.path,
            None,
            "node CSV file is empty (missing header)",
        )
    })?;
    let header = parse_node_header(source, &header_fields)?;
    let expected_cols = header.columns.len();

    while let Some(fields) = reader.next_record()? {
        let line = reader.records();
        if fields.len() != expected_cols {
            return Err(semantic_error(
                &source.path,
                Some(line),
                format!("expected {expected_cols} columns, got {}", fields.len()),
            ));
        }

        let ext_id = fields[header.id_column]
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .ok_or_else(|| semantic_error(&source.path, Some(line), "node ID is empty"))?
            .to_string();

        let label = match header.label_column {
            Some(idx) => {
                let raw = fields[idx]
                    .as_deref()
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                    .ok_or_else(|| {
                        semantic_error(&source.path, Some(line), "node :LABEL is empty")
                    })?;
                if raw.contains(array_delimiter) {
                    return Err(semantic_error(
                        &source.path,
                        Some(line),
                        format!(
                            "multiple labels '{raw}' are not supported; HawDB stores one label per node"
                        ),
                    ));
                }
                raw.to_string()
            }
            None => header
                .default_label
                .clone()
                .expect("validated non-empty default_label"),
        };

        let key = (header.id_group.clone(), ext_id.clone());
        if id_map.contains_key(&key) {
            return Err(semantic_error(
                &source.path,
                Some(line),
                format!(
                    "duplicate node ID '{}' in group '{}'",
                    ext_id, header.id_group
                ),
            ));
        }
        let node_id = next_id(next_node_id, &source.path, line, "node")?;

        let mut properties = BTreeMap::new();
        for (idx, role) in header.columns.iter().enumerate() {
            let Some(raw) = fields[idx].as_deref() else {
                continue;
            };
            if raw.is_empty() {
                continue;
            }
            match role {
                NodeColumnRole::Id {
                    property_name: Some(name),
                } => {
                    let ty = source.column_types.get(name).copied();
                    let value = match source.format {
                        super::CsvHeaderFormat::Neo4jAdmin if ty.is_none() => {
                            Value::String(raw.to_string())
                        }
                        _ => parse_property_value(
                            &source.path,
                            line,
                            name,
                            raw,
                            ty,
                            false,
                            array_delimiter,
                        )?,
                    };
                    properties.insert(name.clone(), value);
                }
                NodeColumnRole::Id {
                    property_name: None,
                }
                | NodeColumnRole::Label
                | NodeColumnRole::Ignore => {}
                NodeColumnRole::Property {
                    name,
                    ty,
                    infer_list,
                } => {
                    let value = parse_property_value(
                        &source.path,
                        line,
                        name,
                        raw,
                        *ty,
                        *infer_list,
                        array_delimiter,
                    )?;
                    properties.insert(name.clone(), value);
                }
                NodeColumnRole::ForeignKey {
                    spec_index,
                    property_name,
                    ty,
                    infer_list,
                } => {
                    let spec = &source.foreign_keys[*spec_index];
                    let target_key = raw.trim();
                    if !target_key.is_empty() {
                        pending_fks.push(PendingForeignKey {
                            source_file: source.path.clone(),
                            line,
                            source_node: node_id,
                            target_group: spec.target_group.clone(),
                            target_key: target_key.to_string(),
                            rel_type: spec.rel_type.clone(),
                        });
                    }
                    if let Some(name) = property_name {
                        let value = parse_property_value(
                            &source.path,
                            line,
                            name,
                            raw,
                            *ty,
                            *infer_list,
                            array_delimiter,
                        )?;
                        properties.insert(name.clone(), value);
                    }
                }
            }
        }

        id_map.insert(key, node_id);
        labels.insert(label.clone());
        nodes_out.push((node_id, label, properties));
    }
    Ok(())
}

fn load_relationship_source(
    source: &RelationshipCsvSource,
    options: &BulkImportOptions,
    id_map: &HashMap<(String, String), NodeId>,
    rels_out: &mut Vec<GraphSnapshotRelationshipImport>,
    rel_types: &mut BTreeSet<String>,
    next_rel_id: &mut u64,
) -> Result<()> {
    let delimiter = source.delimiter.unwrap_or(options.delimiter);
    let array_delimiter = source.array_delimiter.unwrap_or(options.array_delimiter);
    let mut reader = open_reader(&source.path, delimiter, options)?;
    let header_fields = reader.next_record()?.ok_or_else(|| {
        semantic_error(
            &source.path,
            None,
            "relationship CSV file is empty (missing header)",
        )
    })?;
    let header = parse_relationship_header(source, &header_fields)?;
    let expected_cols = header.columns.len();

    while let Some(fields) = reader.next_record()? {
        let line = reader.records();
        if fields.len() != expected_cols {
            return Err(semantic_error(
                &source.path,
                Some(line),
                format!("expected {expected_cols} columns, got {}", fields.len()),
            ));
        }

        let start_key = fields[header.start_column]
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .ok_or_else(|| semantic_error(&source.path, Some(line), ":START_ID is empty"))?;
        let end_key = fields[header.end_column]
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .ok_or_else(|| semantic_error(&source.path, Some(line), ":END_ID is empty"))?;

        let source_node = id_map
            .get(&(header.source_group.clone(), start_key.to_string()))
            .copied()
            .ok_or_else(|| {
                semantic_error(
                    &source.path,
                    Some(line),
                    format!(
                        "relationship references missing source node '{}' in group '{}'",
                        start_key, header.source_group
                    ),
                )
            })?;
        let target_node = id_map
            .get(&(header.target_group.clone(), end_key.to_string()))
            .copied()
            .ok_or_else(|| {
                semantic_error(
                    &source.path,
                    Some(line),
                    format!(
                        "relationship references missing target node '{}' in group '{}'",
                        end_key, header.target_group
                    ),
                )
            })?;

        let rel_type = match header.type_column {
            Some(idx) => fields[idx]
                .as_deref()
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .ok_or_else(|| {
                    semantic_error(&source.path, Some(line), "relationship :TYPE is empty")
                })?
                .to_string(),
            None => header
                .default_type
                .clone()
                .expect("validated non-empty default_type"),
        };

        let mut properties = BTreeMap::new();
        for (idx, role) in header.columns.iter().enumerate() {
            let RelColumnRole::Property {
                name,
                ty,
                infer_list,
            } = role
            else {
                continue;
            };
            let Some(raw) = fields[idx].as_deref() else {
                continue;
            };
            if raw.is_empty() {
                continue;
            }
            let value = parse_property_value(
                &source.path,
                line,
                name,
                raw,
                *ty,
                *infer_list,
                array_delimiter,
            )?;
            properties.insert(name.clone(), value);
        }

        let rel_id = next_id(next_rel_id, &source.path, line, "relationship")?;
        rel_types.insert(rel_type.clone());
        rels_out.push((rel_id, source_node, target_node, rel_type, properties));
    }
    Ok(())
}

fn next_id<T>(counter: &mut u64, path: &Path, line: u64, kind: &str) -> Result<T>
where
    T: FromId,
{
    let id = *counter;
    *counter = counter
        .checked_add(1)
        .ok_or_else(|| semantic_error(path, Some(line), format!("{kind} ID overflow")))?;
    Ok(T::from_u64(id))
}

trait FromId {
    fn from_u64(id: u64) -> Self;
}

impl FromId for NodeId {
    fn from_u64(id: u64) -> Self {
        Self(id)
    }
}

impl FromId for RelId {
    fn from_u64(id: u64) -> Self {
        Self(id)
    }
}
