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
use std::fmt;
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
use hawdb_storage::config::CheckpointGenerationRetention;

/// Parses canonical base-10 signed 64-bit integers with zero allocation.
///
/// Non-canonical representations such as `"01"`, `"-0"`, `"+1"`, or values
/// overflowing `i64` return `None` so they stay distinct in the string table.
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
    fn contains(&self, key: &str) -> bool {
        match parse_canonical_i64(key) {
            Some(id) => self.ints.contains_key(&id),
            None => self.strs.contains_key(key),
        }
    }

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

    fn insert(&mut self, key: &str, node_id: NodeId) {
        match parse_canonical_i64(key) {
            Some(id) => {
                self.ints.insert(id, node_id);
            }
            None => {
                self.strs.insert(Box::from(key), node_id);
            }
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
    source_file: PathBuf,
    target_group: String,
    rel_type: String,
}

struct PendingForeignKey {
    spec_idx: u32,
    line: u64,
    source_node: NodeId,
    target_key: CompactKey,
}

struct StreamWriter {
    db: Database,
    batch_size: usize,
    checkpoint_interval: u64,
    since_checkpoint: u64,
    checkpoints: u64,
    node_batch: Vec<GraphSnapshotNodeImport>,
    rel_batch: Vec<GraphSnapshotRelationshipImport>,
}

impl StreamWriter {
    fn open(destination: &Path, work_dir: &Path, options: &BulkImportOptions) -> Result<Self> {
        let mut config = DatabaseConfig {
            // Offline import writes into a fresh staging directory; keeping only
            // the current checkpoint generation avoids retaining superseded
            // canonical/property-index/WAL generations on disk.
            checkpoint_generation_retention: CheckpointGenerationRetention::CurrentOnly,
            ..DatabaseConfig::default()
        };
        if let Some(parent) = destination
            .parent()
            .filter(|parent| !parent.as_os_str().is_empty())
        {
            config.namespace_durability_anchor = Some(parent.to_path_buf());
        }
        let db = Database::open_with_durability_and_config(
            work_dir,
            DurabilityPolicy::SyncOnCheckpoint,
            config,
        )?;
        Ok(Self {
            db,
            batch_size: options.batch_size.get(),
            checkpoint_interval: options.checkpoint_interval.get() as u64,
            since_checkpoint: 0,
            checkpoints: 0,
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
        self.db.logical_dump_import_graph_batch(batch, Vec::new())?;
        self.account_committed(count)
    }

    fn flush_rels(&mut self) -> Result<()> {
        if self.rel_batch.is_empty() {
            return Ok(());
        }
        let batch = std::mem::take(&mut self.rel_batch);
        let count = batch.len() as u64;
        self.db.logical_dump_import_graph_batch(Vec::new(), batch)?;
        self.account_committed(count)
    }

    fn account_committed(&mut self, count: u64) -> Result<()> {
        self.since_checkpoint += count;
        if self.since_checkpoint >= self.checkpoint_interval {
            self.db.checkpoint()?;
            self.checkpoints += 1;
            self.since_checkpoint = 0;
        }
        Ok(())
    }

    fn finish(mut self, post_import_cypher: &[String]) -> Result<(u64, usize)> {
        // Run post-import statements (typically CREATE INDEX) before the final
        // checkpoint so property projections are built once instead of writing
        // a full pre-index generation and retaining it alongside the indexed
        // generation after a second checkpoint.
        let mut post_import_statements_executed = 0usize;
        for statement in post_import_cypher {
            let trimmed = statement.trim();
            if trimmed.is_empty() {
                continue;
            }
            self.db.query(trimmed)?;
            post_import_statements_executed += 1;
        }
        self.db.checkpoint()?;
        self.checkpoints += 1;
        let checkpoints = self.checkpoints;
        drop(self);
        Ok((checkpoints, post_import_statements_executed))
    }
}

fn record_unique(set: &mut BTreeSet<String>, value: &str) {
    if !set.contains(value) {
        set.insert(value.to_string());
    }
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
                    HawDBError::or_stop(&error, || {
                        HawDBError::Storage(format!(
                            "bulk import: inspect target '{}': {error}",
                            destination.display()
                        ))
                    })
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
                    HawDBError::or_stop(&error, || {
                        HawDBError::Storage(format!(
                            "bulk import: create staging '{}': {error}",
                            staging.display()
                        ))
                    })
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
        HawDBError::or_stop(&error, || {
            HawDBError::Storage(format!(
                "bulk import: open directory '{}' for sync: {error}",
                path.display()
            ))
        })
    })?;
    dir.sync_all().map_err(|error| {
        HawDBError::or_stop(&error, || {
            HawDBError::Storage(format!(
                "bulk import: sync directory '{}': {error}",
                path.display()
            ))
        })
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
        HawDBError::or_stop(&error, || {
            HawDBError::Storage(format!("bulk import: open '{}': {error}", path.display()))
        })
    })?;
    let meta = file.metadata().map_err(|error| {
        HawDBError::or_stop(&error, || {
            HawDBError::Storage(format!("bulk import: stat '{}': {error}", path.display()))
        })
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
    let report = execute_staged(destination, stage.work_dir(), plan)?;
    stage.publish()?;
    Ok(report)
}

fn execute_staged(
    destination: &Path,
    work_dir: &Path,
    plan: &BulkImportPlan,
) -> Result<BulkImportReport> {
    let options = &plan.options;
    // Open the staged database up front with SyncOnCheckpoint durability and
    // stream validated rows directly in bounded batches. Any error drops
    // `writer` (closing all DB handles) before `TargetStage::drop` deletes the
    // staging directory or empties an existing empty target directory.
    let mut writer = StreamWriter::open(destination, work_dir, options)?;

    let mut id_map = IdMap::default();
    let mut fk_specs: Vec<FkSpec> = Vec::new();
    let mut pending_fks: Vec<PendingForeignKey> = Vec::new();
    let mut labels = BTreeSet::new();
    let mut rel_types = BTreeSet::new();
    let mut next_node_id: u64 = 1;
    let mut nodes_imported: u64 = 0;

    for source in &plan.nodes {
        nodes_imported += load_node_source(
            source,
            options,
            &mut id_map,
            &mut writer,
            &mut fk_specs,
            &mut pending_fks,
            &mut labels,
            &mut next_node_id,
        )?;
    }
    writer.flush_nodes()?;

    let mut next_rel_id: u64 = 1;
    let mut relationships_imported: u64 = 0;

    for source in &plan.relationships {
        relationships_imported += load_relationship_source(
            source,
            options,
            &id_map,
            &mut writer,
            &mut rel_types,
            &mut next_rel_id,
        )?;
    }

    let mut fk_count: u64 = 0;
    for fk in pending_fks {
        let spec = &fk_specs[fk.spec_idx as usize];
        let target_node = id_map
            .group(&spec.target_group)
            .and_then(|group| group.get_compact(&fk.target_key))
            .ok_or_else(|| {
                semantic_error(
                    &spec.source_file,
                    Some(fk.line),
                    format!(
                        "foreign key references missing target node '{}' in group '{}'",
                        fk.target_key, spec.target_group
                    ),
                )
            })?;
        let rel_id = next_id(&mut next_rel_id, &spec.source_file, fk.line, "relationship")?;
        record_unique(&mut rel_types, &spec.rel_type);
        writer.push_rel((
            rel_id,
            fk.source_node,
            target_node,
            spec.rel_type.clone(),
            BTreeMap::new(),
        ))?;
        fk_count += 1;
        relationships_imported += 1;
    }
    writer.flush_rels()?;

    // Free lookup tables before final checkpoint and post-import index builds.
    drop(fk_specs);
    drop(id_map);

    let (checkpoints, post_import_statements_executed) =
        writer.finish(&options.post_import_cypher)?;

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

#[allow(clippy::too_many_arguments)]
fn load_node_source(
    source: &NodeCsvSource,
    options: &BulkImportOptions,
    id_map: &mut IdMap,
    writer: &mut StreamWriter,
    fk_specs: &mut Vec<FkSpec>,
    pending_fks: &mut Vec<PendingForeignKey>,
    labels: &mut BTreeSet<String>,
    next_node_id: &mut u64,
) -> Result<u64> {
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

    let mut fk_spec_ids = Vec::with_capacity(source.foreign_keys.len());
    for spec in &source.foreign_keys {
        let idx = u32::try_from(fk_specs.len()).map_err(|_| {
            semantic_error(
                &source.path,
                Some(1),
                "too many foreign-key column specifications",
            )
        })?;
        fk_specs.push(FkSpec {
            source_file: source.path.clone(),
            target_group: spec.target_group.clone(),
            rel_type: spec.rel_type.clone(),
        });
        fk_spec_ids.push(idx);
    }

    let group_ids = id_map.group_mut(&header.id_group);
    let mut loaded: u64 = 0;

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
            .ok_or_else(|| semantic_error(&source.path, Some(line), "node ID is empty"))?;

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

        if group_ids.contains(ext_id) {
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
                    let target_key = raw.trim();
                    if !target_key.is_empty() {
                        pending_fks.push(PendingForeignKey {
                            spec_idx: fk_spec_ids[*spec_index],
                            line,
                            source_node: node_id,
                            target_key: CompactKey::from_key(target_key),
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

        group_ids.insert(ext_id, node_id);
        record_unique(labels, &label);
        writer.push_node((node_id, label, properties))?;
        loaded += 1;
    }
    Ok(loaded)
}

fn load_relationship_source(
    source: &RelationshipCsvSource,
    options: &BulkImportOptions,
    id_map: &IdMap,
    writer: &mut StreamWriter,
    rel_types: &mut BTreeSet<String>,
    next_rel_id: &mut u64,
) -> Result<u64> {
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
    let source_group = id_map.group(&header.source_group);
    let target_group = id_map.group(&header.target_group);
    let mut loaded: u64 = 0;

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

        let source_node = source_group
            .and_then(|group| group.get(start_key))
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
        let target_node = target_group
            .and_then(|group| group.get(end_key))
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
        record_unique(rel_types, &rel_type);
        writer.push_rel((rel_id, source_node, target_node, rel_type, properties))?;
        loaded += 1;
    }
    Ok(loaded)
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
