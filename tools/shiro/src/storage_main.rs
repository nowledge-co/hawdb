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

use hawdb::{
    AppendTableSchema, AppendTransaction, AppendWrite, Database, RelationalColumnSchema,
    RelationalKey, RelationalRow, RelationalScalarType, RelationalValue, SearchDocument,
    SearchIndex, SearchMode, Value, ValueRef,
};
use serde_json::{json, Value as JsonValue};
use shiro_core::{
    compiled_capabilities_json, emit_fuzz_report, replay_wal_tail_case,
    run_row_page_compaction_case, shrink_wal_tail_case, WalTailCase, DEFAULT_FUZZ_LOG_DIRECTORY,
    ROW_PAGE_COMPACTION_PROTOCOL, WAL_TAIL_RECOVERY_PROTOCOL,
};
use std::collections::BTreeMap;
use std::fs;
use std::io;
use std::panic::{catch_unwind, AssertUnwindSafe};
use std::path::{Path, PathBuf};
use std::process::ExitCode;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{SystemTime, UNIX_EPOCH};

const PROTOCOL: &str = "hawdb-storage-parser-fuzz-v1";
const DEFAULT_CASES: usize = 256;
const MAX_CASES: usize = 10_000;
const MAX_WORKSPACE_ATTEMPTS: usize = 128;

static NEXT_WORKSPACE_ID: AtomicU64 = AtomicU64::new(0);

fn main() -> ExitCode {
    match run() {
        Ok(success) if success => ExitCode::SUCCESS,
        Ok(_) => ExitCode::FAILURE,
        Err(error) => {
            eprintln!("shiro-storage: {error}");
            ExitCode::from(2)
        }
    }
}

fn run() -> Result<bool, String> {
    let options = Options::parse(std::env::args().skip(1))?;
    if let Some((action, path)) = &options.wal_action {
        return run_wal_action(action, path, &options);
    }
    let workspace =
        unique_workspace().map_err(|error| format!("create storage fuzz workspace: {error}"))?;
    let fixture = workspace.join("fixture");
    let targets = if options.wal_tail || options.row_page_compaction {
        Vec::new()
    } else {
        create_fixture(&fixture)?;
        let targets = parser_targets(&fixture)?;
        if targets.is_empty() {
            return Err("generated fixture contains no parser targets".to_string());
        }
        targets
    };

    let indexes = options.case_index.map_or_else(
        || (0..options.cases).collect::<Vec<_>>(),
        |index| vec![index],
    );
    let mut cases = Vec::with_capacity(indexes.len());
    let mut success = true;
    for index in indexes {
        let report = if options.wal_tail || options.row_page_compaction {
            let seed = mix_seed(options.seed, index as u64);
            let outcome = catch_unwind(AssertUnwindSafe(|| {
                if options.wal_tail {
                    replay_wal_tail_case(
                        &WalTailCase::generate(seed),
                        &options.log_directory.join("wal-evidence"),
                    )
                } else {
                    run_row_page_compaction_case(seed)
                }
            }));
            let mut report = match outcome {
                Ok(Ok(report)) => report,
                Ok(Err(error)) => json!({"success": false, "detail": error}),
                Err(_) => json!({"success": false, "detail": "storage state machine panicked"}),
            };
            report["case_seed"] = json!(seed);
            report["index"] = json!(index);
            let oracle = if options.wal_tail {
                "--wal-tail"
            } else {
                "--row-page-compaction"
            };
            report["reproduction_command"] = json!(format!(
                "bazel run //tools/shiro:shiro_storage -- {oracle} --seed {} --case-index {index}",
                options.seed
            ));
            report
        } else {
            run_case(&workspace, &fixture, &targets, options.seed, index)?
        };
        success &= report["success"].as_bool() == Some(true);
        cases.push(report);
    }
    if success {
        let _ = fs::remove_dir_all(&workspace);
    }

    let report = json!({
        "protocol": if options.wal_tail { WAL_TAIL_RECOVERY_PROTOCOL }
            else if options.row_page_compaction { ROW_PAGE_COMPACTION_PROTOCOL } else { PROTOCOL },
        "compiled_capabilities": compiled_capabilities_json(),
        "seed": options.seed,
        "requested_case_count": cases.len(),
        "failed_case_count": cases.iter().filter(|case| case["success"] == false).count(),
        "success": success,
        "cases": cases,
    });
    let failed_case_count = report["failed_case_count"].as_u64().unwrap_or_default();
    let paths = emit_fuzz_report(
        &options.log_directory,
        "shiro-storage",
        &run_id(&options),
        &report,
        success,
        options.print_report,
        &mut io::stdout().lock(),
    )?;
    if let Some(path) = paths.failure {
        eprintln!(
            "shiro-storage: {failed_case_count} failing case(s); reproduction report: {}",
            path.display()
        );
    }
    Ok(success)
}

fn run_case(
    workspace: &Path,
    fixture: &Path,
    targets: &[PathBuf],
    campaign_seed: u64,
    index: usize,
) -> Result<JsonValue, String> {
    let case_seed = mix_seed(campaign_seed, index as u64);
    let mut rng = DeterministicRng::new(case_seed);
    let target = &targets[index % targets.len()];
    let case_root = workspace.join(format!("case-{index}"));
    copy_tree(fixture, &case_root)?;
    let target_path = case_root.join(target);
    let mutation = mutate_file(&target_path, &mut rng)?;
    let subsystem = target
        .components()
        .next()
        .and_then(|component| component.as_os_str().to_str())
        .ok_or_else(|| "parser target has no subsystem".to_string())?;
    let allow_wal_tail_repair = is_wal_target(target);
    let outcome = catch_unwind(AssertUnwindSafe(|| match subsystem {
        "graph" => validate_graph_fixture(&case_root.join("graph"), allow_wal_tail_repair),
        "search" => validate_search_fixture(&case_root.join("search")),
        _ => Err(ValidationError::Rejected(format!(
            "unknown parser target subsystem '{subsystem}'"
        ))),
    }));
    let (case_success, result_kind, detail, validation) = match outcome {
        Ok(Ok(validation)) => {
            let repaired = validation
                .pointer("/recovery/torn_tail_repaired")
                .and_then(JsonValue::as_bool)
                == Some(true);
            if repaired {
                (
                    true,
                    "repaired_wal_tail",
                    "mutated WAL tail was auto-repaired with durable evidence and hydrated to an atomic fixture prefix".to_string(),
                    Some(validation),
                )
            } else {
                (
                    true,
                    "accepted_valid",
                    "mutated artifact opened and the fixture hydrated exactly".to_string(),
                    Some(validation),
                )
            }
        }
        Ok(Err(ValidationError::Rejected(error))) => (
            true,
            "rejected",
            format!("storage rejected the mutated artifact: {error}"),
            None,
        ),
        Ok(Err(ValidationError::Mismatch(error))) => (
            false,
            "silent_corruption",
            format!("storage returned data that did not match the fixture: {error}"),
            None,
        ),
        Err(_) => (
            false,
            "panic",
            "persistent-format open or hydration panicked".to_string(),
            None,
        ),
    };
    if case_success {
        let _ = fs::remove_dir_all(&case_root);
    }
    Ok(json!({
        "index": index,
        "case_seed": case_seed,
        "target": target.to_string_lossy(),
        "subsystem": subsystem,
        "mutation": mutation,
        "result_kind": result_kind,
        "artifact_directory": (!case_success).then_some(&case_root),
        "detail": detail,
        "validation": validation,
        "success": case_success,
        "reproduction_command": format!(
            "bazel run //tools/shiro:shiro_storage -- --seed {campaign_seed} --case-index {index}"
        ),
    }))
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum ValidationError {
    Rejected(String),
    Mismatch(String),
}

fn is_wal_target(target: &Path) -> bool {
    target
        .file_name()
        .and_then(|name| name.to_str())
        .is_some_and(|name| name.starts_with("wal.") && name.ends_with(".hawdb"))
}

fn validate_graph_fixture(
    path: &Path,
    allow_wal_tail_repair: bool,
) -> Result<JsonValue, ValidationError> {
    let mut database = Database::open(path)
        .map_err(|error| ValidationError::Rejected(format!("graph open failed: {error}")))?;
    let scrub = database.scrub_storage().map_err(|error| {
        ValidationError::Rejected(format!("graph integrity scrub failed: {error}"))
    })?;
    if scrub.checked_file_count == 0 || scrub.checked_bytes == 0 {
        return Err(ValidationError::Mismatch(
            "graph integrity scrub checked no persistent bytes".to_string(),
        ));
    }
    let recovery = database.storage_recovery_report().map_err(|error| {
        ValidationError::Rejected(format!("graph recovery report failed: {error}"))
    })?;
    validate_recovery_evidence(&recovery, scrub.wal_bytes, allow_wal_tail_repair)?;

    validate_memory_title(&mut database, "checkpoint", "checkpoint payload")?;
    let has_wal_memory = validate_optional_memory_title(&mut database, "wal", "wal payload")?;
    let expected_memory_count = if has_wal_memory { 2 } else { 1 };
    let actual_memory_count = count_memories(&mut database)?;
    if actual_memory_count != expected_memory_count {
        return Err(ValidationError::Mismatch(format!(
            "Memory node count was {actual_memory_count} instead of {expected_memory_count}"
        )));
    }

    let partition = RelationalKey(vec![RelationalValue::Text("alpha".to_string())]);
    let append = database
        .read_append_partition("events", &partition, None, 73)
        .map_err(|error| {
            ValidationError::Rejected(format!("append partition hydration failed: {error}"))
        })?;
    validate_graph_fixture_prefix(
        recovery.torn_tail_repaired,
        has_wal_memory,
        append.rows.len(),
        scrub.wal_record_count,
    )?;
    for (sequence, row) in append.rows.iter().enumerate() {
        let sequence = sequence as i64;
        let expected_partition = RelationalKey(vec![RelationalValue::Text("alpha".to_string())]);
        let expected_order = RelationalKey(vec![RelationalValue::BigInt(sequence)]);
        let expected_row = RelationalRow::new(vec![
            RelationalValue::Text("alpha".to_string()),
            RelationalValue::BigInt(sequence),
            RelationalValue::Text(format!("payload-{sequence:04}")),
        ]);
        if row.partition_key != expected_partition
            || row.order_key != expected_order
            || row.row != expected_row
        {
            return Err(ValidationError::Mismatch(format!(
                "append row {sequence} did not match the fixture"
            )));
        }
    }

    Ok(json!({
        "graph": {
            "memory_count": actual_memory_count,
            "append_row_count": append.rows.len(),
            "commit_epoch": database.commit_epoch().map_err(|error| {
                ValidationError::Rejected(format!("graph epoch read failed: {error}"))
            })?,
        },
        "integrity": {
            "checked_file_count": scrub.checked_file_count,
            "checked_bytes": scrub.checked_bytes,
            "sha256_verified_file_count": scrub.sha256_verified_file_count,
            "wal_record_count": scrub.wal_record_count,
            "wal_bytes": scrub.wal_bytes,
        },
        "recovery": {
            "torn_tail_repaired": recovery.torn_tail_repaired,
            "discarded_wal_tail_bytes": recovery.discarded_wal_tail_bytes,
        },
    }))
}

fn validate_recovery_evidence(
    recovery: &hawdb::StorageRecoveryReport,
    scrub_wal_bytes: u64,
    allow_wal_tail_repair: bool,
) -> Result<(), ValidationError> {
    if !recovery.torn_tail_repaired {
        if recovery.wal_repair.is_some() || recovery.discarded_wal_tail_bytes != 0 {
            return Err(ValidationError::Mismatch(
                "recovery report contained WAL repair metadata without torn_tail_repaired"
                    .to_string(),
            ));
        }
        return Ok(());
    }
    if !allow_wal_tail_repair {
        return Err(ValidationError::Mismatch(
            "unexpected automatic WAL tail repair for non-WAL mutation target".to_string(),
        ));
    }
    let repair = recovery.wal_repair.as_ref().ok_or_else(|| {
        ValidationError::Mismatch(
            "torn_tail_repaired was reported without a wal_repair report".to_string(),
        )
    })?;
    if recovery.torn_tail_reason.is_none() {
        return Err(ValidationError::Mismatch(
            "torn_tail_repaired was reported without torn_tail_reason".to_string(),
        ));
    }
    if recovery.discarded_wal_tail_bytes == 0
        || repair.discarded_wal_tail_bytes != recovery.discarded_wal_tail_bytes
    {
        return Err(ValidationError::Mismatch(format!(
            "inconsistent discarded WAL tail bytes: report={}, repair={}",
            recovery.discarded_wal_tail_bytes, repair.discarded_wal_tail_bytes
        )));
    }
    if repair.retained_wal_len != scrub_wal_bytes {
        return Err(ValidationError::Mismatch(format!(
            "repaired WAL retained length {} did not match scrub WAL length {scrub_wal_bytes}",
            repair.retained_wal_len
        )));
    }
    let audit_path = repair.evidence_directory.join(&repair.repair_record_file);
    if !audit_path.is_file() {
        return Err(ValidationError::Mismatch(format!(
            "WAL repair audit record is missing at {}",
            audit_path.display()
        )));
    }
    let quarantine_path = repair
        .evidence_directory
        .join("quarantine")
        .join(&repair.quarantine_file);
    let quarantine_len = fs::metadata(&quarantine_path)
        .map_err(|error| {
            ValidationError::Mismatch(format!(
                "WAL repair quarantine evidence missing at {}: {error}",
                quarantine_path.display()
            ))
        })?
        .len();
    if quarantine_len != repair.discarded_wal_tail_bytes {
        return Err(ValidationError::Mismatch(format!(
            "WAL repair quarantine length {quarantine_len} did not match discarded tail bytes {}",
            repair.discarded_wal_tail_bytes
        )));
    }
    Ok(())
}

fn validate_graph_fixture_prefix(
    torn_tail_repaired: bool,
    has_wal_memory: bool,
    append_row_count: usize,
    wal_record_count: usize,
) -> Result<(), ValidationError> {
    if !torn_tail_repaired {
        if !has_wal_memory {
            return Err(ValidationError::Mismatch(
                "Memory 'wal' returned 0 rows instead of 1".to_string(),
            ));
        }
        if append_row_count != 72 {
            return Err(ValidationError::Mismatch(format!(
                "append partition returned {append_row_count} rows instead of 72"
            )));
        }
        if wal_record_count != 2 {
            return Err(ValidationError::Mismatch(format!(
                "clean graph fixture reported {wal_record_count} WAL records instead of 2"
            )));
        }
        return Ok(());
    }
    match (has_wal_memory, append_row_count, wal_record_count) {
        (false, 64, 0) | (true, 64, 1) | (true, 72, 2) => Ok(()),
        _ => Err(ValidationError::Mismatch(format!(
            "repaired WAL state did not match any atomic fixture prefix: has_wal_memory={has_wal_memory}, append_rows={append_row_count}, wal_records={wal_record_count}"
        ))),
    }
}

fn validate_optional_memory_title(
    database: &mut Database,
    id: &str,
    expected_title: &str,
) -> Result<bool, ValidationError> {
    let parameters = BTreeMap::from([("id".to_string(), Value::String(id.to_string()))]);
    let output = database
        .query_with_params(
            "MATCH (memory:Memory {id: $id}) RETURN memory.title AS title",
            &parameters,
        )
        .map_err(|error| {
            ValidationError::Rejected(format!("Memory '{id}' hydration failed: {error}"))
        })?;
    match output.rows.len() {
        0 => Ok(false),
        1 => match output.rows.get(0, "title") {
            Some(ValueRef::String(title)) if title == expected_title => Ok(true),
            Some(value) => Err(ValidationError::Mismatch(format!(
                "Memory '{id}' returned unexpected title {value:?}"
            ))),
            None => Err(ValidationError::Mismatch(format!(
                "Memory '{id}' omitted the title column"
            ))),
        },
        count => Err(ValidationError::Mismatch(format!(
            "Memory '{id}' returned {count} rows instead of 0 or 1"
        ))),
    }
}

fn count_memories(database: &mut Database) -> Result<usize, ValidationError> {
    let output = database
        .query("MATCH (memory:Memory) RETURN count(memory) AS total")
        .map_err(|error| {
            ValidationError::Rejected(format!("Memory count query failed: {error}"))
        })?;
    if output.rows.len() != 1 {
        return Err(ValidationError::Mismatch(format!(
            "Memory count query returned {} rows instead of 1",
            output.rows.len()
        )));
    }
    match output.rows.get(0, "total") {
        Some(ValueRef::Int(total)) if total >= 0 => usize::try_from(total).map_err(|_| {
            ValidationError::Mismatch(format!("Memory count {total} overflowed usize"))
        }),
        other => Err(ValidationError::Mismatch(format!(
            "Memory count query returned unexpected value {other:?}"
        ))),
    }
}

fn validate_memory_title(
    database: &mut Database,
    id: &str,
    expected_title: &str,
) -> Result<(), ValidationError> {
    let parameters = BTreeMap::from([("id".to_string(), Value::String(id.to_string()))]);
    let output = database
        .query_with_params(
            "MATCH (memory:Memory {id: $id}) RETURN memory.title AS title",
            &parameters,
        )
        .map_err(|error| {
            ValidationError::Rejected(format!("Memory '{id}' hydration failed: {error}"))
        })?;
    if output.rows.len() != 1 {
        return Err(ValidationError::Mismatch(format!(
            "Memory '{id}' returned {} rows instead of 1",
            output.rows.len()
        )));
    }
    match output.rows.get(0, "title") {
        Some(ValueRef::String(title)) if title == expected_title => Ok(()),
        Some(value) => Err(ValidationError::Mismatch(format!(
            "Memory '{id}' returned unexpected title {value:?}"
        ))),
        None => Err(ValidationError::Mismatch(format!(
            "Memory '{id}' omitted the title column"
        ))),
    }
}

fn validate_search_fixture(path: &Path) -> Result<JsonValue, ValidationError> {
    let index = SearchIndex::open(path)
        .map_err(|error| ValidationError::Rejected(format!("search open failed: {error}")))?;
    let freshness = index.projection_freshness();
    if freshness.document_count != 1 {
        return Err(ValidationError::Mismatch(format!(
            "search projection reported {} documents instead of 1",
            freshness.document_count
        )));
    }

    let text_hits = index
        .search("persistent search payload", None, SearchMode::Text, 2)
        .map_err(|error| ValidationError::Rejected(format!("text search failed: {error}")))?;
    validate_search_hits("text", &text_hits)?;
    let vector_hits = index
        .search("", Some(&[0.25, -0.5, 0.75, 1.0]), SearchMode::Vector, 2)
        .map_err(|error| ValidationError::Rejected(format!("vector search failed: {error}")))?;
    validate_search_hits("vector", &vector_hits)?;

    Ok(json!({
        "search": {
            "document_count": freshness.document_count,
            "text_hit_count": text_hits.len(),
            "vector_hit_count": vector_hits.len(),
        },
    }))
}

fn validate_search_hits(mode: &str, hits: &[hawdb::SearchHit]) -> Result<(), ValidationError> {
    if hits.len() == 1 && hits[0].id == "memory:checkpoint" {
        return Ok(());
    }
    Err(ValidationError::Mismatch(format!(
        "{mode} search returned ids {:?} instead of [\"memory:checkpoint\"]",
        hits.iter().map(|hit| hit.id.as_str()).collect::<Vec<_>>()
    )))
}

fn create_fixture(root: &Path) -> Result<(), String> {
    let graph_path = root.join("graph");
    let mut database = Database::open(&graph_path).map_err(|error| error.to_string())?;
    database
        .query("CREATE (:Memory {id: 'checkpoint', title: 'checkpoint payload'})")
        .map_err(|error| error.to_string())?;
    database
        .append_transaction(AppendTransaction {
            writes: vec![
                AppendWrite::CreateTable {
                    schema: append_schema(),
                },
                AppendWrite::Append {
                    table: "events".to_string(),
                    rows: append_rows(0, 64),
                },
            ],
        })
        .map_err(|error| error.to_string())?;
    database.checkpoint().map_err(|error| error.to_string())?;
    database
        .query("CREATE (:Memory {id: 'wal', title: 'wal payload'})")
        .map_err(|error| error.to_string())?;
    database
        .append_transaction(AppendTransaction {
            writes: vec![AppendWrite::Append {
                table: "events".to_string(),
                rows: append_rows(64, 8),
            }],
        })
        .map_err(|error| error.to_string())?;
    drop(database);

    let search_path = root.join("search");
    let mut search = SearchIndex::open(&search_path).map_err(|error| error.to_string())?;
    search
        .upsert(SearchDocument {
            id: "memory:checkpoint".to_string(),
            title: "Parser fixture".to_string(),
            content: "persistent search payload".to_string(),
            embedding: Some(vec![0.25, -0.5, 0.75, 1.0]),
            metadata: BTreeMap::from([
                ("lifecycle_state".to_string(), "active".to_string()),
                ("space_id".to_string(), "default".to_string()),
            ]),
        })
        .map_err(|error| error.to_string())?;
    search.checkpoint().map_err(|error| error.to_string())?;
    Ok(())
}

fn append_schema() -> AppendTableSchema {
    AppendTableSchema {
        name: "events".to_string(),
        columns: vec![
            append_column("stream", RelationalScalarType::Text),
            append_column("sequence", RelationalScalarType::BigInt),
            append_column("payload", RelationalScalarType::Text),
        ],
        partition_key: vec!["stream".to_string()],
        order_key: vec!["sequence".to_string()],
        order_mode: Default::default(),
    }
}

fn append_column(name: &str, scalar_type: RelationalScalarType) -> RelationalColumnSchema {
    RelationalColumnSchema {
        name: name.to_string(),
        scalar_type,
        nullable: false,
        default: None,
    }
}

fn append_rows(start: i64, count: usize) -> Vec<RelationalRow> {
    (0..count)
        .map(|offset| {
            let sequence = start + offset as i64;
            RelationalRow::new(vec![
                RelationalValue::Text("alpha".to_string()),
                RelationalValue::BigInt(sequence),
                RelationalValue::Text(format!("payload-{sequence:04}")),
            ])
        })
        .collect()
}

fn parser_targets(root: &Path) -> Result<Vec<PathBuf>, String> {
    let mut targets = Vec::new();
    collect_targets(root, root, &mut targets)?;
    targets.sort();
    Ok(targets)
}

fn collect_targets(root: &Path, path: &Path, targets: &mut Vec<PathBuf>) -> Result<(), String> {
    for entry in fs::read_dir(path).map_err(|error| error.to_string())? {
        let entry = entry.map_err(|error| error.to_string())?;
        let path = entry.path();
        if path.is_dir() {
            collect_targets(root, &path, targets)?;
            continue;
        }
        let Some(name) = path.file_name().and_then(|name| name.to_str()) else {
            continue;
        };
        if name == "owner.hawdb.lock" || name.ends_with(".tmp") {
            continue;
        }
        if name.ends_with(".hawdb") || name.ends_with(".tvim") {
            targets.push(
                path.strip_prefix(root)
                    .map_err(|error| error.to_string())?
                    .to_path_buf(),
            );
        }
    }
    Ok(())
}

fn mutate_file(path: &Path, rng: &mut DeterministicRng) -> Result<JsonValue, String> {
    let mut bytes = fs::read(path).map_err(|error| error.to_string())?;
    let original_len = bytes.len();
    let mutation_kind = rng.next_u64() % 4;
    let (kind, offset, length) = match mutation_kind {
        0 if !bytes.is_empty() => {
            let offset = (rng.next_u64() as usize) % bytes.len();
            let bit = 1u8 << (rng.next_u64() % 8);
            bytes[offset] ^= bit;
            ("bit_flip", offset, 1)
        }
        1 if !bytes.is_empty() => {
            let offset = (rng.next_u64() as usize) % bytes.len();
            bytes.truncate(offset);
            ("truncate", offset, original_len.saturating_sub(offset))
        }
        2 if !bytes.is_empty() => {
            let offset = (rng.next_u64() as usize) % bytes.len();
            let length = (bytes.len() - offset).min(1 + (rng.next_u64() as usize % 16));
            for byte in &mut bytes[offset..offset + length] {
                *byte = rng.next_u64() as u8;
            }
            ("overwrite", offset, length)
        }
        _ => {
            let offset = bytes.len();
            let length = 1 + (rng.next_u64() as usize % 16);
            bytes.extend((0..length).map(|_| rng.next_u64() as u8));
            ("append", offset, length)
        }
    };
    fs::write(path, &bytes).map_err(|error| error.to_string())?;
    Ok(json!({
        "kind": kind,
        "offset": offset,
        "length": length,
        "original_bytes": original_len,
        "mutated_bytes": bytes.len(),
    }))
}

fn copy_tree(source: &Path, destination: &Path) -> Result<(), String> {
    fs::create_dir_all(destination).map_err(|error| error.to_string())?;
    for entry in fs::read_dir(source).map_err(|error| error.to_string())? {
        let entry = entry.map_err(|error| error.to_string())?;
        let source_path = entry.path();
        let destination_path = destination.join(entry.file_name());
        if source_path.is_dir() {
            copy_tree(&source_path, &destination_path)?;
        } else {
            fs::copy(&source_path, &destination_path).map_err(|error| error.to_string())?;
        }
    }
    Ok(())
}

fn unique_workspace() -> io::Result<PathBuf> {
    let timestamp = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_nanos();
    reserve_workspace(&std::env::temp_dir(), timestamp, &NEXT_WORKSPACE_ID)
}

fn reserve_workspace(parent: &Path, timestamp: u128, sequence: &AtomicU64) -> io::Result<PathBuf> {
    for _ in 0..MAX_WORKSPACE_ATTEMPTS {
        // The counter supplies unique candidates, not synchronization of data.
        let id = sequence
            .try_update(Ordering::Relaxed, Ordering::Relaxed, |id| id.checked_add(1))
            .map_err(|_| io::Error::other("storage fuzz workspace sequence exhausted"))?;
        let path = parent.join(format!(
            "shiro-storage-{}-{timestamp}-{id}",
            std::process::id()
        ));
        // Only atomic creation establishes ownership; never reuse a stale path.
        match fs::create_dir(&path) {
            Ok(()) => return Ok(path),
            Err(error) if error.kind() == io::ErrorKind::AlreadyExists => continue,
            Err(error) => return Err(error),
        }
    }
    Err(io::Error::new(
        io::ErrorKind::AlreadyExists,
        "storage fuzz workspace allocation exhausted its collision retries",
    ))
}

fn mix_seed(seed: u64, index: u64) -> u64 {
    let mut value = seed ^ index.wrapping_mul(0x9e37_79b9_7f4a_7c15);
    value ^= value >> 30;
    value = value.wrapping_mul(0xbf58_476d_1ce4_e5b9);
    value ^= value >> 27;
    value = value.wrapping_mul(0x94d0_49bb_1331_11eb);
    value ^ (value >> 31)
}

#[derive(Debug, Clone, Copy)]
struct DeterministicRng(u64);

impl DeterministicRng {
    fn new(seed: u64) -> Self {
        Self(seed ^ 0xa076_1d64_78bd_642f)
    }

    fn next_u64(&mut self) -> u64 {
        self.0 ^= self.0 >> 12;
        self.0 ^= self.0 << 25;
        self.0 ^= self.0 >> 27;
        self.0 = self.0.wrapping_mul(0x2545_f491_4f6c_dd1d);
        self.0
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct Options {
    seed: u64,
    cases: usize,
    case_index: Option<usize>,
    log_directory: PathBuf,
    print_report: bool,
    wal_tail: bool,
    row_page_compaction: bool,
    wal_action: Option<(String, PathBuf)>,
}

impl Options {
    fn parse(args: impl IntoIterator<Item = String>) -> Result<Self, String> {
        let mut options = Self {
            seed: 0,
            cases: DEFAULT_CASES,
            case_index: None,
            log_directory: PathBuf::from(DEFAULT_FUZZ_LOG_DIRECTORY),
            print_report: false,
            wal_tail: false,
            row_page_compaction: false,
            wal_action: None,
        };
        let mut args = args.into_iter();
        while let Some(argument) = args.next() {
            match argument.as_str() {
                "--seed" => {
                    options.seed = next_value(&mut args, "--seed")?
                        .parse()
                        .map_err(|_| "--seed must be an unsigned 64-bit integer".to_string())?;
                }
                "--cases" => {
                    options.cases = next_value(&mut args, "--cases")?
                        .parse()
                        .map_err(|_| "--cases must be a non-negative integer".to_string())?;
                }
                "--case-index" => {
                    options.case_index = Some(
                        next_value(&mut args, "--case-index")?
                            .parse()
                            .map_err(|_| {
                                "--case-index must be a non-negative integer".to_string()
                            })?,
                    );
                }
                "--log-directory" => {
                    options.log_directory =
                        PathBuf::from(next_value(&mut args, "--log-directory")?);
                }
                "--print-report" => options.print_report = true,
                "--wal-tail-generate" | "--wal-tail-replay" | "--wal-tail-shrink" => {
                    if options.wal_action.is_some() {
                        return Err("select only one WAL action".into());
                    }
                    let path = PathBuf::from(next_value(&mut args, &argument)?);
                    options.wal_action = Some((argument, path));
                }
                "--wal-tail" => options.wal_tail = true,
                "--row-page-compaction" => options.row_page_compaction = true,
                "--help" | "-h" => return Err(usage().to_string()),
                _ => return Err(format!("unknown argument '{argument}'\n{}", usage())),
            }
        }
        if (options.wal_tail && options.row_page_compaction)
            || (options.wal_action.is_some()
                && (options.wal_tail
                    || options.row_page_compaction
                    || options.case_index.is_some()))
        {
            return Err("select only one storage state-machine oracle".to_string());
        }
        if options.cases > MAX_CASES {
            return Err(format!("--cases must not exceed {MAX_CASES}"));
        }
        if options.case_index.is_none() && options.cases == 0 {
            return Err("--cases must be greater than zero".to_string());
        }
        Ok(options)
    }
}

fn run_wal_action(action: &str, path: &Path, options: &Options) -> Result<bool, String> {
    if action == "--wal-tail-generate" {
        let file = fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(path)
            .map_err(|e| e.to_string())?;
        serde_json::to_writer_pretty(file, &WalTailCase::generate(options.seed).json())
            .map_err(|e| e.to_string())?;
        return Ok(true);
    }
    use std::io::Read;
    let file = fs::File::open(path).map_err(|e| e.to_string())?;
    let mut bytes = Vec::new();
    file.take(65_537)
        .read_to_end(&mut bytes)
        .map_err(|e| e.to_string())?;
    if bytes.len() > 65_536 {
        return Err("WAL replay case exceeds 64 KiB".into());
    }
    let case = WalTailCase::parse(
        &serde_json::from_slice(&bytes).map_err(|e| format!("invalid case JSON: {e}"))?,
    )?;
    let artifacts = options.log_directory.join("wal-evidence");
    let report = if action == "--wal-tail-shrink" {
        shrink_wal_tail_case(case, &artifacts)?
    } else {
        replay_wal_tail_case(&case, &artifacts)?
    };
    println!(
        "{}",
        serde_json::to_string_pretty(&report).map_err(|e| e.to_string())?
    );
    Ok(action == "--wal-tail-shrink" || report["success"] == true)
}

fn next_value(args: &mut impl Iterator<Item = String>, option: &str) -> Result<String, String> {
    args.next()
        .ok_or_else(|| format!("{option} requires a value\n{}", usage()))
}

fn usage() -> &'static str {
    "usage: shiro-storage [--wal-tail | --row-page-compaction | --wal-tail-generate <new-case.json> | --wal-tail-replay <case.json> | --wal-tail-shrink <case.json>] [--seed <u64>] [--cases <usize>] [--case-index <usize>] [--log-directory <path>] [--print-report]"
}

fn run_id(options: &Options) -> String {
    let prefix = if options.wal_tail {
        "wal-tail-"
    } else if options.row_page_compaction {
        "row-page-compaction-"
    } else {
        ""
    };
    options.case_index.map_or_else(
        || format!("{prefix}seed-{}-cases-{}", options.seed, options.cases),
        |index| format!("{prefix}seed-{}-case-{index}", options.seed),
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn search_record_admission_seeded_campaign_preserves_published_generation() {
        use hawdb::{
            SearchOutOfCoreGenerationBuildOptions, SearchOutOfCoreGenerationWriter,
            SearchOutOfCoreReader, SearchOutOfCoreStorageFormat as Format,
        };
        use std::num::NonZeroU64;

        fn text(rng: &mut DeterministicRng) -> String {
            const PARTS: &[&str] = &[
                "word ",
                "\t",
                "\n",
                "\0",
                ";=",
                "\u{4e2d}\u{6587}",
                "\u{1f980}",
                "e\u{301}",
            ];
            (0..rng.next_u64() % 24)
                .map(|_| PARTS[rng.next_u64() as usize % PARTS.len()])
                .collect()
        }

        // Independent size oracle for the existing hex/tab/comma wire format.
        fn compatible_bytes(document: &SearchDocument) -> u64 {
            let text_bytes = document.id.len() + document.title.len() + document.content.len();
            let vector_bytes = document.embedding.as_ref().map_or(0, |values| {
                values
                    .iter()
                    .map(|value| value.to_string().len())
                    .sum::<usize>()
                    + values.len().saturating_sub(1)
            });
            let metadata_bytes = document
                .metadata
                .iter()
                .map(|(key, value)| 2 * (key.len() + value.len()) + 1)
                .sum::<usize>()
                + document.metadata.len().saturating_sub(1);
            (9 + 2 * text_bytes + vector_bytes + metadata_bytes) as u64
        }

        // Count wire fields independently of the writer's admission calculation.
        fn binary_bytes(document: &SearchDocument) -> u64 {
            // Magic, ID/title lengths, body length, vector/metadata counts, digest pair.
            const FIXED_BYTES: usize = 4 + 4 + 4 + 8 + 4 + 4 + 16;
            let text = document.id.len() + document.title.len() + document.content.len();
            let vector = document
                .embedding
                .as_ref()
                .map_or(0, |values| 4 * values.len());
            let metadata = document
                .metadata
                .iter()
                .map(|(key, value)| 8 + key.len() + value.len())
                .sum::<usize>();
            (FIXED_BYTES + text + vector + metadata) as u64
        }

        fn check_case(workspace: &Path, format: Format, case: u64) {
            let mut rng = DeterministicRng::new(mix_seed(392, case));
            let document = SearchDocument {
                id: format!("record-{case}"),
                title: text(&mut rng),
                content: text(&mut rng),
                embedding: Some(vec![1.0, (rng.next_u64() as u32) as f32 / u32::MAX as f32]),
                metadata: (0..rng.next_u64() % 6)
                    .map(|field| (format!("field-{field}-{}", text(&mut rng)), text(&mut rng)))
                    .collect(),
            };
            let bytes = match format {
                Format::Compatible => compatible_bytes(&document),
                Format::MetadataBlocks | Format::CompactDeduplicated => binary_bytes(&document),
            };
            let root = workspace.join(format!("{format:?}-{case}"));
            let options = SearchOutOfCoreGenerationBuildOptions {
                max_record_bytes: NonZeroU64::new(bytes).unwrap(),
                max_logical_document_bytes: NonZeroU64::new(bytes).unwrap(),
                ..Default::default()
            };
            let create_writer = |options| {
                let writer = SearchOutOfCoreGenerationWriter::create(&root, options).unwrap();
                match format {
                    // Exercise the actual default, including any future drift to a different encoding.
                    Format::CompactDeduplicated => writer,
                    Format::Compatible | Format::MetadataBlocks => {
                        writer.with_storage_format(format)
                    }
                }
            };
            let mut writer = create_writer(options.clone());
            writer.push(document.clone()).unwrap();
            let report = writer.finish().unwrap();
            assert_eq!(
                report.logical_document_bytes, bytes,
                "{format:?} case {case}"
            );

            assert_eq!(report.peak_record_bytes, bytes, "{format:?} case {case}");

            let mut rejected_options = options;
            match case % 3 {
                0 => rejected_options.max_record_bytes = NonZeroU64::new(bytes - 1).unwrap(),
                1 => {
                    rejected_options.max_logical_document_bytes =
                        NonZeroU64::new(bytes - 1).unwrap()
                }
                _ => {
                    rejected_options.max_spool_bytes =
                        NonZeroU64::new(report.spool_bytes - 1).unwrap()
                }
            }
            let mut rejected = create_writer(rejected_options);
            assert!(
                rejected.push(document.clone()).is_err(),
                "{format:?} case {case}"
            );
            assert!(rejected
                .finish()
                .unwrap_err()
                .to_string()
                .contains("poisoned"));
            let reader = SearchOutOfCoreReader::open(&root).unwrap();
            assert_eq!(
                reader.generation(),
                report.generation,
                "{format:?} case {case}"
            );
            assert_eq!(
                reader
                    .hydrate_documents(std::slice::from_ref(&document.id))
                    .unwrap()
                    .documents,
                vec![document]
            );
            assert!(!fs::read_dir(&root).unwrap().any(|entry| entry
                .unwrap()
                .file_name()
                .to_string_lossy()
                .starts_with(".search-generation.")));
        }

        assert_eq!(Format::default(), Format::CompactDeduplicated);
        let workspace = unique_workspace().unwrap();
        for format in [
            Format::CompactDeduplicated,
            Format::MetadataBlocks,
            Format::Compatible,
        ] {
            for case in 0..48 {
                check_case(&workspace, format, case);
            }
        }
        fs::remove_dir_all(workspace).unwrap();
    }

    #[test]
    fn row_page_compaction_oracle_is_replayable_and_exclusive() {
        let options = Options::parse(
            ["--row-page-compaction", "--seed", "7", "--case-index", "3"].map(str::to_string),
        )
        .unwrap();
        assert!(options.row_page_compaction);
        assert_eq!(options.case_index, Some(3));
        assert_eq!(run_id(&options), "row-page-compaction-seed-7-case-3");
        assert!(
            Options::parse(["--row-page-compaction", "--wal-tail"].map(str::to_string)).is_err()
        );
    }

    #[test]
    fn case_seed_is_stable_and_indexed() {
        assert_eq!(mix_seed(7, 19), mix_seed(7, 19));
        assert_ne!(mix_seed(7, 19), mix_seed(7, 20));
    }

    #[test]
    fn parser_rejects_excessive_campaigns() {
        assert!(Options::parse(["--cases".to_string(), "10001".to_string()]).is_err());
    }

    #[test]
    fn workspace_is_reserved_before_it_is_returned() {
        let workspace = unique_workspace().unwrap();
        assert!(workspace.is_dir(), "workspace must be atomically reserved");
        fs::remove_dir_all(workspace).unwrap();
    }

    #[test]
    fn workspace_same_timestamp_reserves_distinct_directories() {
        let parent = unique_workspace().unwrap();
        let sequence = AtomicU64::new(0);
        let first = reserve_workspace(&parent, 7, &sequence).unwrap();
        let second = reserve_workspace(&parent, 7, &sequence).unwrap();

        assert_ne!(first, second);
        assert!(first.is_dir());
        assert!(second.is_dir());
        fs::write(second.join("retained"), b"other owner").unwrap();
        fs::remove_dir_all(first).unwrap();
        assert_eq!(fs::read(second.join("retained")).unwrap(), b"other owner");
        fs::remove_dir_all(parent).unwrap();
    }

    #[test]
    fn workspace_concurrent_fixed_timestamp_allocations_are_exclusive() {
        use std::collections::HashSet;
        use std::sync::Barrier;

        let parent = unique_workspace().unwrap();
        let sequence = AtomicU64::new(0);
        let barrier = Barrier::new(8);
        let paths = std::thread::scope(|scope| {
            let workers = (0..8)
                .map(|_| {
                    scope.spawn(|| {
                        barrier.wait();
                        (0..64)
                            .map(|_| reserve_workspace(&parent, 7, &sequence).unwrap())
                            .collect::<Vec<_>>()
                    })
                })
                .collect::<Vec<_>>();
            workers
                .into_iter()
                .flat_map(|worker| worker.join().unwrap())
                .collect::<Vec<_>>()
        });

        assert_eq!(paths.len(), 512);
        assert_eq!(paths.iter().collect::<HashSet<_>>().len(), paths.len());
        assert!(paths.iter().all(|path| path.is_dir()));
        assert_eq!(fs::read_dir(&parent).unwrap().count(), paths.len());
        fs::remove_dir_all(parent).unwrap();
    }

    #[test]
    fn workspace_collision_preserves_existing_directories_and_files() {
        let parent = unique_workspace().unwrap();
        let existing = reserve_workspace(&parent, 7, &AtomicU64::new(0)).unwrap();
        fs::write(existing.join("retained"), b"previous owner").unwrap();
        let existing_file = parent.join(format!("shiro-storage-{}-7-1", std::process::id()));
        fs::write(&existing_file, b"existing file").unwrap();
        let sequence = AtomicU64::new(0);

        let workspace = reserve_workspace(&parent, 7, &sequence).unwrap();
        assert_ne!(workspace, existing);
        assert_ne!(workspace, existing_file);
        assert!(workspace.is_dir());
        assert_eq!(sequence.load(Ordering::Relaxed), 3);
        fs::remove_dir_all(workspace).unwrap();
        assert_eq!(
            fs::read(existing.join("retained")).unwrap(),
            b"previous owner"
        );
        assert_eq!(fs::read(existing_file).unwrap(), b"existing file");
        fs::remove_dir_all(parent).unwrap();
    }

    #[test]
    fn workspace_collision_retries_are_bounded() {
        let parent = unique_workspace().unwrap();
        let existing_sequence = AtomicU64::new(0);
        let existing = (0..MAX_WORKSPACE_ATTEMPTS)
            .map(|_| reserve_workspace(&parent, 7, &existing_sequence).unwrap())
            .collect::<Vec<_>>();
        let sequence = AtomicU64::new(0);

        let error = reserve_workspace(&parent, 7, &sequence).unwrap_err();
        assert_eq!(error.kind(), io::ErrorKind::AlreadyExists);
        assert_eq!(
            sequence.load(Ordering::Relaxed),
            MAX_WORKSPACE_ATTEMPTS as u64
        );
        assert_eq!(fs::read_dir(&parent).unwrap().count(), existing.len());
        assert!(existing.iter().all(|path| path.is_dir()));
        fs::remove_dir_all(parent).unwrap();
    }

    #[test]
    fn workspace_invalid_parent_errors_are_not_retried() {
        let parent = unique_workspace().unwrap();
        let file = parent.join("file");
        fs::write(&file, b"not a directory").unwrap();
        for invalid_parent in [parent.join("missing"), file.clone()] {
            let expected = fs::create_dir(invalid_parent.join("probe")).unwrap_err();
            let sequence = AtomicU64::new(0);
            let error = reserve_workspace(&invalid_parent, 7, &sequence).unwrap_err();
            assert_eq!(error.kind(), expected.kind());
            assert_eq!(error.raw_os_error(), expected.raw_os_error());
            assert_eq!(sequence.load(Ordering::Relaxed), 1);
        }
        assert_eq!(fs::read(file).unwrap(), b"not a directory");
        assert_eq!(fs::read_dir(&parent).unwrap().count(), 1);
        fs::remove_dir_all(parent).unwrap();
    }

    #[test]
    fn workspace_sequence_exhaustion_does_not_wrap_or_create_a_directory() {
        let parent = unique_workspace().unwrap();
        let sequence = AtomicU64::new(u64::MAX - 1);
        let last = reserve_workspace(&parent, 7, &sequence).unwrap();
        assert!(last.is_dir());

        let error = reserve_workspace(&parent, 7, &sequence).unwrap_err();
        assert_eq!(error.kind(), io::ErrorKind::Other);
        assert_eq!(
            error.to_string(),
            "storage fuzz workspace sequence exhausted"
        );
        assert_eq!(sequence.load(Ordering::Relaxed), u64::MAX);
        assert_eq!(fs::read_dir(&parent).unwrap().count(), 1);
        fs::remove_dir_all(parent).unwrap();
    }

    #[test]
    fn clean_fixture_passes_targeted_hydration() {
        let workspace = unique_workspace().unwrap();
        create_fixture(&workspace).unwrap();

        let report = validate_graph_fixture(&workspace.join("graph"), false).unwrap();
        assert_eq!(report["graph"]["memory_count"], 2);
        assert_eq!(report["graph"]["append_row_count"], 72);
        assert_eq!(report["recovery"]["torn_tail_repaired"], false);
        assert!(validate_search_fixture(&workspace.join("search")).is_ok());

        let _ = fs::remove_dir_all(workspace);
    }

    #[test]
    fn targeted_hydration_detects_wrong_fixture_content() {
        let workspace = unique_workspace().unwrap();
        create_fixture(&workspace).unwrap();
        let mut database = Database::open(workspace.join("graph")).unwrap();
        database
            .query("CREATE (:Memory {id: 'checkpoint', title: 'duplicate payload'})")
            .unwrap();
        drop(database);

        assert!(matches!(
            validate_graph_fixture(&workspace.join("graph"), false),
            Err(ValidationError::Mismatch(_))
        ));

        let _ = fs::remove_dir_all(workspace);
    }

    #[test]
    fn wal_tail_mutations_recover_to_atomic_prefixes_with_durable_evidence() {
        let workspace = unique_workspace().unwrap();
        let fixture = workspace.join("fixture");
        create_fixture(&fixture).unwrap();
        let targets = parser_targets(&fixture).unwrap();
        let wal_target = targets
            .iter()
            .filter(|target| is_wal_target(target))
            .max_by_key(|target| fs::metadata(fixture.join(target)).unwrap().len())
            .expect("fixture must contain an active WAL target");
        let original_wal = fs::read(fixture.join(wal_target)).unwrap();
        assert!(
            original_wal.len() > 200,
            "expected active WAL {} to hold both post-checkpoint records, got {} bytes",
            wal_target.display(),
            original_wal.len()
        );

        // Prefix 1: truncate inside WAL record 2 (append 8 rows) -> 2 memories, 64 rows, 1 WAL record.
        let case_prefix1 = workspace.join("prefix-1");
        copy_tree(&fixture, &case_prefix1).unwrap();
        fs::write(
            case_prefix1.join(wal_target),
            &original_wal[..original_wal.len() - 40],
        )
        .unwrap();
        let report = validate_graph_fixture(&case_prefix1.join("graph"), true).unwrap();
        assert_eq!(report["recovery"]["torn_tail_repaired"], true);
        assert_eq!(report["graph"]["memory_count"], 2);
        assert_eq!(report["graph"]["append_row_count"], 64);
        assert_eq!(report["integrity"]["wal_record_count"], 1);

        // Prefix 0: truncate inside WAL record 1 (wal Memory) -> 1 memory, 64 rows, 0 WAL records.
        let case_prefix0 = workspace.join("prefix-0");
        copy_tree(&fixture, &case_prefix0).unwrap();
        fs::write(case_prefix0.join(wal_target), &original_wal[..96]).unwrap();
        let report = validate_graph_fixture(&case_prefix0.join("graph"), true).unwrap();
        assert_eq!(report["recovery"]["torn_tail_repaired"], true);
        assert_eq!(report["graph"]["memory_count"], 1);
        assert_eq!(report["graph"]["append_row_count"], 64);
        assert_eq!(report["integrity"]["wal_record_count"], 0);

        // Prefix 2: trailing bytes appended after WAL record 2 -> 2 memories, 72 rows, 2 WAL records.
        let case_prefix2 = workspace.join("prefix-2");
        copy_tree(&fixture, &case_prefix2).unwrap();
        let mut with_tail = original_wal.clone();
        with_tail.extend_from_slice(b"junk!");
        fs::write(case_prefix2.join(wal_target), &with_tail).unwrap();
        let report = validate_graph_fixture(&case_prefix2.join("graph"), true).unwrap();
        assert_eq!(report["recovery"]["torn_tail_repaired"], true);
        assert_eq!(report["recovery"]["discarded_wal_tail_bytes"], 5);
        assert_eq!(report["graph"]["memory_count"], 2);
        assert_eq!(report["graph"]["append_row_count"], 72);
        assert_eq!(report["integrity"]["wal_record_count"], 2);

        // Non-WAL targets must never silently accept an automatic WAL tail repair.
        let case_disallowed = workspace.join("disallowed");
        copy_tree(&fixture, &case_disallowed).unwrap();
        fs::write(
            case_disallowed.join(wal_target),
            &original_wal[..original_wal.len() - 40],
        )
        .unwrap();
        assert!(matches!(
            validate_graph_fixture(&case_disallowed.join("graph"), false),
            Err(ValidationError::Mismatch(_))
        ));

        let _ = fs::remove_dir_all(workspace);
    }

    #[test]
    fn graph_fixture_prefix_validator_rejects_partial_or_out_of_order_states() {
        assert!(validate_graph_fixture_prefix(false, true, 72, 2).is_ok());
        assert!(validate_graph_fixture_prefix(false, true, 64, 1).is_err());
        assert!(validate_graph_fixture_prefix(false, false, 64, 0).is_err());

        for valid in [(false, 64, 0), (true, 64, 1), (true, 72, 2)] {
            assert!(validate_graph_fixture_prefix(true, valid.0, valid.1, valid.2).is_ok());
        }
        for invalid in [
            (false, 72, 2),
            (false, 72, 1),
            (true, 68, 1),
            (true, 64, 2),
            (false, 64, 1),
            (true, 63, 0),
        ] {
            assert!(matches!(
                validate_graph_fixture_prefix(true, invalid.0, invalid.1, invalid.2),
                Err(ValidationError::Mismatch(_))
            ));
        }
    }

    #[test]
    fn daily_fuzz_wal_truncation_seeds_pass_under_auto_repair() {
        let workspace = unique_workspace().unwrap();
        let fixture = workspace.join("fixture");
        create_fixture(&fixture).unwrap();
        let targets = parser_targets(&fixture).unwrap();
        let wal_index = targets
            .iter()
            .position(|target| is_wal_target(target))
            .expect("fixture must contain a WAL target");

        for seed in [20261214u64, 20261215, 20261216] {
            for index in [wal_index, 57] {
                let case_workspace = workspace.join(format!("seed-{seed}-case-{index}"));
                fs::create_dir_all(&case_workspace).unwrap();
                let report = run_case(&case_workspace, &fixture, &targets, seed, index).unwrap();
                assert_eq!(
                    report["success"], true,
                    "seed {seed} index {index} report: {report}"
                );
                assert_ne!(report["result_kind"], "silent_corruption");
            }
        }

        let _ = fs::remove_dir_all(workspace);
    }
    #[test]
    fn wal_actions_are_explicit_and_exclusive() {
        for action in [
            "--wal-tail-generate",
            "--wal-tail-replay",
            "--wal-tail-shrink",
        ] {
            let parsed = Options::parse([action, "case.json"].map(str::to_string)).unwrap();
            assert_eq!(
                parsed.wal_action,
                Some((action.into(), PathBuf::from("case.json")))
            );
            assert!(
                Options::parse([action, "case.json", "--wal-tail"].map(str::to_string)).is_err()
            );
            assert!(Options::parse(
                [action, "case.json", "--wal-tail-replay", "other.json"].map(str::to_string)
            )
            .is_err());
        }
    }
}
