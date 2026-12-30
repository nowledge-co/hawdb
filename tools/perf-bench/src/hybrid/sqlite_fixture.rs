// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

//! Host-supplied external SQLite eligible-ID fixture (#2962).
//!
//! Uses the system `sqlite3` CLI when present so HawDB keeps zero production or
//! Cargo SQLite dependency. Falls back deterministically to an in-process
//! sorted index when `sqlite3` is not installed on the host, recording the
//! active mode explicitly in benchmark metadata.

use std::io::Write;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::time::Instant;

#[derive(Debug, Clone)]
pub struct SqliteMetaRow {
    pub doc_id: String,
    pub kind: String,
    pub space_id: Option<String>,
    pub source_type: String,
    pub label: String,
    pub thread_id: Option<String>,
    pub role: Option<String>,
    pub importance: i64,
    pub created_at: i64,
    pub has_semantic_embedding: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SqliteFixtureMode {
    Sqlite3Cli,
    InProcessFallback,
}

impl SqliteFixtureMode {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Sqlite3Cli => "sqlite3_cli",
            Self::InProcessFallback => "in_process_fallback",
        }
    }
}

pub struct SqliteIdFixture {
    mode: SqliteFixtureMode,
    db_path: PathBuf,
    fallback_rows: Vec<SqliteMetaRow>,
    pub build_ms: f64,
}

fn sql_quote(s: &str) -> String {
    format!("'{}'", s.replace('\'', "''"))
}

fn sqlite3_available() -> bool {
    Command::new("sqlite3")
        .arg("--version")
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .status()
        .is_ok_and(|s| s.success())
}

impl SqliteIdFixture {
    pub fn build(dir: &Path, rows: &[SqliteMetaRow]) -> Result<Self, String> {
        let t0 = Instant::now();
        let db_path = dir.join("host_meta.sqlite");
        if sqlite3_available() {
            let mut script = String::with_capacity(rows.len() * 128 + 512);
            script.push_str(
                "PRAGMA journal_mode=OFF;\n\
                 PRAGMA synchronous=OFF;\n\
                 CREATE TABLE host_docs (\n\
                   doc_id TEXT PRIMARY KEY,\n\
                   kind TEXT NOT NULL,\n\
                   space_id TEXT,\n\
                   source_type TEXT NOT NULL,\n\
                   label TEXT NOT NULL,\n\
                   thread_id TEXT,\n\
                   role TEXT,\n\
                   importance INTEGER NOT NULL,\n\
                   created_at INTEGER NOT NULL,\n\
                   has_semantic_embedding INTEGER NOT NULL\n\
                 );\n\
                 BEGIN TRANSACTION;\n",
            );
            for r in rows {
                let space = r
                    .space_id
                    .as_deref()
                    .map_or_else(|| "NULL".to_string(), sql_quote);
                let thread = r
                    .thread_id
                    .as_deref()
                    .map_or_else(|| "NULL".to_string(), sql_quote);
                let role = r
                    .role
                    .as_deref()
                    .map_or_else(|| "NULL".to_string(), sql_quote);
                let has_emb = i32::from(r.has_semantic_embedding);
                script.push_str(&format!(
                    "INSERT INTO host_docs VALUES ({},{},{},{},{},{},{},{},{},{});\n",
                    sql_quote(&r.doc_id),
                    sql_quote(&r.kind),
                    space,
                    sql_quote(&r.source_type),
                    sql_quote(&r.label),
                    thread,
                    role,
                    r.importance,
                    r.created_at,
                    has_emb
                ));
            }
            script.push_str(
                "COMMIT;\n\
                 CREATE INDEX idx_host_space_imp ON host_docs(kind, space_id, importance, created_at);\n\
                 CREATE INDEX idx_host_thread_role ON host_docs(kind, thread_id, role);\n",
            );

            let mut child = Command::new("sqlite3")
                .arg(&db_path)
                .stdin(Stdio::piped())
                .stdout(Stdio::null())
                .stderr(Stdio::piped())
                .spawn()
                .map_err(|e| format!("spawn sqlite3 build: {e}"))?;
            child
                .stdin
                .as_mut()
                .ok_or_else(|| "sqlite3 stdin unavailable".to_string())?
                .write_all(script.as_bytes())
                .map_err(|e| format!("write sqlite3 build script: {e}"))?;
            let out = child
                .wait_with_output()
                .map_err(|e| format!("wait sqlite3 build: {e}"))?;
            if !out.status.success() {
                let err = String::from_utf8_lossy(&out.stderr);
                return Err(format!("sqlite3 build failed: {err}"));
            }
            Ok(Self {
                mode: SqliteFixtureMode::Sqlite3Cli,
                db_path,
                fallback_rows: Vec::new(),
                build_ms: t0.elapsed().as_secs_f64() * 1000.0,
            })
        } else {
            let mut fallback_rows = rows.to_vec();
            fallback_rows.sort_by(|a, b| a.doc_id.cmp(&b.doc_id));
            Ok(Self {
                mode: SqliteFixtureMode::InProcessFallback,
                db_path,
                fallback_rows,
                build_ms: t0.elapsed().as_secs_f64() * 1000.0,
            })
        }
    }

    pub fn mode(&self) -> SqliteFixtureMode {
        self.mode
    }

    /// Queries eligible `Memory` external IDs matching `(space_id, min_importance,
    /// min_created_at, require_semantic_embedding)` from the external SQLite store.
    pub fn query_memory_eligible_ids(
        &self,
        space_id: &str,
        min_importance: i64,
        min_created_at: i64,
        require_semantic_embedding: bool,
    ) -> Result<(Vec<String>, f64), String> {
        let t0 = Instant::now();
        match self.mode {
            SqliteFixtureMode::Sqlite3Cli => {
                let emb_clause = if require_semantic_embedding {
                    " AND has_semantic_embedding = 1"
                } else {
                    ""
                };
                let sql = format!(
                    "SELECT doc_id FROM host_docs \
                     WHERE kind = 'memory' AND space_id = {} AND importance >= {} AND created_at >= {}{} \
                     ORDER BY doc_id;",
                    sql_quote(space_id),
                    min_importance,
                    min_created_at,
                    emb_clause
                );
                let out = Command::new("sqlite3")
                    .arg("-readonly")
                    .arg(&self.db_path)
                    .arg(&sql)
                    .output()
                    .map_err(|e| format!("sqlite3 query failed: {e}"))?;
                if !out.status.success() {
                    return Err(format!(
                        "sqlite3 query exited with {}: {}",
                        out.status,
                        String::from_utf8_lossy(&out.stderr)
                    ));
                }
                let ids: Vec<String> = String::from_utf8_lossy(&out.stdout)
                    .lines()
                    .filter(|line| !line.is_empty())
                    .map(str::to_string)
                    .collect();
                Ok((ids, t0.elapsed().as_secs_f64() * 1000.0))
            }
            SqliteFixtureMode::InProcessFallback => {
                let ids: Vec<String> = self
                    .fallback_rows
                    .iter()
                    .filter(|r| {
                        r.kind == "memory"
                            && r.space_id.as_deref() == Some(space_id)
                            && r.importance >= min_importance
                            && r.created_at >= min_created_at
                            && (!require_semantic_embedding || r.has_semantic_embedding)
                    })
                    .map(|r| r.doc_id.clone())
                    .collect();
                Ok((ids, t0.elapsed().as_secs_f64() * 1000.0))
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::runner::ExclusiveRunDir;

    #[test]
    fn sqlite_fixture_returns_deterministic_sorted_eligible_ids() {
        let dir = ExclusiveRunDir::create_under(&std::env::temp_dir()).unwrap();
        let rows = vec![
            SqliteMetaRow {
                doc_id: "mem_002".into(),
                kind: "memory".into(),
                space_id: Some("space_hot".into()),
                source_type: "note".into(),
                label: "architecture".into(),
                thread_id: None,
                role: None,
                importance: 90,
                created_at: 1_700_000_005_000,
                has_semantic_embedding: true,
            },
            SqliteMetaRow {
                doc_id: "mem_001".into(),
                kind: "memory".into(),
                space_id: Some("space_hot".into()),
                source_type: "note".into(),
                label: "architecture".into(),
                thread_id: None,
                role: None,
                importance: 85,
                created_at: 1_700_000_002_000,
                has_semantic_embedding: true,
            },
            SqliteMetaRow {
                doc_id: "mem_003".into(),
                kind: "memory".into(),
                space_id: Some("space_hot".into()),
                source_type: "note".into(),
                label: "architecture".into(),
                thread_id: None,
                role: None,
                importance: 20,
                created_at: 1_700_000_009_000,
                has_semantic_embedding: true,
            },
        ];
        let fixture = SqliteIdFixture::build(dir.path(), &rows).unwrap();
        let (ids, _ms) = fixture
            .query_memory_eligible_ids("space_hot", 80, 1_700_000_000_000, true)
            .unwrap();
        assert_eq!(ids, vec!["mem_001".to_string(), "mem_002".to_string()]);
    }
}
