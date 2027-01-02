// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

use hawdb::{
    ConcurrentDatabase, ConcurrentDatabaseTransaction, ConcurrentTransactionOptions,
    TransactionIsolation, TransactionRetryGate, Value,
};
use rusqlite::{
    types::{Value as SqlValue, ValueRef},
    Connection,
};
use serde::{Deserialize, Serialize};
use std::{
    path::{Path, PathBuf},
    sync::Arc,
};

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum Cell {
    Null,
    Int(i64),
    Text(String),
}
impl From<i64> for Cell {
    fn from(v: i64) -> Self {
        Self::Int(v)
    }
}
impl From<&str> for Cell {
    fn from(v: &str) -> Self {
        Self::Text(v.into())
    }
}
pub type Rows = Vec<Vec<Cell>>;
pub type Result<T> = std::result::Result<T, Error>;
#[derive(Debug)]
pub struct Error {
    pub retryable: bool,
    pub message: String,
}
impl Error {
    pub fn fatal(message: impl ToString) -> Self {
        Self {
            retryable: false,
            message: message.to_string(),
        }
    }
}
impl std::fmt::Display for Error {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.message)
    }
}
impl std::error::Error for Error {}
impl From<hawdb::HawDBError> for Error {
    fn from(e: hawdb::HawDBError) -> Self {
        Self {
            retryable: e.is_retryable_transaction_conflict(),
            message: e.to_string(),
        }
    }
}
impl From<rusqlite::Error> for Error {
    fn from(e: rusqlite::Error) -> Self {
        Self {
            retryable: matches!(&e,rusqlite::Error::SqliteFailure(c,_) if matches!(c.code,rusqlite::ErrorCode::DatabaseBusy|rusqlite::ErrorCode::DatabaseLocked)),
            message: e.to_string(),
        }
    }
}

/// Each worker owns a session; a workload never knows the native connection type.
pub trait Session: Send {
    fn retry_gate(&self) -> Option<Arc<TransactionRetryGate>> {
        None
    }
    fn begin(&mut self, read_only: bool) -> Result<()>;
    fn query(&mut self, sql: &str, params: &[Cell]) -> Result<Rows>;
    fn commit(&mut self) -> Result<()>;
    fn rollback(&mut self) -> Result<()>;
}
#[derive(Clone, Copy, Default, PartialEq, Eq)]
pub enum Durability {
    #[default]
    Strict,
    Buffered,
}

impl Durability {
    fn policies(self) -> (hawdb::DurabilityPolicy, &'static str, i64) {
        match self {
            Self::Strict => (hawdb::DurabilityPolicy::SyncOnEveryWrite, "FULL", 2),
            Self::Buffered => (hawdb::DurabilityPolicy::SyncOnCheckpoint, "NORMAL", 1),
        }
    }
}

#[derive(Clone, Copy, Default, PartialEq, Eq)]
pub enum ReadMode {
    #[default]
    Transaction,
    Snapshot,
}

#[derive(Clone, Copy, Default)]
pub enum HawdbMode {
    #[default]
    Optimistic,
    Pessimistic,
    Validated,
}

#[derive(Clone, Copy, Default)]
pub struct Settings {
    pub reads: ReadMode,
    pub mode: HawdbMode,
    pub adaptive: bool,
    pub durability: Durability,
}
impl Settings {
    pub fn validate(self) -> Result<()> {
        if self.adaptive && self.durability == Durability::Buffered {
            return Err(Error::fatal(
                "adaptive group commit requires strict durability",
            ));
        }
        Ok(())
    }

    pub fn description(self) -> String {
        let group = if self.adaptive {
            " (adaptive group candidate, 16 entries, 1 MiB, 500 us)"
        } else {
            ""
        };
        let (hawdb, sqlite, _) = self.durability.policies();
        let sync = if cfg!(target_os = "macos") {
            " fullfsync=ON"
        } else {
            ""
        };
        let mode = match self.mode {
            HawdbMode::Optimistic => "optimistic",
            HawdbMode::Pessimistic => "pessimistic pinned snapshot",
            HawdbMode::Validated => "pessimistic validated current read",
        };
        let reads = match self.reads {
            ReadMode::Transaction => "transaction",
            ReadMode::Snapshot => "published snapshot",
        };
        format!("hawdb {hawdb:?}{group}; sqlite WAL/{sqlite}{sync} busy_timeout=5s; read-only via {reads}; serializable {mode}")
    }
}

fn sqlite_connection(path: &Path, durability: Durability) -> Result<Connection> {
    let c = Connection::open(path)?;
    let (_, sync, expected) = durability.policies();
    c.pragma_update(None, "synchronous", sync)?;
    if c.pragma_query_value(None, "synchronous", |row| row.get::<_, i64>(0))? != expected {
        return Err(Error::fatal("SQLite refused requested synchronous mode"));
    }
    if cfg!(target_os = "macos") {
        c.pragma_update(None, "fullfsync", true)?;
        if !c.pragma_query_value(None, "fullfsync", |row| row.get::<_, bool>(0))? {
            return Err(Error::fatal("SQLite refused fullfsync"));
        }
    }
    Ok(c)
}

#[derive(Clone)]
pub enum Factory {
    Hawdb(Arc<ConcurrentDatabase>, Arc<TransactionRetryGate>, Settings),
    Sqlite(PathBuf, Durability),
}
impl Factory {
    pub fn open(backend: &str, path: &Path, settings: Settings) -> Result<Self> {
        settings.validate()?;
        #[cfg(not(feature = "zstd"))]
        if backend == "hawdb" {
            static INSTALLED: std::sync::OnceLock<
                std::result::Result<(), hawdb::compression::CompressionBackendAlreadyInitialized>,
            > = std::sync::OnceLock::new();
            (*INSTALLED.get_or_init(hawdb::compression::install_uncompressed_storage))
                .map_err(Error::fatal)?;
        }
        match backend {
            "hawdb" => Ok(Self::Hawdb(
                Arc::new(if settings.adaptive {
                    let config = hawdb::WalGroupCommitConfig::benchmark_adaptive_candidate(
                        std::num::NonZeroUsize::new(16).unwrap(),
                        std::num::NonZeroU64::new(1024 * 1024).unwrap(),
                        std::time::Duration::from_micros(500),
                    )?;
                    ConcurrentDatabase::new_with_wal_group_commit(
                        hawdb::Database::open(path)?,
                        config,
                    )
                } else {
                    ConcurrentDatabase::open_with_durability(
                        path,
                        settings.durability.policies().0,
                    )?
                }),
                Arc::default(),
                settings,
            )),
            "sqlite" => {
                let c = sqlite_connection(path, settings.durability)?;
                c.pragma_update(None, "journal_mode", "WAL")?;
                if c.pragma_query_value(None, "journal_mode", |row| row.get::<_, String>(0))?
                    != "wal"
                {
                    return Err(Error::fatal("SQLite refused WAL mode"));
                }
                Ok(Self::Sqlite(path.into(), settings.durability))
            }
            _ => Err(Error::fatal(format!("unsupported backend: {backend}"))),
        }
    }
    pub fn connect(&self) -> Result<Box<dyn Session>> {
        Ok(match self {
            Self::Hawdb(db, gate, settings) => Box::new(Hawdb {
                settings: *settings,
                gate: Arc::clone(gate),
                db: Arc::clone(db),
                tx: None,
                read: None,
            }),
            Self::Sqlite(path, durability) => {
                let c = sqlite_connection(path, *durability)?;
                c.busy_timeout(std::time::Duration::from_secs(5))?;
                Box::new(Sqlite(c))
            }
        })
    }
}
struct Hawdb {
    settings: Settings,
    gate: Arc<TransactionRetryGate>,
    db: Arc<ConcurrentDatabase>,
    // Keep both slots in the reusable session to avoid a box per request.
    // Only begin populates a slot, after checking both are empty.
    tx: Option<ConcurrentDatabaseTransaction>,
    read: Option<hawdb::DatabaseReadTransaction>,
}
impl Session for Hawdb {
    fn retry_gate(&self) -> Option<Arc<TransactionRetryGate>> {
        Some(Arc::clone(&self.gate))
    }
    fn begin(&mut self, read_only: bool) -> Result<()> {
        if self.tx.is_some() || self.read.is_some() {
            return Err(Error::fatal("nested transaction"));
        }
        if read_only && self.settings.reads == ReadMode::Snapshot {
            // One publication covers every statement, even across writer commits.
            self.read = Some(self.db.begin_read_transaction()?);
            return Ok(());
        }
        let options = match self.settings.mode {
            HawdbMode::Optimistic => ConcurrentTransactionOptions::optimistic(),
            HawdbMode::Pessimistic | HawdbMode::Validated => {
                ConcurrentTransactionOptions::pessimistic(hawdb::DEFAULT_PESSIMISTIC_LOCK_TIMEOUT)
            }
        }
        .with_isolation(TransactionIsolation::Serializable);
        self.tx = Some(match self.settings.mode {
            HawdbMode::Validated => self
                .db
                .begin_transaction_with_validated_current_read(options)?,
            HawdbMode::Pessimistic | HawdbMode::Optimistic => self.db.begin_transaction(options)?,
        });
        Ok(())
    }
    fn query(&mut self, sql: &str, params: &[Cell]) -> Result<Rows> {
        let params = params
            .iter()
            .map(|v| match v {
                Cell::Null => Value::Null,
                Cell::Int(v) => Value::Int(*v),
                Cell::Text(v) => Value::String(v.clone()),
            })
            .collect::<Vec<_>>();
        let output = match &mut self.tx {
            Some(tx) => tx.query_sql_with_params(sql, &params)?,
            None => match &self.read {
                Some(read) => read.query_sql_with_params(sql, &params)?,
                None => self.db.query_sql_with_params(sql, &params)?,
            },
        };
        output
            .value_rows()
            .map(|row| {
                row.iter()
                    .map(|value| match value {
                        Value::Null => Ok(Cell::Null),
                        Value::Int(value) => Ok(Cell::Int(*value)),
                        Value::String(value) => Ok(Cell::Text(value.clone())),
                        other => Err(Error::fatal(format!("unsupported result cell: {other:?}"))),
                    })
                    .collect()
            })
            .collect()
    }

    fn commit(&mut self) -> Result<()> {
        if self.read.take().is_some() {
            return Ok(());
        }
        self.tx
            .take()
            .ok_or_else(|| Error::fatal("no transaction"))?
            .commit()?;
        Ok(())
    }
    fn rollback(&mut self) -> Result<()> {
        self.read = None;
        if let Some(tx) = self.tx.take() {
            tx.rollback();
        }
        Ok(())
    }
}
struct Sqlite(Connection);
impl Session for Sqlite {
    fn begin(&mut self, read_only: bool) -> Result<()> {
        self.0.execute_batch(if read_only {
            "BEGIN"
        } else {
            "BEGIN IMMEDIATE"
        })?;
        Ok(())
    }
    fn query(&mut self, sql: &str, params: &[Cell]) -> Result<Rows> {
        let params = params
            .iter()
            .map(|v| match v {
                Cell::Null => SqlValue::Null,
                Cell::Int(v) => SqlValue::Integer(*v),
                Cell::Text(v) => SqlValue::Text(v.clone()),
            })
            .collect::<Vec<_>>();
        let mut statement = self.0.prepare_cached(sql)?;
        if statement.parameter_count() != params.len() {
            return Err(Error::fatal("parameter inventory mismatch"));
        }
        for (index, value) in params.iter().enumerate() {
            let position = statement
                .parameter_index(&format!("${}", index + 1))?
                .ok_or_else(|| Error::fatal("missing numbered parameter"))?;
            statement.raw_bind_parameter(position, value)?;
        }
        let count = statement.column_count();
        if count == 0 {
            statement.raw_execute()?;
            return Ok(vec![]);
        }
        let mut cursor = statement.raw_query();
        let mut rows = vec![];
        while let Some(row) = cursor.next()? {
            let mut cells = vec![];
            for c in 0..count {
                cells.push(match row.get_ref(c)? {
                    ValueRef::Null => Cell::Null,
                    ValueRef::Integer(v) => Cell::Int(v),
                    ValueRef::Text(v) => {
                        Cell::Text(std::str::from_utf8(v).map_err(Error::fatal)?.into())
                    }
                    other => {
                        return Err(Error::fatal(format!("unsupported SQLite cell: {other:?}")))
                    }
                });
            }
            rows.push(cells);
        }
        Ok(rows)
    }
    fn commit(&mut self) -> Result<()> {
        self.0.execute_batch("COMMIT")?;
        Ok(())
    }
    fn rollback(&mut self) -> Result<()> {
        if !self.0.is_autocommit() {
            self.0.execute_batch("ROLLBACK")?;
        }
        Ok(())
    }
}
pub fn integer(row: &[Cell], index: usize) -> Result<i64> {
    match row.get(index) {
        Some(Cell::Int(v)) => Ok(*v),
        other => Err(Error::fatal(format!(
            "expected integer at {index}: {other:?}"
        ))),
    }
}
pub fn one(session: &mut dyn Session, sql: &str, params: &[Cell]) -> Result<Vec<Cell>> {
    let mut rows = session.query(sql, params)?;
    if rows.len() != 1 {
        return Err(Error::fatal(format!(
            "expected one row for {sql}, got {}",
            rows.len()
        )));
    }
    Ok(rows.remove(0))
}
