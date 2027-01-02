// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

use crate::{
    backend::{Cell, Error, Factory, Result, Session, Settings},
    tpcc::Tpcc,
    workload::{requests, CommitInventory, Outcome, Request, Scale, Workload},
};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::{
    collections::BTreeMap,
    path::Path,
    sync::{Arc, Barrier},
    time::{Duration, Instant},
};

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Manifest {
    pub version: u32,
    pub workload: String,
    pub scale: Scale,
    pub clients: usize,
    pub transactions: usize,
    pub warmup: usize,
    pub seed: u64,
    pub traces: Vec<Vec<Request>>,
    pub digest: String,
}
impl Default for Manifest {
    fn default() -> Self {
        Self {
            version: 1,
            workload: "tpcc".into(),
            scale: Scale::default(),
            clients: 1,
            transactions: 100,
            warmup: 20,
            seed: 7,
            traces: vec![],
            digest: String::new(),
        }
    }
}
impl Manifest {
    fn check_config(&self) -> Result<()> {
        self.scale.validate()?;
        if self.version != 1
            || self.workload != "tpcc"
            || !(1..=64).contains(&self.clients)
            || !(1..=100000).contains(&self.transactions)
            || self.warmup > 100000
            || self.clients * (self.transactions + self.warmup) > 200000
            || self.scale.warehouses * self.scale.districts * self.scale.customers > 100000
        {
            return Err(Error::fatal("unsupported workload/version or run budget"));
        }
        Ok(())
    }
    fn identity(&self) -> Result<String> {
        let mut copy = self.clone();
        copy.digest.clear();
        Ok(
            Sha256::digest(serde_json::to_vec(&copy).map_err(Error::fatal)?)
                .iter()
                .map(|byte| format!("{byte:02x}"))
                .collect(),
        )
    }
    pub fn freeze(&mut self) -> Result<()> {
        self.check_config()?;
        self.traces = (0..self.clients)
            .map(|client| {
                requests(
                    &self.scale,
                    self.seed.wrapping_add(client as u64),
                    self.warmup + self.transactions,
                )
            })
            .collect();
        self.digest = self.identity()?;
        Ok(())
    }
    pub fn commit_inventory(&self) -> CommitInventory {
        let mut expected = CommitInventory::default();
        for (client, trace) in self.traces.iter().enumerate() {
            for (index, request) in trace.iter().enumerate() {
                let id = request_id(client, index);
                match request {
                    Request::Payment { .. } => {
                        expected.payments.insert(id);
                    }
                    Request::NewOrder { .. } if !request.expected_rollback(&self.scale) => {
                        expected.new_orders.insert(id);
                    }
                    _ => {}
                }
            }
        }
        expected
    }
    pub fn validate(&self) -> Result<()> {
        self.check_config()?;
        if self.identity()? != self.digest
            || self.traces.len() != self.clients
            || self
                .traces
                .iter()
                .any(|t| t.len() != self.warmup + self.transactions)
        {
            return Err(Error::fatal("manifest identity/inventory mismatch"));
        }
        for trace in &self.traces {
            for request in trace {
                request.validate(&self.scale)?;
            }
        }
        Ok(())
    }
}
#[derive(Debug, Serialize, Deserialize)]
pub struct Sample {
    pub client: usize,
    pub index: usize,
    pub kind: String,
    pub elapsed_ns: u64,
    pub retries: usize,
    pub expected_rollback: bool,
    pub output: Vec<Cell>,
}
#[derive(Debug, Serialize, Deserialize, PartialEq)]
pub struct Stats {
    pub committed: usize,
    pub expected_rollbacks: usize,
    pub retries: usize,
    pub p50_ns: Option<u64>,
    pub p95_ns: Option<u64>,
    pub p99_ns: Option<u64>,
}
#[derive(Debug, Serialize, Deserialize)]
pub struct GroupStats {
    pub entries: u64,
    pub syncs: u64,
    pub fsync_micros: u64,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct Run {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub group_commit: Option<GroupStats>,
    pub backend: String,
    pub round: usize,
    pub load_ns: u64,
    pub validation_ns: Option<u64>,
    pub reopen_connect_ns: Option<u64>,
    pub reopen_validation_ns: Option<u64>,
    pub elapsed_ns: u64,
    pub new_order_per_minute: f64,
    pub stats: BTreeMap<String, Stats>,
    pub samples: Vec<Sample>,
    pub validation_digest: String,
    pub reopen_digest: String,
    pub logical_store_bytes: u64,
    pub store_files: Vec<(String, u64)>,
}
#[derive(Debug, Serialize, Deserialize)]
pub struct FailedRun {
    pub backend: String,
    pub round: usize,
    pub expected_requests: usize,
    pub completed_requests: Option<usize>,
    pub reason: String,
}
#[derive(Debug, Serialize, Deserialize)]
pub struct Report {
    pub protocol: String,
    pub manifest_digest: String,
    pub source_revision: String,
    pub platform: String,
    pub profile: String,
    pub durability: String,
    pub sqlite_version: String,
    pub hawdb_features: String,
    pub sql_profile: String,
    pub verified: bool,
    pub failed_runs: Vec<FailedRun>,
    pub runs: Vec<Run>,
}
fn ns(start: Instant) -> u64 {
    u64::try_from(start.elapsed().as_nanos()).unwrap_or(u64::MAX)
}
fn workload(name: &str) -> Result<&'static dyn Workload> {
    match name {
        "tpcc" => Ok(&Tpcc),
        _ => Err(Error::fatal(format!("unsupported workload: {name}"))),
    }
}
fn request_id(client: usize, index: usize) -> i64 {
    (client as i64 + 1) * 1000000 + index as i64 + 1
}
fn execute(
    session: &mut dyn Session,
    workload: &dyn Workload,
    trace: &[Request],
    client: usize,
    start_index: usize,
    scale: &Scale,
) -> Result<Vec<Sample>> {
    let gate = session.retry_gate();
    let shared_write_retries = session.shared_write_retries();
    let mut samples = vec![];
    for (index, request) in trace.iter().enumerate() {
        let index = start_index + index;
        let id = request_id(client, index);
        let expected_rollback = request.expected_rollback(scale);
        let start = Instant::now();
        let mut retries = 0;
        loop {
            // Queue before begin, never with a pinned snapshot. Charge the
            // entire wait to the logical request, including failed attempts.
            // Shared retries are ordinary writers. They cannot bypass an
            // already queued protected attempt. Read retries stay exclusive.
            let protected = retries > shared_write_retries || (retries > 0 && request.read_only());
            let permit = match &gate {
                Some(gate) if protected || !request.read_only() => Some(
                    gate.enter(protected, ADMISSION_WAIT)
                        .ok_or_else(|| Error::fatal(format!(
                            "client={client} index={index} kind={} retries={retries}: transaction admission timed out", request.name()
                        )))?,
                ),
                _ => None,
            };
            let attempt: Result<(bool, Vec<Cell>)> = (|| {
                session.begin(request.read_only())?;
                let outcome = workload.execute(session, request, id, scale)?;
                if matches!(outcome, Outcome::ExpectedRollback) != expected_rollback {
                    return Err(Error::fatal(
                        "transaction outcome differs from frozen request",
                    ));
                }
                match outcome {
                    Outcome::ExpectedRollback => {
                        session.rollback()?;
                        Ok((true, vec![]))
                    }
                    Outcome::Committed(output) => {
                        session.commit()?;
                        Ok((false, output))
                    }
                }
            })();
            match attempt {
                Ok((expected_rollback, output)) => {
                    samples.push(Sample {
                        client,
                        index,
                        kind: request.name().into(),
                        elapsed_ns: ns(start),
                        retries,
                        expected_rollback,
                        output,
                    });
                    break;
                }
                Err(e) => {
                    session.rollback().map_err(|rollback| {
                        Error::fatal(format!("rollback failed after {e}: {rollback}"))
                    })?;
                    drop(permit);
                    if !e.retryable || retries >= MAX_RETRIES {
                        return Err(Error::fatal(format!(
                            "client={client} index={index} kind={} retries={retries}: {e}",
                            request.name()
                        )));
                    }
                    retries += 1;
                    std::thread::sleep(std::time::Duration::from_micros(100 * (retries as u64)));
                }
            }
        }
    }
    Ok(samples)
}
fn group_snapshot(factory: &Factory) -> Result<Option<hawdb::WalGroupCommitSnapshot>> {
    match factory {
        Factory::Hawdb(db, _, _) => Ok(Some(db.wal_group_commit_snapshot()?)),
        Factory::Sqlite(..) => Ok(None),
    }
}

struct Phase {
    group_commit: Option<GroupStats>,
    elapsed_ns: u64,
    samples: Vec<Sample>,
    sessions: Vec<Box<dyn Session>>,
}
fn phase(factory: &Factory, m: &Manifest) -> Result<Phase> {
    let workload = workload(&m.workload)?;
    let ready = Arc::new(Barrier::new(m.clients + 1));
    let go = Arc::new(Barrier::new(m.clients + 1));
    let mut workers = vec![];
    for client in 0..m.clients {
        let trace = m.traces[client].clone();
        let warmup = m.warmup;
        let scale = m.scale.clone();
        let f = factory.clone();
        let ready = Arc::clone(&ready);
        let go = Arc::clone(&go);
        workers.push(std::thread::spawn(move || {
            // Even a setup failure/panic must release both barriers.
            let setup = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                let mut session = f.connect()?;
                execute(&mut *session, workload, &trace[..warmup], client, 0, &scale)?;
                Ok::<_, Error>(session)
            }))
            .unwrap_or_else(|_| Err(Error::fatal("warmup worker panicked")));
            ready.wait();
            go.wait();
            let mut session = setup?;
            let samples = execute(
                &mut *session,
                workload,
                &trace[warmup..],
                client,
                warmup,
                &scale,
            )?;
            Ok::<_, Error>((samples, session))
        }));
    }
    ready.wait();
    // Release and join every worker even if the first snapshot fails.
    let before = group_snapshot(factory);
    let start = Instant::now();
    go.wait();
    let mut samples = vec![];
    let mut sessions = vec![];
    let mut failure = None;
    for worker in workers {
        match worker.join() {
            Ok(Ok((mut output, session))) => {
                samples.append(&mut output);
                sessions.push(session);
            }
            Ok(Err(e)) => failure = Some(e),
            Err(_) => failure = Some(Error::fatal("benchmark worker panicked")),
        }
    }
    if let Some(e) = failure {
        return Err(e);
    }
    let elapsed_ns = ns(start);
    samples.sort_by_key(|s| (s.client, s.index));
    let group_commit = match (before?, group_snapshot(factory)?) {
        (Some(a), Some(b)) if b.activation != hawdb::WalGroupCommitActivation::Disabled => {
            Some(GroupStats {
                entries: b.grouped_wal_entries - a.grouped_wal_entries,
                syncs: b.shared_sync_count - a.shared_sync_count,
                fsync_micros: b.total_fsync_micros - a.total_fsync_micros,
            })
        }
        _ => None,
    };
    Ok(Phase {
        group_commit,
        elapsed_ns,
        samples,
        sessions,
    })
}

pub(crate) fn stats(samples: &[Sample]) -> BTreeMap<String, Stats> {
    [
        "new_order",
        "payment",
        "order_status",
        "delivery",
        "stock_level",
    ]
    .into_iter()
    .map(|name| {
        (
            name.into(),
            summarize(samples.iter().filter(|s| s.kind == name)),
        )
    })
    .collect()
}

pub(crate) const MAX_RETRIES: usize = 20;
const ADMISSION_WAIT: Duration = Duration::from_secs(30);

pub(crate) fn summarize<'a>(samples: impl Iterator<Item = &'a Sample>) -> Stats {
    let mut retries = 0;
    let mut rollbacks = 0;
    let mut latencies = samples
        .map(|s| {
            retries += s.retries;
            rollbacks += usize::from(s.expected_rollback);
            s.elapsed_ns
        })
        .collect::<Vec<_>>();
    latencies.sort_unstable();
    let percentile = |p: usize| {
        (!latencies.is_empty()).then(|| latencies[(latencies.len() * p).div_ceil(100) - 1])
    };
    Stats {
        committed: latencies.len() - rollbacks,
        expected_rollbacks: rollbacks,
        retries,
        p50_ns: percentile(50),
        p95_ns: percentile(95),
        p99_ns: percentile(99),
    }
}
fn run(m: &Manifest, root: &Path, backend: &str, round: usize, settings: Settings) -> Result<Run> {
    let path = root.join(format!("{backend}-{round}"));
    let start = Instant::now();
    let factory = Factory::open(backend, &path, settings)?;
    let workload = workload(&m.workload)?;
    workload.load(&mut *factory.connect()?, &m.scale)?;
    let load_ns = ns(start);
    workload.validate(&mut *factory.connect()?, &m.scale, None)?;
    let Phase {
        group_commit,
        elapsed_ns,
        samples,
        sessions,
    } = phase(&factory, m)?;
    if samples.len() != m.clients * m.transactions {
        return Err(Error::fatal("incomplete measured inventory"));
    }
    let expected = m.commit_inventory();
    let mut session = factory.connect()?;
    let start = Instant::now();
    let validation_digest = workload.validate(&mut *session, &m.scale, Some(&expected))?;
    let validation_ns = Some(ns(start));
    drop(session);
    let store_files = store_files(&path, backend)?;
    let logical_store_bytes = store_size(&store_files)?;
    drop(sessions);
    drop(factory);
    let start = Instant::now();
    let reopened = Factory::open(backend, &path, settings)?;
    let mut session = reopened.connect()?;
    let reopen_connect_ns = Some(ns(start));
    let start = Instant::now();
    let reopen_digest = workload.validate(&mut *session, &m.scale, Some(&expected))?;
    let reopen_validation_ns = Some(ns(start));
    drop(session);
    if validation_digest != reopen_digest {
        return Err(Error::fatal("reopen changed logical contents"));
    }
    let stats = stats(&samples);
    let new_order_per_minute =
        stats["new_order"].committed as f64 * 60e9 / (elapsed_ns.max(1) as f64);
    Ok(Run {
        group_commit,
        backend: backend.into(),
        round,
        load_ns,
        validation_ns,
        reopen_connect_ns,
        reopen_validation_ns,
        elapsed_ns,
        new_order_per_minute,
        stats,
        samples,
        validation_digest,
        reopen_digest,
        logical_store_bytes,
        store_files,
    })
}
pub(crate) fn store_size(files: &[(String, u64)]) -> Result<u64> {
    files.iter().try_fold(0u64, |sum, (_, bytes)| {
        sum.checked_add(*bytes)
            .ok_or_else(|| Error::fatal("store file size sum overflow"))
    })
}

fn store_files(path: &Path, backend: &str) -> Result<Vec<(String, u64)>> {
    fn collect(path: &Path, root: &Path, files: &mut Vec<(String, u64)>) -> Result<()> {
        let metadata = std::fs::symlink_metadata(path).map_err(Error::fatal)?;
        if metadata.file_type().is_symlink() {
            return Err(Error::fatal(
                "unexpected symlink in private benchmark store",
            ));
        }
        if metadata.is_dir() {
            for entry in std::fs::read_dir(path).map_err(Error::fatal)? {
                collect(&entry.map_err(Error::fatal)?.path(), root, files)?;
            }
        } else if metadata.is_file() {
            files.push((
                path.strip_prefix(root)
                    .map_err(Error::fatal)?
                    .to_string_lossy()
                    .into_owned(),
                metadata.len(),
            ));
        }
        Ok(())
    }
    let mut files = vec![];
    if backend == "sqlite" {
        let root = path
            .parent()
            .ok_or_else(|| Error::fatal("store has no parent"))?;
        collect(path, root, &mut files)?;
        for suffix in ["-wal", "-shm"] {
            let mut name = path.as_os_str().to_os_string();
            name.push(suffix);
            let file = std::path::PathBuf::from(name);
            if file.exists() {
                collect(&file, root, &mut files)?;
            }
        }
    } else {
        collect(path, path, &mut files)?;
    }
    files.sort();
    Ok(files)
}

pub fn compare(
    m: &Manifest,
    root: &Path,
    backend: &str,
    rounds: usize,
    settings: Settings,
) -> Result<Report> {
    m.validate()?;
    let mut runs = vec![];
    let mut failed_runs = vec![];
    for round in 0..rounds {
        let backends = if backend == "compare" {
            if round % 2 == 0 {
                vec!["hawdb", "sqlite"]
            } else {
                vec!["sqlite", "hawdb"]
            }
        } else {
            vec![backend]
        };
        let mut pair = vec![];
        for backend in backends {
            match run(m, root, backend, round, settings) {
                Ok(result) => {
                    crate::write_new(&root.join(format!("{backend}-{round}.json")), &result)?;
                    pair.push(result);
                }
                Err(error) => {
                    let failed = FailedRun {
                        backend: backend.into(),
                        round,
                        expected_requests: m.clients * m.transactions,
                        completed_requests: None,
                        reason: error.to_string(),
                    };
                    crate::write_new(
                        &root.join(format!("{backend}-{round}.failure.json")),
                        &failed,
                    )?;
                    failed_runs.push(failed);
                }
            }
        }
        if m.clients == 1 && pair.len() == 2 {
            let a = &pair[0];
            let b = &pair[1];
            if a.validation_digest != b.validation_digest
                || a.samples
                    .iter()
                    .map(|s| (&s.kind, s.expected_rollback, &s.output))
                    .collect::<Vec<_>>()
                    != b.samples
                        .iter()
                        .map(|s| (&s.kind, s.expected_rollback, &s.output))
                        .collect::<Vec<_>>()
            {
                failed_runs.push(FailedRun{backend:"comparison".into(),round,expected_requests:m.transactions,completed_requests:Some(m.transactions),reason:"sequential database results differ; retained run receipts are not performance-qualified".into()});
            }
        }
        runs.extend(pair);
    }
    let admission = match settings.shared_write_retries {
        0 => "FIFO admission for retries".to_owned(),
        n => format!(
            "{n} shared write retries before FIFO admission, immediate FIFO for read retries"
        ),
    };
    Ok(Report {
        protocol: format!("oltp-v1/{}", workload(&m.workload)?.name()),
        manifest_digest: m.digest.clone(),
        source_revision: option_env!("OLTP_SOURCE_REVISION").unwrap_or("unattested; retain build revision with binary").into(),
        platform: format!("{}-{}",std::env::consts::OS,std::env::consts::ARCH),
        profile: if cfg!(debug_assertions){"checked"}else{"release"}.into(),
        durability: format!("{} conflicts with {admission} (wait {ADMISSION_WAIT:?}) vs write BEGIN IMMEDIATE/read BEGIN; admission and commit included in latency",settings.description()),
        sqlite_version: rusqlite::version().into(),
        hawdb_features: if cfg!(feature = "zstd") { "no-default-features,test-zstd" } else { "no-default-features,uncompressed" }.into(),
        sql_profile: "portable bounded-row aggregates inside serializable transactions".into(),
        verified: failed_runs.is_empty(),
        failed_runs,
        runs,
    })
}

#[cfg(test)]
mod boundary_tests {
    use super::*;
    use std::sync::atomic::{AtomicUsize, Ordering};
    struct FakeWorkload(AtomicUsize);
    impl Workload for FakeWorkload {
        fn name(&self) -> &'static str {
            "boundary"
        }
        fn load(&self, _: &mut dyn Session, _: &Scale) -> Result<()> {
            Ok(())
        }
        fn validate(
            &self,
            _: &mut dyn Session,
            _: &Scale,
            _: Option<&CommitInventory>,
        ) -> Result<String> {
            Ok(String::new())
        }
        fn execute(&self, _: &mut dyn Session, _: &Request, _: i64, _: &Scale) -> Result<Outcome> {
            self.0.fetch_add(1, Ordering::Relaxed);
            Ok(Outcome::Committed(vec![]))
        }
    }
    struct FakeSession {
        commits: usize,
        rollbacks: usize,
        retryable: bool,
    }
    impl Session for FakeSession {
        fn begin(&mut self, _: bool) -> Result<()> {
            Ok(())
        }
        fn query(&mut self, _: &str, _: &[Cell]) -> Result<Vec<Vec<Cell>>> {
            Ok(vec![])
        }
        fn commit(&mut self) -> Result<()> {
            self.commits += 1;
            if self.commits == 1 {
                Err(Error {
                    retryable: self.retryable,
                    message: "injected commit outcome".into(),
                })
            } else {
                std::thread::sleep(std::time::Duration::from_millis(3));
                Ok(())
            }
        }
        fn rollback(&mut self) -> Result<()> {
            self.rollbacks += 1;
            Ok(())
        }
    }
    #[test]
    fn known_conflict_replays_whole_request_and_latency_includes_commit() {
        let workload = FakeWorkload(AtomicUsize::new(0));
        let mut s = FakeSession {
            commits: 0,
            rollbacks: 0,
            retryable: true,
        };
        let input = Request::StockLevel {
            warehouse: 1,
            district: 1,
            threshold: 10,
        };
        let result = execute(&mut s, &workload, &[input], 0, 0, &Scale::default()).unwrap();
        assert_eq!(workload.0.load(Ordering::Relaxed), 2);
        assert_eq!(s.commits, 2);
        assert_eq!(s.rollbacks, 1);
        assert_eq!(result[0].retries, 1);
        assert!(result[0].elapsed_ns >= 3_000_000);
    }
    #[test]
    fn unknown_commit_outcome_is_never_retried() {
        let workload = FakeWorkload(AtomicUsize::new(0));
        let mut s = FakeSession {
            commits: 0,
            rollbacks: 0,
            retryable: false,
        };
        let input = Request::StockLevel {
            warehouse: 1,
            district: 1,
            threshold: 10,
        };
        assert!(execute(&mut s, &workload, &[input], 0, 0, &Scale::default()).is_err());
        assert_eq!(workload.0.load(Ordering::Relaxed), 1);
        assert_eq!(s.commits, 1);
        assert_eq!(s.rollbacks, 1);
    }
    #[test]
    fn repeated_conflicts_protect_one_full_attempt_then_reset() {
        #[derive(Default)]
        struct Participant {
            gate: Arc<hawdb::TransactionRetryGate>,
            read_only: bool,
            conflicts: usize,
            shared: usize,
            commits: usize,
        }
        impl Participant {
            fn check(&self) {
                let protected = self.gate.enter(false, Duration::ZERO).is_none();
                assert_eq!(
                    self.gate.enter(true, Duration::ZERO).is_some(),
                    self.read_only && !protected
                );
                let limit = if self.read_only { 0 } else { self.shared };
                assert_eq!(protected, self.conflicts > limit && self.commits == 0);
            }
        }
        impl Session for Participant {
            fn shared_write_retries(&self) -> usize {
                self.shared
            }
            fn retry_gate(&self) -> Option<Arc<hawdb::TransactionRetryGate>> {
                Some(self.gate.clone())
            }
            fn begin(&mut self, read_only: bool) -> Result<()> {
                assert_eq!(read_only, self.read_only);
                self.check();
                Ok(())
            }
            fn query(&mut self, _: &str, _: &[Cell]) -> Result<Vec<Vec<Cell>>> {
                unreachable!()
            }
            fn commit(&mut self) -> Result<()> {
                self.check();
                if self.conflicts < 3 {
                    return Err(Error {
                        retryable: true,
                        message: "conflict".into(),
                    });
                }
                self.commits += 1;
                Ok(())
            }
            fn rollback(&mut self) -> Result<()> {
                self.check();
                self.conflicts += 1;
                Ok(())
            }
        }
        for input in [
            Request::Delivery {
                warehouse: 1,
                carrier: 1,
            },
            Request::StockLevel {
                warehouse: 1,
                district: 1,
                threshold: 10,
            },
        ] {
            for shared in [0, 1, 2, 3] {
                let mut participant = Participant {
                    shared,
                    read_only: input.read_only(),
                    ..Default::default()
                };
                let workload = FakeWorkload(AtomicUsize::new(0));
                let samples = execute(
                    &mut participant,
                    &workload,
                    &[input.clone(), input.clone()],
                    0,
                    0,
                    &Scale::default(),
                )
                .unwrap();
                assert_eq!((samples[0].retries, samples[1].retries), (3, 0));
                assert_eq!(participant.commits, 2);
                assert!(participant.gate.enter(true, Duration::ZERO).is_some());
            }
        }
    }

    struct WrongOutcome(bool);
    impl Workload for WrongOutcome {
        fn name(&self) -> &'static str {
            "injected"
        }
        fn load(&self, _: &mut dyn Session, _: &Scale) -> Result<()> {
            Ok(())
        }
        fn validate(
            &self,
            _: &mut dyn Session,
            _: &Scale,
            _: Option<&CommitInventory>,
        ) -> Result<String> {
            Ok(String::new())
        }
        fn execute(&self, _: &mut dyn Session, _: &Request, _: i64, _: &Scale) -> Result<Outcome> {
            Ok(if self.0 {
                Outcome::ExpectedRollback
            } else {
                Outcome::Committed(vec![])
            })
        }
    }
    fn new_order(sentinel: bool) -> Request {
        Request::NewOrder {
            warehouse: 1,
            district: 1,
            customer: 1,
            lines: (1..=5)
                .map(|item| crate::workload::Line {
                    item: if sentinel && item == 5 { 16 } else { item },
                    warehouse: 1,
                    quantity: 5,
                })
                .collect(),
        }
    }
    #[test]
    fn outcome_mismatch_fails_before_commit_or_sample_publication() {
        let scale = Scale {
            warehouses: 1,
            districts: 1,
            customers: 10,
            items: 15,
        };
        for sentinel in [false, true] {
            let mut session = FakeSession {
                commits: 0,
                rollbacks: 0,
                retryable: true,
            };
            let request = new_order(sentinel);
            request.validate(&scale).unwrap();
            let error = execute(
                &mut session,
                &WrongOutcome(!sentinel),
                &[request],
                0,
                0,
                &scale,
            )
            .unwrap_err();
            assert!(error
                .to_string()
                .contains("outcome differs from frozen request"));
            assert_eq!(session.commits, 0);
            assert_eq!(session.rollbacks, 1);
        }
    }
    struct DroppedCommit {
        inner: Box<dyn Session>,
        commits: usize,
        lose: Option<usize>,
    }
    impl Session for DroppedCommit {
        fn begin(&mut self, read_only: bool) -> Result<()> {
            self.inner.begin(read_only)
        }
        fn query(&mut self, sql: &str, params: &[Cell]) -> Result<Vec<Vec<Cell>>> {
            self.inner.query(sql, params)
        }
        fn commit(&mut self) -> Result<()> {
            let index = self.commits;
            self.commits += 1;
            if self.lose == Some(index) {
                self.inner.rollback()
            } else {
                self.inner.commit()
            }
        }
        fn rollback(&mut self) -> Result<()> {
            self.inner.rollback()
        }
    }
    #[test]
    fn frozen_commit_ids_detect_whole_lost_acknowledged_transactions() {
        for backend in ["sqlite", "hawdb"] {
            for kind in ["payment", "new_order"] {
                for lost_index in [0, 1] {
                    let root = std::env::temp_dir().join(format!(
                        "oltp-lost-{}-{}-{backend}-{kind}-{lost_index}",
                        std::process::id(),
                        std::time::SystemTime::now()
                            .duration_since(std::time::UNIX_EPOCH)
                            .unwrap()
                            .as_nanos()
                    ));
                    std::fs::create_dir(&root).unwrap();
                    let path = root.join("db");
                    let factory = Factory::open(backend, &path, Settings::default()).unwrap();
                    let mut manifest = Manifest {
                        scale: Scale {
                            warehouses: 1,
                            districts: 1,
                            customers: 10,
                            items: 15,
                        },
                        clients: 2,
                        transactions: 2,
                        warmup: 1,
                        ..Manifest::default()
                    };
                    let request = if kind == "payment" {
                        Request::Payment {
                            warehouse: 1,
                            district: 1,
                            customer_warehouse: 1,
                            customer_district: 1,
                            customer: 1,
                            by_name: false,
                            amount: 123,
                        }
                    } else {
                        new_order(false)
                    };
                    manifest.traces = vec![vec![request.clone(), request, new_order(true)]; 2];
                    manifest.digest = manifest.identity().unwrap();
                    manifest.validate().unwrap();
                    let expected = manifest.commit_inventory();
                    if kind == "payment" {
                        assert_eq!(
                            expected.payments.iter().copied().collect::<Vec<_>>(),
                            vec![1000001, 1000002, 2000001, 2000002]
                        );
                        assert!(expected.new_orders.is_empty());
                    } else {
                        assert_eq!(
                            expected.new_orders.iter().copied().collect::<Vec<_>>(),
                            vec![1000001, 1000002, 2000001, 2000002]
                        );
                        assert!(expected.payments.is_empty());
                    }
                    Tpcc.load(&mut *factory.connect().unwrap(), &manifest.scale)
                        .unwrap();
                    for client in 0..2 {
                        let mut session = DroppedCommit {
                            inner: factory.connect().unwrap(),
                            commits: 0,
                            lose: if client == 1 { Some(lost_index) } else { None },
                        };
                        // All requests report success, including warmup, but one entire commit is absent.
                        execute(
                            &mut session,
                            &Tpcc,
                            &manifest.traces[client][..1],
                            client,
                            0,
                            &manifest.scale,
                        )
                        .unwrap();
                        let samples = execute(
                            &mut session,
                            &Tpcc,
                            &manifest.traces[client][1..],
                            client,
                            1,
                            &manifest.scale,
                        )
                        .unwrap();
                        assert!(!samples[0].expected_rollback);
                        assert!(samples[1].expected_rollback);
                    }
                    let mut session = factory.connect().unwrap();
                    let digest = Tpcc.validate(&mut *session, &manifest.scale, None).unwrap();
                    let error = Tpcc
                        .validate(&mut *session, &manifest.scale, Some(&expected))
                        .unwrap_err();
                    assert!(error.to_string().contains(if kind == "payment" {
                        "Payment IDs differ"
                    } else {
                        "New-Order IDs differ"
                    }));
                    drop(session);
                    drop(factory);
                    let reopened = Factory::open(backend, &path, Settings::default()).unwrap();
                    let mut session = reopened.connect().unwrap();
                    assert_eq!(
                        digest,
                        Tpcc.validate(&mut *session, &manifest.scale, None).unwrap()
                    );
                    assert!(Tpcc
                        .validate(&mut *session, &manifest.scale, Some(&expected))
                        .is_err());
                }
            }
        }
    }
}
