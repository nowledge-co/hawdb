// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

use crate::{
    runner::{stats, summarize, Report, Run, MAX_RETRIES},
    Error, Manifest, Result,
};
use serde::Serialize;
use std::{fs::File, io::BufReader, path::Path};

fn read<T: serde::de::DeserializeOwned>(path: &Path, limit: u64) -> Result<T> {
    let file = File::open(path).map_err(|e| Error::fatal(format!("{}: {e}", path.display())))?;
    if file.metadata().map_err(Error::fatal)?.len() > limit {
        return Err(Error::fatal(format!(
            "{} exceeds diff size limit",
            path.display()
        )));
    }
    serde_json::from_reader(BufReader::new(file)).map_err(Error::fatal)
}

fn load(root: &Path) -> Result<(Manifest, Report)> {
    if root
        .join("failure.json")
        .try_exists()
        .map_err(Error::fatal)?
    {
        return Err(Error::fatal("run directory contains failure.json"));
    }
    let m: Manifest = read(&root.join("manifest.json"), 64 << 20)?;
    m.validate()?;
    let report = read(&root.join("report.json"), 256 << 20)?;
    Ok((m, report))
}

fn validate(m: &Manifest, report: &Report) -> Result<()> {
    if !report.verified
        || !report.failed_runs.is_empty()
        || report.runs.is_empty()
        || report.protocol != "oltp-v1/tpcc"
        || report.manifest_digest != m.digest
    {
        return Err(Error::fatal("unverified, empty or incompatible report"));
    }
    let mut inventory = std::collections::BTreeMap::new();
    for run in &report.runs {
        if !matches!(run.backend.as_str(), "sqlite" | "hawdb")
            || run.round >= 20
            || run.elapsed_ns == 0
            || run.validation_digest.is_empty()
            || run.reopen_digest != run.validation_digest
            || run.samples.len() != m.clients * m.transactions
        {
            return Err(Error::fatal("invalid run or reopen evidence"));
        }
        if crate::runner::store_size(&run.store_files)? != run.logical_store_bytes {
            return Err(Error::fatal(
                "logical store size disagrees with file inventory",
            ));
        }
        let next = inventory.entry(&run.backend).or_insert(0);
        if run.round != *next {
            return Err(Error::fatal("missing or duplicate round"));
        }
        *next += 1;
        for (pos, s) in run.samples.iter().enumerate() {
            let client = pos / m.transactions;
            let index = m.warmup + pos % m.transactions;
            let request = &m.traces[client][index];
            if s.client != client
                || s.index != index
                || s.kind != request.name()
                || s.expected_rollback != request.expected_rollback(&m.scale)
                || s.retries > MAX_RETRIES
            {
                return Err(Error::fatal("sample does not match measured request"));
            }
        }
        if stats(&run.samples) != run.stats {
            return Err(Error::fatal("reported statistics disagree with samples"));
        }
    }
    if inventory.values().min() != inventory.values().max() {
        return Err(Error::fatal("incomplete backend rounds"));
    }
    Ok(())
}

#[derive(Serialize)]
pub(crate) struct Metric {
    backend: String,
    round: usize,
    kind: String,
    samples: usize,
    name: String,
    before: f64,
    after: f64,
    change_pct: Option<f64>,
}

fn metrics(a: &Run, b: &Run, rows: &mut Vec<Metric>) {
    let mut add = |kind: &str, samples, name: &str, before: f64, after: f64| {
        rows.push(Metric {
            backend: a.backend.clone(),
            round: a.round,
            kind: kind.into(),
            samples,
            name: name.into(),
            before,
            after,
            change_pct: (before != 0.0).then(|| 100.0 * (after - before) / before),
        });
    };
    let tps = |r: &Run| {
        r.stats.values().map(|s| s.committed).sum::<usize>() as f64 * 1e9 / r.elapsed_ns as f64
    };
    let count = a.samples.len();
    add("all", count, "commit_tps", tps(a), tps(b));
    add(
        "all",
        count,
        "load_ms",
        a.load_ns as f64 / 1e6,
        b.load_ns as f64 / 1e6,
    );
    add(
        "all",
        count,
        "store_bytes",
        a.logical_store_bytes as f64,
        b.logical_store_bytes as f64,
    );
    for (name, x, y) in [
        ("validate_ms", a.validation_ns, b.validation_ns),
        ("reopen_ms", a.reopen_connect_ns, b.reopen_connect_ns),
        ("recheck_ms", a.reopen_validation_ns, b.reopen_validation_ns),
    ] {
        if let (Some(l), Some(r)) = (x, y) {
            add("all", count, name, l as f64 / 1e6, r as f64 / 1e6);
        }
    }
    let all_a = summarize(a.samples.iter());
    let all_b = summarize(b.samples.iter());
    let by_kind = a
        .stats
        .iter()
        .map(|(kind, x)| (kind.as_str(), x, &b.stats[kind]));
    for (kind, x, y) in std::iter::once(("all", &all_a, &all_b)).chain(by_kind) {
        let n = x.committed + x.expected_rollbacks;
        if n == 0 {
            continue;
        }
        add(kind, n, "retries", x.retries as f64, y.retries as f64);
        for (name, l, r) in [
            ("p50_ms", x.p50_ns, y.p50_ns),
            ("p95_ms", x.p95_ns, y.p95_ns),
            ("p99_ms", x.p99_ns, y.p99_ns),
        ] {
            if let (Some(l), Some(r)) = (l, r) {
                add(kind, n, name, l as f64 / 1e6, r as f64 / 1e6);
            }
        }
    }
}

pub(crate) fn compare(m: &Manifest, a: &Report, b: &Report) -> Result<Vec<Metric>> {
    validate(m, a)?;
    validate(m, b)?;
    if a.platform != b.platform
        || a.profile != b.profile
        || a.durability != b.durability
        || a.sqlite_version != b.sqlite_version
        || a.hawdb_features != b.hawdb_features
        || a.sql_profile != b.sql_profile
        || a.runs.len() != b.runs.len()
    {
        return Err(Error::fatal(
            "different platform, build, SQL, durability or run count",
        ));
    }
    let mut rows = Vec::new();
    for (left, right) in a.runs.iter().zip(&b.runs) {
        if (left.round, &left.backend) != (right.round, &right.backend) {
            return Err(Error::fatal("different backend or round order"));
        }
        if m.clients == 1
            && (left.validation_digest != right.validation_digest
                || left
                    .samples
                    .iter()
                    .zip(&right.samples)
                    .any(|(x, y)| x.output != y.output))
        {
            return Err(Error::fatal("sequential results differ"));
        }
        metrics(left, right, &mut rows);
    }
    Ok(rows)
}

pub(crate) fn run(args: &[String]) -> Result<()> {
    if !(args.len() == 2 || (args.len() == 3 && args[2] == "--json")) {
        return Err(Error::fatal(
            "usage: oltp diff BASE_DIR CANDIDATE_DIR [--json]",
        ));
    }
    let (m, a) = load(Path::new(&args[0]))?;
    let (other, b) = load(Path::new(&args[1]))?;
    if m.digest != other.digest {
        return Err(Error::fatal("different frozen workloads"));
    }
    let rows = compare(&m, &a, &b)?;
    if args.len() == 3 {
        println!(
            "{}",
            serde_json::json!({"manifest_digest":m.digest,"before_revision":a.source_revision,"after_revision":b.source_revision,"clients":m.clients,"metrics":rows})
        );
    } else {
        println!(
            "{} -> {}  clients={}  manifest={}",
            a.source_revision, b.source_revision, m.clients, m.digest
        );
        println!("backend round transaction       n metric              before          after     change");
        for r in rows {
            let change = r
                .change_pct
                .map_or_else(|| "n/a".into(), |v| format!("{v:+.2}%"));
            println!(
                "{:<7} {:>5} {:<12} {:>6} {:<12} {:>14.3} {:>14.3} {:>10}",
                r.backend, r.round, r.kind, r.samples, r.name, r.before, r.after, change
            );
        }
    }
    Ok(())
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;

    pub(crate) fn check_report(m: &Manifest, original: &Report) {
        let copy =
            || serde_json::from_value::<Report>(serde_json::to_value(original).unwrap()).unwrap();
        let mut b = copy();
        b.runs[0].elapsed_ns *= 2;
        let rows = compare(m, original, &b).unwrap();
        assert_eq!(rows[0].name, "commit_tps");
        assert!((rows[0].change_pct.unwrap() + 50.0).abs() < 1e-8);
        assert!(rows
            .iter()
            .any(|r| r.name == "retries" && r.change_pct.is_none()));
        assert!(rows
            .iter()
            .any(|r| r.kind == "delivery" && r.name == "p99_ms"));
        assert!(rows.iter().any(|r| r.name == "recheck_ms"));
        let mut legacy = serde_json::to_value(original).unwrap();
        for run in legacy["runs"].as_array_mut().unwrap() {
            for key in ["validation_ns", "reopen_connect_ns", "reopen_validation_ns"] {
                run.as_object_mut().unwrap().remove(key);
            }
        }
        let legacy = serde_json::from_value(legacy).unwrap();
        assert!(!compare(m, original, &legacy)
            .unwrap()
            .iter()
            .any(|r| r.name == "recheck_ms"));
        let reject = |change: fn(&mut Report)| {
            let mut candidate = copy();
            change(&mut candidate);
            assert!(compare(m, original, &candidate).is_err());
        };
        reject(|r| r.verified = false);
        reject(|r| r.runs[0].logical_store_bytes = 0);
        reject(|r| {
            let run = &mut r.runs[0];
            run.store_files = vec![("a".into(), u64::MAX), ("b".into(), 1)];
            run.logical_store_bytes = 0;
        });
        reject(|r| r.profile.clear());
        reject(|r| r.manifest_digest.clear());
        reject(|r| r.runs[0].reopen_digest.clear());
        reject(|r| r.runs[0].samples[0].index += 1);
        reject(|r| r.runs[0].samples[0].output.push(crate::backend::Cell::Null));
        reject(|r| r.runs[0].stats.clear());
        reject(|r| r.runs[0].round += 1);
        reject(|r| {
            r.runs.pop();
        });
        reject(|r| {
            r.runs[0].samples.pop();
        });
    }
}
