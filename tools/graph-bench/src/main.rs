// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

mod fixture;
#[cfg(test)]
mod tests;
use fixture::{Case, Manifest};
use hawdb::{
    bulk_import::{bulk_import, BulkImportPlan, NodeCsvSource, RelationshipCsvSource},
    Database, Value,
};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::{
    collections::BTreeMap,
    fs::{self, File},
    io::Write,
    path::Path,
    time::Instant,
};

type Result<T> = std::result::Result<T, Box<dyn std::error::Error>>;
const HELP: &str = "graph-bench freeze supernode NEW_INPUT DEGREE
graph-bench freeze snb NEW_INPUT [DATAGEN_DIR START_ID END_ID]
graph-bench run INPUT NEW_RUN ROUNDS
graph-bench diff BASE_RUN CANDIDATE_RUN [--json]";

fn save(path: &Path, data: &impl Serialize) -> Result<()> {
    let bytes = serde_json::to_vec_pretty(data)?;
    File::create_new(path)?.write_all(&bytes)?;
    Ok(())
}
fn read<T: serde::de::DeserializeOwned>(path: &Path) -> Result<T> {
    let file = File::open(path)?;
    if file.metadata()?.len() > 32 << 20 {
        return Err("oversized benchmark JSON".into());
    }
    Ok(serde_json::from_reader(std::io::BufReader::new(file))?)
}
fn identity(m: &Manifest) -> Result<String> {
    Ok(Sha256::digest(serde_json::to_vec(m)?)
        .iter()
        .map(|b| format!("{b:02x}"))
        .collect())
}
fn ns(t: Instant) -> Result<u64> {
    Ok(t.elapsed().as_nanos().try_into()?)
}

#[derive(Serialize, Deserialize)]
struct Sample {
    elapsed_ns: u64,
    adjacency_bytes: u64,
    adjacency_records_decoded: u64,
    descriptor_bytes: u64,
    rows: Vec<Vec<i64>>,
}
#[derive(Serialize, Deserialize)]
struct Trial {
    case: String,
    open_ns: u64,
    first: Sample,
    warm: Sample,
}
#[derive(Serialize, Deserialize)]
struct Report {
    verified: bool,
    storage: String,
    digest: String,
    platform: String,
    profile: String,
    revision: String,
    import_ns: u64,
    rounds: usize,
    trials: Vec<Trial>,
}

fn measure(db: &Database, case: &Case) -> Result<Sample> {
    let params = case
        .params
        .iter()
        .map(|(k, v)| (k.clone(), Value::Int(*v)))
        .collect();
    let before = db.storage_residency_report()?.graph_index_reads;
    let t = Instant::now();
    let out =
        db.begin_read_transaction()?
            .query_with_params_bounded(&case.query, &params, Some(21))?;
    let elapsed_ns = ns(t)?;
    let after = db.storage_residency_report()?.graph_index_reads;
    let delta = |end: u64, start: u64| end.checked_sub(start).ok_or("graph counter reset");
    let adjacency_bytes = delta(after.adjacency_bytes_read, before.adjacency_bytes_read)?;
    let adjacency_records_decoded = delta(
        after.adjacency_records_decoded,
        before.adjacency_records_decoded,
    )?;
    let descriptor_bytes = delta(
        after.adjacency_descriptor_storage_bytes_read,
        before.adjacency_descriptor_storage_bytes_read,
    )?;
    let mut rows = vec![];
    for row in out.rows.iter() {
        let mut values = vec![];
        for name in ["x", "y"] {
            if let Some(Value::Int(n)) = row.get(name) {
                values.push(*n)
            }
        }
        if values.len() != row.len() || !row.contains_key("x") {
            return Err("unexpected result shape".into());
        }
        rows.push(values);
    }
    if rows != case.expected {
        return Err(format!(
            "{} expected {:?}, received {:?}",
            case.name, case.expected, rows
        )
        .into());
    }
    Ok(Sample {
        elapsed_ns,
        adjacency_bytes,
        adjacency_records_decoded,
        descriptor_bytes,
        rows,
    })
}
fn execute(input: &Path, root: &Path, rounds: usize) -> Result<Report> {
    let m: Manifest = read(&input.join("manifest.json"))?;
    if m != fixture::derive(input, &m.workload, m.start, m.end)? {
        return Err("frozen data or query mismatch".into());
    }
    save(&root.join("manifest.json"), &m)?;
    let db_path = root.join("store");
    let mut nodes = NodeCsvSource::plain(input.join("person_0_0.csv"), "Person");
    nodes.id_group = Some("Person".into());
    nodes.delimiter = Some(b'|');
    let mut edges = RelationshipCsvSource::plain(
        input.join("person_knows_person_0_0.csv"),
        "KNOWS",
        "Person",
        "Person",
    );
    edges.delimiter = Some(b'|');
    let plan = BulkImportPlan {
        nodes: vec![nodes],
        relationships: vec![edges],
        options: Default::default(),
    };
    let t = Instant::now();
    let imported = bulk_import(&db_path, &plan)?;
    let import_ns = ns(t)?;
    if (imported.nodes_imported, imported.relationships_imported) != (m.nodes, m.edges) {
        return Err("import inventory mismatch".into());
    }
    let mut trials = Vec::new();
    for _ in 0..rounds {
        for case in &m.cases {
            let t = Instant::now();
            let db = Database::open_with_config(
                &db_path,
                hawdb::DatabaseConfig {
                    storage_residency_mode: hawdb::StorageResidencyMode::OutOfCore,
                    segment_cache_capacity_bytes: 16 * 1024 * 1024,
                    read_only: true,
                    recovery_mode: hawdb::RecoveryMode::Strict,
                    max_read_result_rows: Some(21),
                    max_read_result_payload_bytes: Some(64 * 1024),
                    ..Default::default()
                },
            )?;
            let open_ns = ns(t)?;
            let first = measure(&db, case)?;
            let warm = measure(&db, case)?;
            trials.push(Trial {
                case: case.name.clone(),
                open_ns,
                first,
                warm,
            });
        }
    }
    Ok(Report {
        verified: true,
        storage: "out-of-core/16MiB/read-only/strict".into(),
        digest: identity(&m)?,
        platform: format!("{}-{}", std::env::consts::OS, std::env::consts::ARCH),
        profile: if cfg!(debug_assertions) {
            "checked"
        } else {
            "release"
        }
        .into(),
        revision: option_env!("GRAPH_BENCH_REVISION")
            .unwrap_or("unattested")
            .into(),
        import_ns,
        rounds,
        trials,
    })
}
fn run(input: &Path, root: &Path, rounds: usize) -> Result<()> {
    if !(1..=1000).contains(&rounds) {
        return Err("rounds must be 1..1000".into());
    }
    fs::create_dir(root)?;
    match execute(input, root, rounds) {
        Ok(report) => {
            save(&root.join("report.json"), &report)?;
            show(&report, None);
            Ok(())
        }
        Err(e) => {
            save(
                &root.join("failure.json"),
                &serde_json::json!({"verified":false,"error":e.to_string()}),
            )?;
            Err(e)
        }
    }
}
fn verified(root: &Path) -> Result<Report> {
    if root.join("failure.json").try_exists()? {
        return Err("failed run".into());
    }
    let m: Manifest = read(&root.join("manifest.json"))?;
    let r: Report = read(&root.join("report.json"))?;
    if !r.verified
        || r.digest != identity(&m)?
        || m.version != 1
        || m.cases.is_empty()
        || !(1..=1000).contains(&r.rounds)
        || r.trials.len() != r.rounds * m.cases.len()
    {
        return Err("incomplete or mismatched report".into());
    }
    for (trial, c) in r.trials.iter().zip(m.cases.iter().cycle()) {
        if trial.case != c.name || trial.first.rows != c.expected || trial.warm.rows != c.expected {
            return Err("saved sample mismatch".into());
        }
    }
    Ok(r)
}
fn metrics(report: &Report) -> BTreeMap<String, u64> {
    let mut series = BTreeMap::<String, Vec<u64>>::new();
    for t in &report.trials {
        for (key, v) in [
            ("open_ns", t.open_ns),
            ("first_ns", t.first.elapsed_ns),
            ("warm_ns", t.warm.elapsed_ns),
            ("first_adj_bytes", t.first.adjacency_bytes),
            ("warm_adj_bytes", t.warm.adjacency_bytes),
            ("first_decoded", t.first.adjacency_records_decoded),
            ("warm_decoded", t.warm.adjacency_records_decoded),
            ("first_descriptor_bytes", t.first.descriptor_bytes),
            ("warm_descriptor_bytes", t.warm.descriptor_bytes),
        ] {
            series
                .entry(format!("{}.{}", t.case, key))
                .or_default()
                .push(v);
        }
    }
    let mut out = BTreeMap::from([("import_ns".to_string(), report.import_ns)]);
    for (name, mut values) in series {
        values.sort_unstable();
        for p in [50, 95, 99] {
            out.insert(
                format!("{name}.p{p}"),
                values[(values.len() * p).div_ceil(100) - 1],
            );
        }
    }
    out
}
fn show(a: &Report, b: Option<&Report>) {
    let other = b.map(metrics);
    println!(
        "rounds={} profile={} source={} candidate={}",
        a.rounds,
        a.profile,
        a.revision,
        b.map_or("-", |r| r.revision.as_str())
    );
    for (name, x) in metrics(a) {
        if let Some(map) = &other {
            let y = map[&name];
            let change = if x == 0 {
                "n/a".into()
            } else {
                format!("{:+.2}%", 100.0 * (y as f64 / x as f64 - 1.0))
            };
            println!("{name:<36} {x:>14} {y:>14} {change:>10}");
        } else {
            println!("{name:<36} {x:>14}");
        }
    }
}
fn diff(a: &Path, b: &Path, json: bool) -> Result<()> {
    let a = verified(a)?;
    let b = verified(b)?;
    if a.storage != b.storage
        || a.digest != b.digest
        || a.rounds != b.rounds
        || a.platform != b.platform
        || a.profile != b.profile
    {
        return Err("incompatible workload, rounds, platform or profile".into());
    }
    if json {
        let after = metrics(&b);
        let rows=metrics(&a).into_iter().map(|(metric,before)|{
            let candidate=after[&metric];
            let change=(before!=0).then(||100.0*(candidate as f64/before as f64-1.0));
            serde_json::json!({"metric":metric,"before":before,"after":candidate,"change_pct":change})
        }).collect::<Vec<_>>();
        println!(
            "{}",
            serde_json::json!({"manifest":a.digest,"rounds":a.rounds,"profile":a.profile,"before_revision":a.revision,"after_revision":b.revision,"metrics":rows})
        );
    } else {
        show(&a, Some(&b));
    }
    Ok(())
}
fn cli(args: &[String]) -> Result<()> {
    match args {
        [cmd, kind, path, rest @ ..] if cmd == "freeze" => {
            fixture::freeze(Path::new(path), kind, rest)
        }
        [cmd, input, out, n] if cmd == "run" => run(Path::new(input), Path::new(out), n.parse()?),
        [cmd, a, b] if cmd == "diff" => diff(Path::new(a), Path::new(b), false),
        [cmd, a, b, flag] if cmd == "diff" && flag == "--json" => {
            diff(Path::new(a), Path::new(b), true)
        }
        [flag] if flag == "--help" => {
            println!("{HELP}");
            Ok(())
        }
        _ => Err(HELP.into()),
    }
}
fn main() {
    if let Err(e) = cli(&std::env::args().skip(1).collect::<Vec<_>>()) {
        eprintln!("{e}");
        std::process::exit(1)
    }
}
