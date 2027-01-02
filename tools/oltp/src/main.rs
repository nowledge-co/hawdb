// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

mod backend;
mod diff;
mod runner;
#[cfg(test)]
mod tests;
mod tpcc;
mod tpcc_validate;
mod workload;

use backend::{Error, Result};
use runner::Manifest;
use std::{fs::OpenOptions, io::Write, path::Path};

fn write_new(path: &Path, value: &impl serde::Serialize) -> Result<()> {
    let mut file = OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(path)
        .map_err(Error::fatal)?;
    file.write_all(&serde_json::to_vec_pretty(value).map_err(Error::fatal)?)
        .map_err(Error::fatal)?;
    Ok(())
}
fn main() {
    if let Err(e) = cli() {
        eprintln!("{e}");
        std::process::exit(1)
    }
}
fn cli() -> Result<()> {
    let args = std::env::args().skip(1).collect::<Vec<_>>();
    if args.is_empty() || args[0] == "--help" {
        println!("oltp freeze MANIFEST.json [--warehouses N --districts N --customers N --items N --clients N --transactions N --warmup N --seed N]\noltp run MANIFEST.json NEW_RUN_DIR [--backend compare|hawdb|sqlite --rounds N] [--read-mode transaction|snapshot] [--hawdb-mode optimistic|validated] [--group-commit off|adaptive] [--shared-write-retries N] [--durability strict|buffered]\noltp diff BASE_DIR CANDIDATE_DIR [--json]\nStrict by default. Buffered runs can lose recent commits on power loss. Reports and failure evidence are retained in NEW_RUN_DIR. See tools/oltp/README.md for TPC-C deviations.");
        return Ok(());
    }
    match args[0].as_str() {
        "diff" => diff::run(&args[1..])?,
        "freeze" => {
            let mut m = Manifest::default();
            let path = args
                .get(1)
                .ok_or_else(|| Error::fatal("missing manifest path"))?;
            for pair in args[2..].chunks(2) {
                if pair.len() != 2 {
                    return Err(Error::fatal("missing option value"));
                }
                let n = pair[1].parse::<u64>().map_err(Error::fatal)?;
                match pair[0].as_str() {
                    "--warehouses" => {
                        m.scale.warehouses = i64::try_from(n).map_err(Error::fatal)?
                    }
                    "--districts" => m.scale.districts = i64::try_from(n).map_err(Error::fatal)?,
                    "--customers" => m.scale.customers = i64::try_from(n).map_err(Error::fatal)?,
                    "--items" => m.scale.items = i64::try_from(n).map_err(Error::fatal)?,
                    "--clients" => m.clients = usize::try_from(n).map_err(Error::fatal)?,
                    "--transactions" => {
                        m.transactions = usize::try_from(n).map_err(Error::fatal)?
                    }
                    "--warmup" => m.warmup = usize::try_from(n).map_err(Error::fatal)?,
                    "--seed" => m.seed = n,
                    _ => return Err(Error::fatal("unknown freeze option")),
                }
            }
            m.freeze()?;
            if serde_json::to_vec_pretty(&m).map_err(Error::fatal)?.len() > 64 * 1024 * 1024 {
                return Err(Error::fatal("manifest exceeds 64 MiB"));
            }
            write_new(Path::new(path), &m)?;
        }
        "run" => {
            let path = args
                .get(1)
                .ok_or_else(|| Error::fatal("missing manifest"))?;
            let root = args
                .get(2)
                .ok_or_else(|| Error::fatal("missing new run directory"))?;
            if std::fs::metadata(path).map_err(Error::fatal)?.len() > 64 * 1024 * 1024 {
                return Err(Error::fatal("manifest exceeds 64 MiB"));
            }
            let bytes = std::fs::read(path).map_err(Error::fatal)?;
            if bytes.len() > 64 * 1024 * 1024 {
                return Err(Error::fatal("manifest exceeds 64 MiB"));
            }
            let m: Manifest = serde_json::from_slice(&bytes).map_err(Error::fatal)?;
            m.validate()?;
            let mut backend = "compare";
            let mut rounds = 1;
            let mut settings = backend::Settings::default();
            for pair in args[3..].chunks(2) {
                if pair.len() != 2 {
                    return Err(Error::fatal("missing option value"));
                }
                match pair[0].as_str() {
                    "--read-mode" => {
                        settings.reads = match pair[1].as_str() {
                            "transaction" => backend::ReadMode::Transaction,
                            "snapshot" => backend::ReadMode::Snapshot,
                            _ => return Err(Error::fatal("invalid read mode")),
                        }
                    }
                    "--hawdb-mode" => {
                        settings.validated = match pair[1].as_str() {
                            "validated" => true,
                            "optimistic" => false,
                            _ => return Err(Error::fatal("invalid HawDB mode")),
                        }
                    }
                    "--group-commit" => {
                        settings.adaptive = match pair[1].as_str() {
                            "adaptive" => true,
                            "off" => false,
                            _ => return Err(Error::fatal("invalid group commit policy")),
                        }
                    }
                    "--durability" => {
                        settings.durability = match pair[1].as_str() {
                            "strict" => backend::Durability::Strict,
                            "buffered" => backend::Durability::Buffered,
                            _ => return Err(Error::fatal("invalid durability")),
                        }
                    }
                    "--shared-write-retries" => {
                        settings.shared_write_retries = pair[1].parse().map_err(Error::fatal)?;
                    }
                    "--backend" => backend = &pair[1],
                    "--rounds" => rounds = pair[1].parse().map_err(Error::fatal)?,
                    _ => return Err(Error::fatal("unknown run option")),
                }
            }
            if !(1..=20).contains(&rounds) || !matches!(backend, "compare" | "hawdb" | "sqlite") {
                return Err(Error::fatal("invalid backend or rounds"));
            }
            if backend == "sqlite" && settings.shared_write_retries != 0 {
                return Err(Error::fatal("shared write retries require HawDB"));
            }
            settings.validate()?;
            std::fs::create_dir(root).map_err(Error::fatal)?;
            write_new(&Path::new(root).join("manifest.json"), &m)?;
            let report = runner::compare(&m, Path::new(root), backend, rounds, settings);
            match report {
                Ok(report) => {
                    write_new(&Path::new(root).join("report.json"), &report)?;
                    println!(
                        "{}",
                        serde_json::to_string_pretty(&report).map_err(Error::fatal)?
                    );
                    if !report.verified {
                        write_new(
                            &Path::new(root).join("failure.json"),
                            &serde_json::json!({"status":"failed","performance_qualified":false,"failed_runs":report.failed_runs}),
                        )?;
                        return Err(Error::fatal(
                            "benchmark qualification failed; report and database evidence retained",
                        ));
                    }
                }
                Err(e) => {
                    write_new(
                        &Path::new(root).join("failure.json"),
                        &serde_json::json!({"status":"failed","message":e.to_string(),"performance_qualified":false}),
                    )?;
                    return Err(e);
                }
            }
        }
        _ => return Err(Error::fatal("unknown command; use --help")),
    }
    Ok(())
}
