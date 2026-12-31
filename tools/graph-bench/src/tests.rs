// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

use super::*;
fn directory() -> std::path::PathBuf {
    let p = std::env::temp_dir().join(format!(
        "graph-bench-{}-{}-{}",
        std::process::id(),
        std::thread::current().name().unwrap().replace(':', "_"),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    fs::create_dir(&p).unwrap();
    p
}

#[test]
fn snb_projection_path_and_replay() -> Result<()> {
    let dir = directory();
    let data = dir.join("data");
    fixture::freeze(&data, "snb", &[])?;
    let m: Manifest = read(&data.join("manifest.json"))?;
    assert_eq!(
        m.cases[1].expected,
        vec![vec![2, 9], vec![3, 9], vec![1, 5]]
    );
    assert_eq!(m.cases[2].expected, vec![vec![4]]);
    let copy = dir.join("projected");
    fixture::freeze(
        &copy,
        "snb",
        &[data.display().to_string(), "0".into(), "6".into()],
    )?;
    let second: Manifest = read(&copy.join("manifest.json"))?;
    assert_eq!(m, second);
    let out = dir.join("replay");
    run(&copy, &out, 1)?;
    diff(&out, &out, false)?;
    assert!(run(&copy, &out, 1).is_err());
    assert!(fixture::freeze(&copy, "snb", &[]).is_err());
    let mut r = verified(&out)?;
    r.trials[0].warm.rows.clear();
    fs::write(out.join("report.json"), serde_json::to_vec(&r)?)?;
    assert!(verified(&out).is_err());
    Ok(())
}
#[test]
fn star_paging_and_incomplete_report() -> Result<()> {
    let dir = directory();
    let input = dir.join("star");
    fixture::freeze(&input, "supernode", &["100".into()])?;
    let out = dir.join("out");
    run(&input, &out, 2)?;
    let mut report = verified(&out)?;
    assert_eq!(report.trials.len(), 8);
    assert_eq!(report.trials[2].first.rows[0], [91]);
    assert!(report.trials[3].warm.rows.is_empty());
    report.trials.pop();
    fs::write(out.join("report.json"), serde_json::to_vec(&report)?)?;
    assert!(verified(&out).is_err());
    Ok(())
}
#[test]
fn disconnected_and_tampered() -> Result<()> {
    let dir = directory();
    let input = dir.join("input");
    fixture::freeze(&input, "snb", &[])?;
    assert!(fixture::derive(&input, "snb", 0, 8)?.cases[2]
        .expected
        .is_empty());
    let mut m: Manifest = read(&input.join("manifest.json"))?;
    m.cases[0].query = "DELETE n".into();
    fs::write(input.join("manifest.json"), serde_json::to_vec(&m)?)?;
    let out = dir.join("out");
    assert!(run(&input, &out, 1).is_err());
    assert!(out.join("failure.json").is_file());
    assert!(!out.join("store").exists());
    assert!(verified(&out).is_err());
    assert!(run(&input, &dir.join("empty"), 0).is_err());
    Ok(())
}
