// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 Nowledge
//! Local synthetic investigation; not a shipped example or performance claim.
use hawdb::{Database, DatabaseConfig, Value};
use std::{collections::BTreeMap, time::Instant};

fn main() -> Result<(), Box<dyn std::error::Error>> {
    const ROWS: usize = 100_026;
    const CREATED: i64 = 1_780_358_400_000_000_000;
    let mut db = Database::new_with_config(DatabaseConfig {
        max_read_result_rows: Some(100_025),
        max_read_result_payload_bytes: Some(64 * 1024 * 1024),
        ..Default::default()
    });
    for start in (0..ROWS).step_by(1024) {
        let rows = (start..(start + 1024).min(ROWS))
            .map(|id| {
                Value::Map(BTreeMap::from([
                    ("id".into(), Value::String(format!("m-{id:06}"))),
                    ("created".into(), Value::Int(CREATED)),
                    ("crystal".into(), Value::Bool(id % 3 == 0)),
                ]))
            })
            .collect();
        db.query_with_params(
            "UNWIND $rows AS r CREATE (:Memory {id:r.id,created_at:r.created,is_crystal:r.crystal})",
            &BTreeMap::from([("rows".into(), Value::List(rows))]),
        )?;
    }
    db.query("CREATE RANGE INDEX ON :Memory(id)")?;
    let mut read = db.begin_read_transaction()?;
    let raw = read.query_with_params(
        "MATCH (m:Memory) WHERE m.created_at >= $cutoff RETURN m.created_at AS created_at",
        &BTreeMap::from([("cutoff".into(), Value::Int(CREATED))]),
    );
    assert!(
        matches!(&raw, Err(hawdb::HawDBError::ReadBudgetExceeded(error)) if error.resource == hawdb::ReadBudgetResource::Rows),
        "the unpaged result must exceed the configured row ceiling: {raw:?}"
    );
    println!("raw_read_refusal={}", raw.unwrap_err());
    let query = "MATCH (m:Memory) WHERE m.id > $after AND m.created_at >= $cutoff \
        RETURN m.id AS id,m.created_at AS created_at,m.is_crystal AS crystal \
        ORDER BY m.id LIMIT $page_size";
    let mut parameters = BTreeMap::from([
        ("cutoff".into(), Value::Int(CREATED)),
        ("after".into(), Value::String(String::new())),
        ("page_size".into(), Value::Int(1024)),
    ]);
    let explanation = read.explain_query_with_params(query, &parameters)?;
    println!("trace={:?}", explanation.trace.decisions);
    let plan = explanation.physical_plan.explain(0);
    println!("plan={plan}");
    assert!(plan.contains("IndexNodeRangeSeek"));
    assert!(!plan.contains("SortExec") && !plan.contains("TopNExec"));
    let started = Instant::now();
    let context = hawdb::RuntimeTaskContext::default().with_work_limit(1_000_000);
    let (mut total, mut crystals, mut pages) = (0, 0, 0);
    loop {
        let page = read.query_with_params_context(query, &parameters, &context)?;
        if page.rows.is_empty() {
            break;
        }
        assert!(page.rows.len() <= 1024);
        for row in &page.rows {
            assert_eq!(row["created_at"], Value::Int(CREATED));
            total += 1;
            crystals += usize::from(row["crystal"] == Value::Bool(true));
        }
        let last = page.rows.last().expect("nonempty page")["id"].clone();
        assert_ne!(parameters["after"], last);
        parameters.insert("after".into(), last);
        pages += 1;
        assert!(total <= ROWS);
    }
    assert_eq!(total, ROWS);
    assert_eq!(crystals, ROWS.div_ceil(3));
    println!("whole_traversal_work_units={}", context.work_units());
    println!("complete_rows={total} crystals={crystals} pages={pages} elapsed={:?}; synthetic run under build load, not a throughput qualification", started.elapsed());
    Ok(())
}
