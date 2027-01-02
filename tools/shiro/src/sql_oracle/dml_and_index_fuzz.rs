// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

//! Differential SQL DML, UPSERT, RETURNING, data-modifying CTE, partial/covering
//! index, materialized-view, and transaction-rollback fuzzer.
//!
//! Runs identical randomized mutation + query workloads against:
//! - `bare`: unindexed base tables, plan cache disabled, Materialized residency/index.
//! - `indexed`: secondary, composite, partial (`WHERE`), covering (`INCLUDE`), and
//!   unique indexes + materialized view + plan cache enabled + OutOfCore/DemandPaged
//!   with periodic checkpoint/reopen.
//!
//! Any divergence in statement outcome, `RETURNING` payload, read-your-writes inside
//! transactions, rollback isolation, materialized view refresh, or `EXPLAIN` vs
//! `EXECUTE` parity is immediately surfaced as an engine bug.

use crate::{compare_rows, ResultSemantics};
use hawdb::api::{Database, DatabaseConfig};
use hawdb::{RelationalIndexMode, StorageResidencyMode, Value};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

struct TempDbDir(PathBuf);

impl TempDbDir {
    fn new(prefix: &str) -> Result<Self, String> {
        static NONCE: AtomicU64 = AtomicU64::new(0);
        let nonce = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_err(|e| e.to_string())?
            .as_nanos();
        let path = std::env::temp_dir().join(format!(
            "shiro-{prefix}-{}-{nonce}-{}",
            std::process::id(),
            NONCE.fetch_add(1, Ordering::Relaxed)
        ));
        std::fs::create_dir(&path).map_err(|e| e.to_string())?;
        Ok(Self(path))
    }

    fn path(&self) -> &Path {
        &self.0
    }
}

impl Drop for TempDbDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

struct Rng(u64);

impl Rng {
    fn new(seed: u64) -> Self {
        Self(seed ^ 0xa076_1d64_78bd_642f)
    }

    fn next_u64(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        z ^ (z >> 31)
    }

    fn range(&mut self, upper: usize) -> usize {
        (self.next_u64() as usize) % upper
    }

    fn coin(&mut self, num: usize, den: usize) -> bool {
        self.range(den) < num
    }

    fn pick<'a, T>(&mut self, items: &'a [T]) -> &'a T {
        &items[self.range(items.len())]
    }
}

fn bare_config() -> DatabaseConfig {
    DatabaseConfig {
        max_plan_cache_entries: Some(0),
        storage_residency_mode: StorageResidencyMode::Materialized,
        relational_index_mode: RelationalIndexMode::Shadow,
        automatic_checkpoint_max_age: Duration::from_secs(3600),
        ..Default::default()
    }
}

fn indexed_config(seed: u64) -> DatabaseConfig {
    let out_of_core = seed % 2 == 1;
    DatabaseConfig {
        max_plan_cache_entries: Some(64),
        storage_residency_mode: if out_of_core {
            StorageResidencyMode::OutOfCore
        } else {
            StorageResidencyMode::Materialized
        },
        relational_index_mode: if out_of_core {
            RelationalIndexMode::DemandPaged
        } else {
            RelationalIndexMode::Shadow
        },
        automatic_checkpoint_max_age: Duration::from_secs(3600),
        ..Default::default()
    }
}

fn setup_schema(db: &mut Database, with_indexes: bool) -> Result<(), String> {
    let ddl = [
        "CREATE TABLE items (
            id BIGINT PRIMARY KEY,
            bucket BIGINT,
            score BIGINT,
            code TEXT,
            amount DECIMAL(10, 2),
            ratio DOUBLE PRECISION,
            active BOOLEAN,
            tag TEXT
        )",
        "CREATE TABLE audit (
            seq BIGINT PRIMARY KEY,
            item_id BIGINT,
            note TEXT,
            delta DECIMAL(10, 2)
        )",
    ];
    for sql in ddl {
        db.query_sql(sql)
            .map_err(|e| format!("DDL failed `{sql}`: {e}"))?;
    }
    if with_indexes {
        let index_ddl = [
            "CREATE INDEX idx_items_bucket ON items (bucket)",
            "CREATE INDEX idx_items_bucket_amount ON items (bucket, amount)",
            "CREATE INDEX idx_items_covering ON items (bucket) INCLUDE (tag, amount, active, score)",
            "CREATE INDEX idx_items_active_partial ON items (amount) WHERE active = true AND amount IS NOT NULL",
            "CREATE INDEX idx_items_code_partial ON items (code) WHERE active = true AND code IS NOT NULL",
            "CREATE INDEX idx_audit_item ON audit (item_id) INCLUDE (delta, note)",
            "CREATE MATERIALIZED VIEW mv_bucket_summary AS
             SELECT bucket, COUNT(*) AS cnt, SUM(score) AS total_score
             FROM items
             WHERE active = true
             GROUP BY bucket",
        ];
        for sql in index_ddl {
            db.query_sql(sql)
                .map_err(|e| format!("index/mv DDL failed `{sql}`: {e}"))?;
        }
    }
    Ok(())
}

fn rand_opt_i64(rng: &mut Rng) -> String {
    if rng.coin(1, 6) {
        "NULL".into()
    } else {
        let vals = [-5i64, 0, 1, 2, 3, 4];
        rng.pick(&vals).to_string()
    }
}

fn rand_opt_code(rng: &mut Rng) -> String {
    if rng.coin(1, 5) {
        "NULL".into()
    } else {
        let codes = [
            "'c0'", "'c1'", "'c2'", "'c3'", "'c4'", "'c5'", "'c6'", "'c7'",
        ];
        (*rng.pick(&codes)).into()
    }
}

fn rand_opt_decimal(rng: &mut Rng) -> String {
    if rng.coin(1, 6) {
        "NULL".into()
    } else {
        let vals = [
            "-12.50", "-0.25", "0.00", "1.50", "10.00", "25.75", "100.05",
        ];
        (*rng.pick(&vals)).into()
    }
}

fn rand_opt_double(rng: &mut Rng) -> String {
    if rng.coin(1, 6) {
        "NULL".into()
    } else {
        let vals = [
            "CAST(-0.0 AS DOUBLE PRECISION)",
            "CAST(0.0 AS DOUBLE PRECISION)",
            "CAST(1.25 AS DOUBLE PRECISION)",
            "CAST(-3.5 AS DOUBLE PRECISION)",
            "CAST(42.0 AS DOUBLE PRECISION)",
        ];
        (*rng.pick(&vals)).into()
    }
}

fn rand_opt_bool(rng: &mut Rng) -> String {
    match rng.range(5) {
        0 => "NULL".into(),
        1 | 2 => "true".into(),
        _ => "false".into(),
    }
}

fn rand_opt_tag(rng: &mut Rng) -> String {
    if rng.coin(1, 5) {
        "NULL".into()
    } else {
        let tags = ["'alpha'", "'beta'", "'Alpha'", "'gamma'", "''", "'z_9'"];
        (*rng.pick(&tags)).into()
    }
}

fn rand_where_items(rng: &mut Rng) -> String {
    match rng.range(10) {
        0 => format!("id = {}", rng.range(14) + 1),
        1 => format!("bucket = {}", rng.range(5)),
        2 => format!(
            "active = true AND amount >= {}",
            rng.pick(&["-5.00", "0.00", "10.00"])
        ),
        3 => format!(
            "active = true AND amount IS NOT NULL AND amount <= {}",
            rng.pick(&["10.00", "30.00"])
        ),
        4 => format!("code = {}", rng.pick(&["'c0'", "'c1'", "'c2'", "'c3'"])),
        5 => "bucket IS NULL OR active IS NULL".into(),
        6 => format!(
            "id IN ({}, {}, {})",
            rng.range(14) + 1,
            rng.range(14) + 1,
            rng.range(14) + 1
        ),
        7 => format!("tag LIKE '{}'", rng.pick(&["a%", "%a%", "A%", "_l%"])),
        8 => format!("tag ILIKE '{}'", rng.pick(&["a%", "%ph%", "g%"])),
        _ => format!(
            "bucket >= {} AND bucket <= {}",
            rng.range(3),
            rng.range(3) + 2
        ),
    }
}

fn rand_dml_where_items(rng: &mut Rng) -> String {
    match rng.range(8) {
        0 => format!("id = {}", rng.range(14) + 1),
        1 => format!("bucket = {}", rng.range(5)),
        2 => format!(
            "active = true AND amount >= {}",
            rng.pick(&["-5.00", "0.00", "10.00"])
        ),
        3 => format!(
            "active = true AND amount IS NOT NULL AND amount <= {}",
            rng.pick(&["10.00", "30.00"])
        ),
        4 => format!("code = {}", rng.pick(&["'c0'", "'c1'", "'c2'", "'c3'"])),
        5 => "bucket IS NULL OR active IS NULL".into(),
        6 => format!(
            "id IN ({}, {}, {})",
            rng.range(14) + 1,
            rng.range(14) + 1,
            rng.range(14) + 1
        ),
        _ => format!(
            "bucket >= {} AND bucket <= {}",
            rng.range(3),
            rng.range(3) + 2
        ),
    }
}

fn gen_dml(rng: &mut Rng, seq_counter: &mut i64) -> String {
    match rng.range(9) {
        0 | 1 => {
            // Multi-row INSERT with ON CONFLICT DO UPDATE RETURNING
            let id1 = (rng.range(14) + 1) as i64;
            let id2 = (rng.range(14) + 1) as i64;
            let row1 = format!(
                "({id1}, {}, {}, {}, {}, {}, {}, {})",
                rand_opt_i64(rng),
                rand_opt_i64(rng),
                rand_opt_code(rng),
                rand_opt_decimal(rng),
                rand_opt_double(rng),
                rand_opt_bool(rng),
                rand_opt_tag(rng)
            );
            let row2 = format!(
                "({id2}, {}, {}, {}, {}, {}, {}, {})",
                rand_opt_i64(rng),
                rand_opt_i64(rng),
                rand_opt_code(rng),
                rand_opt_decimal(rng),
                rand_opt_double(rng),
                rand_opt_bool(rng),
                rand_opt_tag(rng)
            );
            if id1 != id2 && rng.coin(1, 2) {
                format!(
                    "INSERT INTO items (id, bucket, score, code, amount, ratio, active, tag) \
                     VALUES {row1}, {row2} \
                     ON CONFLICT (id) DO UPDATE SET bucket = EXCLUDED.bucket, score = EXCLUDED.score, \
                     code = EXCLUDED.code, amount = EXCLUDED.amount, active = EXCLUDED.active, tag = EXCLUDED.tag \
                     RETURNING id, bucket, score, code, amount, active, tag"
                )
            } else {
                format!(
                    "INSERT INTO items (id, bucket, score, code, amount, ratio, active, tag) \
                     VALUES {row1} \
                     ON CONFLICT (id) DO UPDATE SET bucket = EXCLUDED.bucket, score = EXCLUDED.score, \
                     code = EXCLUDED.code, amount = EXCLUDED.amount, active = EXCLUDED.active, tag = EXCLUDED.tag \
                     RETURNING id, bucket, score, code, amount, active, tag"
                )
            }
        }
        2 => {
            // INSERT ON CONFLICT DO NOTHING RETURNING
            let id = (rng.range(14) + 1) as i64;
            format!(
                "INSERT INTO items (id, bucket, score, code, amount, ratio, active, tag) \
                 VALUES ({id}, {}, {}, {}, {}, {}, {}, {}) \
                 ON CONFLICT (id) DO NOTHING RETURNING id, bucket, score, code, active",
                rand_opt_i64(rng),
                rand_opt_i64(rng),
                rand_opt_code(rng),
                rand_opt_decimal(rng),
                rand_opt_double(rng),
                rand_opt_bool(rng),
                rand_opt_tag(rng)
            )
        }
        3 | 4 => {
            // UPDATE ... RETURNING
            let pred = rand_dml_where_items(rng);
            match rng.range(3) {
                0 => format!(
                    "UPDATE items SET amount = {}, active = {}, tag = {} WHERE {pred} RETURNING id, bucket, amount, active, tag",
                    rand_opt_decimal(rng),
                    rand_opt_bool(rng),
                    rand_opt_tag(rng)
                ),
                1 => format!(
                    "UPDATE items SET bucket = {}, code = {} WHERE {pred} RETURNING id, bucket, code, active",
                    rand_opt_i64(rng),
                    rand_opt_code(rng)
                ),
                _ => format!(
                    "UPDATE items SET amount = amount + 1.25 WHERE {pred} AND amount IS NOT NULL RETURNING id, amount"
                ),
            }
        }
        5 => {
            // DELETE ... RETURNING
            let pred = rand_dml_where_items(rng);
            format!("DELETE FROM items WHERE {pred} RETURNING id, bucket, code, amount, active")
        }
        6 => {
            // Audit insert
            *seq_counter += 1;
            let seq = *seq_counter;
            let item_id = (rng.range(14) + 1) as i64;
            format!(
                "INSERT INTO audit (seq, item_id, note, delta) VALUES ({seq}, {item_id}, {}, {}) RETURNING seq, item_id, delta",
                rand_opt_tag(rng),
                rand_opt_decimal(rng)
            )
        }
        7 => {
            // Data-modifying CTE: UPDATE RETURNING joined / unioned with audit!
            let pred = rand_dml_where_items(rng);
            let new_active = rand_opt_bool(rng);
            format!(
                "WITH changed AS (UPDATE items SET active = {new_active} WHERE {pred} RETURNING id, bucket, amount) \
                 SELECT c.id AS id, c.bucket AS bucket, c.amount AS amount FROM changed AS c \
                 UNION ALL \
                 SELECT a.item_id AS id, 0 AS bucket, a.delta AS amount FROM audit AS a WHERE a.delta IS NOT NULL"
            )
        }
        _ => {
            // Data-modifying CTE: DELETE RETURNING + aggregate / SELECT
            let id = (rng.range(14) + 1) as i64;
            format!(
                "WITH removed AS (DELETE FROM items WHERE id = {id} RETURNING id, bucket, amount) \
                 SELECT id, bucket, amount FROM removed"
            )
        }
    }
}

fn dml_error_identity(err: &hawdb::HawDBError) -> (&'static str, &'static str) {
    (crate::error_class(err), err.code())
}

fn is_expected_dml_refusal(err: &hawdb::HawDBError) -> bool {
    matches!(err, hawdb::HawDBError::Constraint { .. })
}

fn compare_mandatory_probe(
    label: &str,
    sql: &str,
    bare: Result<Vec<hawdb::executor::Row>, hawdb::HawDBError>,
    indexed: Result<Vec<hawdb::executor::Row>, hawdb::HawDBError>,
    semantics: ResultSemantics,
) -> Result<(), String> {
    match (bare, indexed) {
        (Ok(b_rows), Ok(i_rows)) => {
            if let Err(diff) = compare_rows(&b_rows, &i_rows, semantics) {
                return Err(format!(
                    "{label}: row mismatch for `{sql}`:\nbare={b_rows:?}\nindexed={i_rows:?}\ndiff={diff}"
                ));
            }
            Ok(())
        }
        (Err(b_err), Err(i_err)) => {
            let (b_class, b_code) = dml_error_identity(&b_err);
            let (i_class, i_code) = dml_error_identity(&i_err);
            Err(format!(
                "{label}: mandatory probe failed on both sides for `{sql}`: \
                 bare={b_class}/{b_code} ({b_err}) vs indexed={i_class}/{i_code} ({i_err})"
            ))
        }
        (Ok(b_rows), Err(i_err)) => {
            let (i_class, i_code) = dml_error_identity(&i_err);
            Err(format!(
                "{label}: mandatory probe bare succeeded ({} rows) but indexed failed ({i_class}/{i_code}) for `{sql}`: {i_err}",
                b_rows.len()
            ))
        }
        (Err(b_err), Ok(i_rows)) => {
            let (b_class, b_code) = dml_error_identity(&b_err);
            Err(format!(
                "{label}: mandatory probe bare failed ({b_class}/{b_code}: {b_err}) but indexed succeeded ({} rows) for `{sql}`",
                i_rows.len()
            ))
        }
    }
}

/// Compares bare vs indexed DML outcomes. Returns `Ok(true)` when both succeeded
/// with matching rows, `Ok(false)` only when both returned the exact same typed
/// expected refusal class/code, and `Err` on any mismatch or unexpected failure.
fn compare_dml_outcomes(
    label: &str,
    sql: &str,
    bare: Result<Vec<hawdb::executor::Row>, hawdb::HawDBError>,
    indexed: Result<Vec<hawdb::executor::Row>, hawdb::HawDBError>,
    semantics: ResultSemantics,
) -> Result<bool, String> {
    match (bare, indexed) {
        (Ok(b_rows), Ok(i_rows)) => {
            if let Err(diff) = compare_rows(&b_rows, &i_rows, semantics) {
                return Err(format!(
                    "{label}: row mismatch for `{sql}`:\nbare={b_rows:?}\nindexed={i_rows:?}\ndiff={diff}"
                ));
            }
            Ok(true)
        }
        (Err(b_err), Err(i_err)) => {
            let (b_class, b_code) = dml_error_identity(&b_err);
            let (i_class, i_code) = dml_error_identity(&i_err);
            if (b_class, b_code) != (i_class, i_code) {
                return Err(format!(
                    "{label}: error class mismatch for `{sql}`: \
                     bare={b_class}/{b_code} ({b_err}) vs indexed={i_class}/{i_code} ({i_err})"
                ));
            }
            if !is_expected_dml_refusal(&b_err) || !is_expected_dml_refusal(&i_err) {
                return Err(format!(
                    "{label}: unexpected error on both sides for `{sql}`: \
                     bare={b_class}/{b_code} ({b_err}) vs indexed={i_class}/{i_code} ({i_err})"
                ));
            }
            Ok(false)
        }
        (Ok(b_rows), Err(i_err)) => {
            let (i_class, i_code) = dml_error_identity(&i_err);
            Err(format!(
                "{label}: bare succeeded ({} rows) but indexed failed ({i_class}/{i_code}) for `{sql}`: {i_err}",
                b_rows.len()
            ))
        }
        (Err(b_err), Ok(i_rows)) => {
            let (b_class, b_code) = dml_error_identity(&b_err);
            Err(format!(
                "{label}: bare failed ({b_class}/{b_code}: {b_err}) but indexed succeeded ({} rows) for `{sql}`",
                i_rows.len()
            ))
        }
    }
}

fn compare_commit_outcomes<T>(
    label: &str,
    bare: Result<T, hawdb::HawDBError>,
    indexed: Result<T, hawdb::HawDBError>,
) -> Result<(), String> {
    match (bare, indexed) {
        (Ok(_), Ok(_)) => Ok(()),
        (Err(b_err), Err(i_err)) => {
            let (b_class, b_code) = dml_error_identity(&b_err);
            let (i_class, i_code) = dml_error_identity(&i_err);
            if (b_class, b_code) != (i_class, i_code) {
                return Err(format!(
                    "{label}: commit error class mismatch: \
                     bare={b_class}/{b_code} ({b_err}) vs indexed={i_class}/{i_code} ({i_err})"
                ));
            }
            if !is_expected_dml_refusal(&b_err) || !is_expected_dml_refusal(&i_err) {
                return Err(format!(
                    "{label}: unexpected commit error on both sides: \
                     bare={b_class}/{b_code} ({b_err}) vs indexed={i_class}/{i_code} ({i_err})"
                ));
            }
            Ok(())
        }
        (Ok(_), Err(i_err)) => {
            let (i_class, i_code) = dml_error_identity(&i_err);
            Err(format!(
                "{label}: bare commit ok, indexed commit err ({i_class}/{i_code}): {i_err}"
            ))
        }
        (Err(b_err), Ok(_)) => {
            let (b_class, b_code) = dml_error_identity(&b_err);
            Err(format!(
                "{label}: bare commit err ({b_class}/{b_code}: {b_err}), indexed commit ok"
            ))
        }
    }
}

fn verify_read_probes(
    seed: u64,
    step: usize,
    rng: &mut Rng,
    bare: &mut Database,
    indexed: &mut Database,
) -> Result<(), String> {
    let probes: Vec<(String, ResultSemantics)> = vec![
        (
            "SELECT id, bucket, code, amount, ratio, active, tag FROM items ORDER BY id".into(),
            ResultSemantics::Ordered,
        ),
        (
            "SELECT id, bucket, amount, tag FROM items WHERE active = true AND amount IS NOT NULL ORDER BY amount ASC, id ASC".into(),
            ResultSemantics::Ordered,
        ),
        (
            "SELECT id, bucket, tag, amount FROM items WHERE bucket = 1 ORDER BY id".into(),
            ResultSemantics::Ordered,
        ),
        (
            format!(
                "SELECT id, bucket, code, amount, active, tag FROM items WHERE {}",
                rand_where_items(rng)
            ),
            ResultSemantics::Bag,
        ),
        (
            "SELECT bucket, COUNT(*) AS cnt, SUM(amount) AS total_amount FROM items WHERE active = true GROUP BY bucket".into(),
            ResultSemantics::Bag,
        ),
        (
            "SELECT bucket, COUNT(*) FILTER (WHERE active = true) AS act_cnt, SUM(amount) FILTER (WHERE amount > 0.00) AS pos_sum FROM items GROUP BY bucket HAVING COUNT(*) >= 1".into(),
            ResultSemantics::Bag,
        ),
        (
            "SELECT id, bucket, amount FROM items WHERE active = true \
             UNION ALL \
             SELECT item_id AS id, 0 AS bucket, delta AS amount FROM audit \
             ORDER BY id ASC, bucket ASC NULLS FIRST, amount ASC NULLS LAST LIMIT 10".into(),
            ResultSemantics::Ordered,
        ),
        (
            "SELECT i.id, i.bucket, i.amount, a.delta FROM items AS i LEFT JOIN audit AS a ON a.item_id = i.id WHERE i.active = true OR a.delta IS NOT NULL".into(),
            ResultSemantics::Bag,
        ),
        (
            "SELECT id, bucket, amount FROM items WHERE bucket IN (1, 2, NULL) ORDER BY id".into(),
            ResultSemantics::Ordered,
        ),
        (
            "SELECT id, bucket, amount FROM items WHERE bucket NOT IN (1, NULL) ORDER BY id".into(),
            ResultSemantics::Ordered,
        ),
        (
            "SELECT id, bucket, amount FROM items WHERE bucket = NULL OR amount >= NULL".into(),
            ResultSemantics::Bag,
        ),
        (
            "SELECT id, bucket, amount FROM items WHERE amount IN (10.00, 0.0, NULL) ORDER BY id".into(),
            ResultSemantics::Ordered,
        ),
        (
            "SELECT id, ratio FROM items WHERE ratio = CAST(-0.0 AS DOUBLE PRECISION) ORDER BY id".into(),
            ResultSemantics::Ordered,
        ),
        (
            "SELECT id, bucket FROM items WHERE id IN (1, 2, 1, 2, NULL) ORDER BY id".into(),
            ResultSemantics::Ordered,
        ),
    ];

    for (sql, semantics) in &probes {
        let b_res = bare.query_sql(sql).map(|o| o.rows.into_rows());
        let i_res = indexed.query_sql(sql).map(|o| o.rows.into_rows());
        compare_mandatory_probe(
            &format!("seed={seed} step={step} probe"),
            sql,
            b_res,
            i_res,
            *semantics,
        )?;
        // Also verify EXPLAIN succeeds whenever EXECUTE succeeds.
        // Skip EXPLAIN on predicates with CAST(...) until #2345 (infinite mutual
        // recursion in explain_expression/explain_predicate) is fixed; see the
        // dedicated ignored reproducer test below.
        if !sql.contains("CAST(") {
            let explain_sql = format!("EXPLAIN {sql}");
            let b_exp = bare.query_sql(&explain_sql);
            let i_exp = indexed.query_sql(&explain_sql);
            if b_exp.is_err() || i_exp.is_err() {
                return Err(format!(
                    "seed={seed} step={step} EXPLAIN failed for `{sql}`: bare={:?}, indexed={:?}",
                    b_exp.err(),
                    i_exp.err()
                ));
            }
        }
    }

    // Verify incrementally maintained MATERIALIZED VIEW matches live query!
    let mv_rows = indexed
        .query_sql("SELECT bucket, cnt, total_score FROM mv_bucket_summary")
        .map_err(|e| format!("seed={seed} step={step}: query mv failed: {e}"))?
        .rows
        .into_rows();
    let live_rows = bare
        .query_sql(
            "SELECT bucket, COUNT(*) AS cnt, SUM(score) AS total_score \
             FROM items WHERE active = true GROUP BY bucket",
        )
        .map_err(|e| format!("seed={seed} step={step}: live mv query failed: {e}"))?
        .rows
        .into_rows();
    compare_rows(&live_rows, &mv_rows, ResultSemantics::Bag).map_err(|diff| {
        format!(
            "seed={seed} step={step}: MATERIALIZED VIEW drift:\nlive={live_rows:?}\nmv={mv_rows:?}\ndiff={diff}"
        )
    })?;

    Ok(())
}

pub(crate) fn run_dml_and_index_fuzz_seed(seed: u64, steps: usize) -> Result<usize, String> {
    let mut rng = Rng::new(seed);
    let bare_dir = TempDbDir::new("dml-bare")?;
    let idx_dir = TempDbDir::new("dml-idx")?;
    let mut bare = Database::open_with_config(bare_dir.path(), bare_config())
        .map_err(|e| format!("open bare: {e}"))?;
    let mut indexed = Database::open_with_config(idx_dir.path(), indexed_config(seed))
        .map_err(|e| format!("open indexed: {e}"))?;
    setup_schema(&mut bare, false)?;
    setup_schema(&mut indexed, true)?;

    let mut seq_counter = 0i64;
    let mut executed = 0usize;

    for step in 0..steps {
        if rng.coin(1, 4) {
            // Explicit multi-statement transaction (50% commit, 50% rollback)
            let commit = rng.coin(1, 2);
            let mut b_tx = bare
                .begin_transaction()
                .map_err(|e| format!("seed={seed} step={step} bare begin: {e}"))?;
            let mut i_tx = indexed
                .begin_transaction()
                .map_err(|e| format!("seed={seed} step={step} idx begin: {e}"))?;
            let tx_ops = 2 + rng.range(3);
            let mut both_ok = true;
            for op in 0..tx_ops {
                let sql = gen_dml(&mut rng, &mut seq_counter);
                let b_res = b_tx.query_sql(&sql).map(|o| o.rows.into_rows());
                let i_res = i_tx.query_sql(&sql).map(|o| o.rows.into_rows());
                let succeeded = compare_dml_outcomes(
                    &format!("seed={seed} step={step} tx_op={op} commit={commit}"),
                    &sql,
                    b_res,
                    i_res,
                    ResultSemantics::Bag,
                )?;
                if !succeeded {
                    both_ok = false;
                    break;
                }
                executed += 1;
                // Read-your-writes inside transaction!
                let ryw_sql =
                    "SELECT id, bucket, amount, active FROM items WHERE active = true ORDER BY id";
                let b_ryw = b_tx.query_sql(ryw_sql).map(|o| o.rows.into_rows());
                let i_ryw = i_tx.query_sql(ryw_sql).map(|o| o.rows.into_rows());
                compare_mandatory_probe(
                    &format!("seed={seed} step={step} tx_op={op} ryw"),
                    ryw_sql,
                    b_ryw,
                    i_ryw,
                    ResultSemantics::Ordered,
                )?;
            }
            if commit && both_ok {
                compare_commit_outcomes(
                    &format!("seed={seed} step={step} commit"),
                    b_tx.commit(),
                    i_tx.commit(),
                )?;
            } else {
                b_tx.rollback();
                i_tx.rollback();
            }
        } else {
            let sql = gen_dml(&mut rng, &mut seq_counter);
            let b_res = bare.query_sql(&sql).map(|o| o.rows.into_rows());
            let i_res = indexed.query_sql(&sql).map(|o| o.rows.into_rows());
            if compare_dml_outcomes(
                &format!("seed={seed} step={step} autocommit"),
                &sql,
                b_res,
                i_res,
                ResultSemantics::Bag,
            )? {
                executed += 1;
            }
        }

        // Periodic checkpoint + reopen of indexed DB to test OutOfCore/DemandPaged durability!
        if step > 0 && step % 20 == 0 {
            indexed
                .checkpoint()
                .map_err(|e| format!("seed={seed} step={step}: checkpoint failed: {e}"))?;
            drop(indexed);
            indexed = Database::open_with_config(idx_dir.path(), indexed_config(seed))
                .map_err(|e| format!("seed={seed} step={step}: reopen indexed failed: {e}"))?;
        }

        if step % 5 == 4 || step + 1 == steps {
            verify_read_probes(seed, step, &mut rng, &mut bare, &mut indexed)?;
        }
    }

    // Verify parameterized UPSERT + plan cache reuse doesn't stale-bind types!
    let param_sql = "INSERT INTO items (id, bucket, code, amount, ratio, active, tag) \
                     VALUES ($1, $2, $3, $4, $5, $6, $7) \
                     ON CONFLICT (id) DO UPDATE SET bucket = EXCLUDED.bucket, amount = EXCLUDED.amount \
                     RETURNING id, bucket, amount";
    let params = vec![
        Value::Int(99),
        Value::Int(2),
        Value::String("param_c".into()),
        Value::Null,
        Value::Float(1.5),
        Value::Bool(true),
        Value::String("p".into()),
    ];
    let b_p = bare
        .query_sql_with_params(param_sql, &params)
        .map(|o| o.rows.into_rows());
    let i_p = indexed
        .query_sql_with_params(param_sql, &params)
        .map(|o| o.rows.into_rows());
    compare_mandatory_probe(
        &format!("seed={seed} step={steps} param_upsert"),
        param_sql,
        b_p,
        i_p,
        ResultSemantics::Bag,
    )?;

    Ok(executed)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn dml_oracle_rejects_mismatched_and_unexpected_errors_and_failed_probes() {
        let sql = "INSERT INTO items (id) VALUES (1) RETURNING id";
        let constraint = || hawdb::HawDBError::Constraint {
            surface: hawdb::RelationalErrorSurface::Execution,
            message: "duplicate key".into(),
        };
        let storage_err = || hawdb::HawDBError::StorageIntegrity("corrupt page".into());
        let semantic_err = || hawdb::HawDBError::Semantic("unknown column".into());

        // 1. Different error classes must fail and retain seed, step, SQL, and classes.
        let mismatch = compare_dml_outcomes(
            "seed=42 step=7 autocommit",
            sql,
            Err(constraint()),
            Err(storage_err()),
            ResultSemantics::Bag,
        )
        .expect_err("different error classes must not pass");
        assert!(mismatch.contains("seed=42"), "{mismatch}");
        assert!(mismatch.contains("step=7"), "{mismatch}");
        assert!(mismatch.contains(sql), "{mismatch}");
        assert!(mismatch.contains("error class mismatch"), "{mismatch}");

        // 2. Identical unexpected errors (e.g. storage integrity / semantic) must fail closed.
        let unexpected = compare_dml_outcomes(
            "seed=42 step=8 autocommit",
            sql,
            Err(storage_err()),
            Err(storage_err()),
            ResultSemantics::Bag,
        )
        .expect_err("unexpected storage error on both sides must fail");
        assert!(unexpected.contains("seed=42"), "{unexpected}");
        assert!(unexpected.contains("step=8"), "{unexpected}");
        assert!(unexpected.contains(sql), "{unexpected}");
        assert!(unexpected.contains("unexpected error"), "{unexpected}");

        // 3. Matching expected constraint refusals agree without incrementing executed count.
        let expected_refusal = compare_dml_outcomes(
            "seed=42 step=9 autocommit",
            sql,
            Err(constraint()),
            Err(constraint()),
            ResultSemantics::Bag,
        )
        .expect("matching expected constraint refusals should agree");
        assert!(!expected_refusal);

        // 4. Mandatory read probes must fail even when both sides return the same error.
        let probe_sql = "SELECT id FROM items ORDER BY id";
        let failed_probe = compare_mandatory_probe(
            "seed=42 step=10 probe",
            probe_sql,
            Err(semantic_err()),
            Err(semantic_err()),
            ResultSemantics::Ordered,
        )
        .expect_err("mandatory probe failing on both sides must fail");
        assert!(failed_probe.contains("seed=42"), "{failed_probe}");
        assert!(failed_probe.contains("step=10"), "{failed_probe}");
        assert!(failed_probe.contains(probe_sql), "{failed_probe}");

        // 5. Commit comparison rejects different error classes and preserves seed/step.
        let commit_mismatch = compare_commit_outcomes::<()>(
            "seed=42 step=11 commit",
            Err(constraint()),
            Err(storage_err()),
        )
        .expect_err("mismatched commit errors must fail");
        assert!(commit_mismatch.contains("seed=42"), "{commit_mismatch}");
        assert!(commit_mismatch.contains("step=11"), "{commit_mismatch}");
        assert!(
            commit_mismatch.contains("commit error class mismatch"),
            "{commit_mismatch}"
        );
    }

    #[test]
    fn dml_upsert_partial_covering_index_and_mv_fuzzer_matches_bare_oracle() {
        let mut total_ops = 0usize;
        for seed in 1..=3 {
            let ops = run_dml_and_index_fuzz_seed(seed, 35)
                .unwrap_or_else(|err| panic!("DML/index fuzzer found bug on seed {seed}: {err}"));
            total_ops += ops;
        }
        eprintln!("dml_and_index_fuzz stats: total_dml_ops={total_ops}");
        assert!(total_ops >= 100);
    }

    #[test]
    #[ignore = "reproduces #2345 (EXPLAIN infinite mutual recursion on CAST WHERE predicate); un-ignore when #2345 lands"]
    fn explain_cast_predicate_terminates_reproducer_2345() {
        let mut db = Database::new();
        db.query_sql("CREATE TABLE items (id BIGINT PRIMARY KEY, ratio DOUBLE PRECISION)")
            .expect("create table");
        db.query_sql(
            "EXPLAIN SELECT id, ratio FROM items WHERE ratio = CAST(-0.0 AS DOUBLE PRECISION)",
        )
        .expect("EXPLAIN with CAST predicate must terminate and succeed");
    }
}
