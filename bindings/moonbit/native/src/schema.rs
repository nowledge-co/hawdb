// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

//! Versioned system schema migration registry bindings for the MoonBit native
//! adapter (`SchemaMigration`, `SchemaMigrationRegistry`,
//! `schema_migration_status`, `apply_schema_migration_registries`).

use std::panic::{catch_unwind, AssertUnwindSafe};

use hawdb::{
    engine_system_schema_expected_version, SchemaMigration, SchemaMigrationRegistry,
    SchemaMigrationReport, SchemaMigrationStatus,
};
use serde_json::{json, Value as Json};

use crate::maintenance::{ensure_no_transaction, finish_tagged, tagged_err};
use crate::{engine_error, fail, input, save_error, take_database_for_call, Failure, Handle};

fn parse_u64_field(value: &Json, field: &str) -> Result<u64, Failure> {
    match value {
        Json::Number(n) => n
            .as_u64()
            .ok_or_else(|| fail("invalid_argument", format!("hawdb: invalid u64 {field}"))),
        Json::String(s) => s.parse::<u64>().map_err(|_| {
            fail(
                "invalid_argument",
                format!("hawdb: invalid u64 {field}: {s}"),
            )
        }),
        _ => Err(fail(
            "invalid_argument",
            format!("hawdb: {field} must be an unsigned integer"),
        )),
    }
}

fn parse_string_array(
    obj: &serde_json::Map<String, Json>,
    field: &str,
    required: bool,
) -> Result<Vec<String>, Failure> {
    let Some(raw) = obj.get(field) else {
        if required {
            return Err(fail(
                "invalid_argument",
                format!("hawdb: missing {field} array"),
            ));
        }
        return Ok(Vec::new());
    };
    let arr = raw.as_array().ok_or_else(|| {
        fail(
            "invalid_argument",
            format!("hawdb: {field} must be an array of strings"),
        )
    })?;
    let mut out = Vec::with_capacity(arr.len());
    for item in arr {
        let s = item.as_str().ok_or_else(|| {
            fail(
                "invalid_argument",
                format!("hawdb: {field} entries must be strings"),
            )
        })?;
        out.push(s.to_owned());
    }
    Ok(out)
}

fn decode_migration(raw: &Json) -> Result<SchemaMigration, Failure> {
    let obj = raw.as_object().ok_or_else(|| {
        fail(
            "invalid_argument",
            "hawdb: migration entry must be an object",
        )
    })?;
    let version = parse_u64_field(
        obj.get("version")
            .ok_or_else(|| fail("invalid_argument", "hawdb: migration missing version"))?,
        "version",
    )?;
    let name = obj
        .get("name")
        .and_then(Json::as_str)
        .ok_or_else(|| fail("invalid_argument", "hawdb: migration missing string name"))?;
    let statements = parse_string_array(obj, "statements", true)?;
    let cypher_statements = parse_string_array(obj, "cypher_statements", false)?;
    let migration = SchemaMigration::new(version, name, statements);
    if cypher_statements.is_empty() {
        Ok(migration)
    } else {
        Ok(migration.with_cypher(cypher_statements))
    }
}

pub(crate) fn decode_registries(raw: &str) -> Result<Vec<SchemaMigrationRegistry>, Failure> {
    let parsed: Json = serde_json::from_str(raw).map_err(|e| {
        fail(
            "invalid_argument",
            format!("hawdb: malformed registry JSON: {e}"),
        )
    })?;
    let list = parsed.as_array().ok_or_else(|| {
        fail(
            "invalid_argument",
            "hawdb: schema migration registries payload must be a JSON array",
        )
    })?;
    let mut out = Vec::with_capacity(list.len());
    for item in list {
        let obj = item.as_object().ok_or_else(|| {
            fail(
                "invalid_argument",
                "hawdb: registry entry must be an object",
            )
        })?;
        let owner = obj
            .get("owner")
            .and_then(Json::as_str)
            .ok_or_else(|| fail("invalid_argument", "hawdb: registry missing string owner"))?;
        let migrations_raw = obj
            .get("migrations")
            .and_then(Json::as_array)
            .ok_or_else(|| {
                fail(
                    "invalid_argument",
                    "hawdb: registry missing migrations array",
                )
            })?;
        let mut migrations = Vec::with_capacity(migrations_raw.len());
        for m in migrations_raw {
            migrations.push(decode_migration(m)?);
        }
        out.push(SchemaMigrationRegistry::new(owner, migrations));
    }
    Ok(out)
}

fn status_json(status: &SchemaMigrationStatus) -> Json {
    json!({
        "owner": status.owner,
        "installed_version": status.installed_version,
        "expected_version": status.expected_version,
        "pending": status.pending,
    })
}

fn report_json(report: &SchemaMigrationReport) -> Json {
    json!({
        "owner": report.owner,
        "previous_version": report.previous_version,
        "current_version": report.current_version,
        "applied_versions": report.applied_versions,
        "commit_epoch_before": report.commit_epoch_before,
        "commit_epoch_after": report.commit_epoch_after,
    })
}

#[unsafe(no_mangle)]
pub extern "C" fn moonbit_hawdb_engine_schema_expected_version() -> u64 {
    engine_system_schema_expected_version()
}

/// # Safety
///
/// `handle` must be null or a live database handle from this adapter, and
/// `req_ptr` must be readable for `req_len` bytes.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn moonbit_hawdb_schema_migration_status(
    handle: *mut Handle,
    req_ptr: *const u8,
    req_len: i32,
) -> *mut u8 {
    let Some(db) = take_database_for_call(handle) else {
        return tagged_err(fail("closed", "database is closed"));
    };
    let result = catch_unwind(AssertUnwindSafe(|| {
        let raw = unsafe { input(req_ptr, req_len, "registries") }?;
        let registries = decode_registries(raw)?;
        db.with_engine(|engine| {
            ensure_no_transaction(&engine.db, "schema_migration_status")?;
            let statuses = engine
                .db
                .database_mut()
                .schema_migration_status(&registries)
                .map_err(|e| engine_error(&e))?;
            let encoded: Vec<Json> = statuses.iter().map(status_json).collect();
            serde_json::to_vec(&encoded).map_err(|e| fail("execution", e.to_string()))
        })
    }));
    if let Ok(Err(ref err)) = result {
        save_error(handle, err.clone());
    }
    finish_tagged(result, "schema_migration_status")
}

/// # Safety
///
/// `handle` must be null or a live database handle from this adapter, and
/// `req_ptr` must be readable for `req_len` bytes.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn moonbit_hawdb_apply_schema_migration_registries(
    handle: *mut Handle,
    req_ptr: *const u8,
    req_len: i32,
) -> *mut u8 {
    let Some(db) = take_database_for_call(handle) else {
        return tagged_err(fail("closed", "database is closed"));
    };
    let result = catch_unwind(AssertUnwindSafe(|| {
        let raw = unsafe { input(req_ptr, req_len, "registries") }?;
        let registries = decode_registries(raw)?;
        db.with_engine(|engine| {
            ensure_no_transaction(&engine.db, "apply_schema_migration_registries")?;
            let reports = engine
                .db
                .database_mut()
                .apply_schema_migration_registries(&registries)
                .map_err(|e| engine_error(&e))?;
            let encoded: Vec<Json> = reports.iter().map(report_json).collect();
            serde_json::to_vec(&encoded).map_err(|e| fail("execution", e.to_string()))
        })
    }));
    if let Ok(Err(ref err)) = result {
        save_error(handle, err.clone());
    }
    finish_tagged(result, "apply_schema_migration_registries")
}

#[cfg(test)]
mod tests {
    use super::*;
    use hawdb::Database;

    #[test]
    fn decode_and_apply_registries_v1_to_v2_with_cypher_index() {
        let v1_json = json!([{
            "owner": "app.notes",
            "migrations": [{
                "version": "1",
                "name": "create_notes",
                "statements": ["CREATE TABLE notes (id BIGINT PRIMARY KEY, body TEXT)"],
                "cypher_statements": ["CREATE INDEX ON :Note(id)"]
            }]
        }])
        .to_string();
        let v1 = decode_registries(&v1_json).expect("decode v1");
        assert_eq!(v1.len(), 1);
        assert_eq!(v1[0].owner(), "app.notes");
        assert_eq!(v1[0].current_version(), 1);

        let mut db = Database::new();
        let status_before = db.schema_migration_status(&v1).expect("status before");
        let app_before = status_before
            .iter()
            .find(|s| s.owner == "app.notes")
            .expect("app.notes status");
        assert_eq!(app_before.installed_version, 0);
        assert_eq!(app_before.expected_version, 1);
        assert!(app_before.pending);

        let reports = db.apply_schema_migration_registries(&v1).expect("apply v1");
        assert_eq!(reports.len(), 1);
        assert_eq!(reports[0].previous_version, 0);
        assert_eq!(reports[0].current_version, 1);
        assert_eq!(reports[0].applied_versions, vec![1]);

        let v2_json = json!([{
            "owner": "app.notes",
            "migrations": [
                {
                    "version": "1",
                    "name": "create_notes",
                    "statements": ["CREATE TABLE notes (id BIGINT PRIMARY KEY, body TEXT)"],
                    "cypher_statements": ["CREATE INDEX ON :Note(id)"]
                },
                {
                    "version": "2",
                    "name": "add_title",
                    "statements": ["ALTER TABLE notes ADD COLUMN title TEXT DEFAULT ''"]
                }
            ]
        }])
        .to_string();
        let v2 = decode_registries(&v2_json).expect("decode v2");
        let reports_v2 = db.apply_schema_migration_registries(&v2).expect("apply v2");
        assert_eq!(reports_v2[0].previous_version, 1);
        assert_eq!(reports_v2[0].current_version, 2);
        assert_eq!(reports_v2[0].applied_versions, vec![2]);

        // Re-applying v2 is an idempotent no-op.
        let reports_noop = db
            .apply_schema_migration_registries(&v2)
            .expect("idempotent v2");
        assert!(reports_noop[0].applied_versions.is_empty());
        assert_eq!(reports_noop[0].current_version, 2);

        // Drifted v1 checksum must fail closed.
        let drifted_json = json!([{
            "owner": "app.notes",
            "migrations": [{
                "version": "1",
                "name": "create_notes",
                "statements": ["CREATE TABLE notes (id BIGINT PRIMARY KEY, body TEXT NOT NULL)"]
            }]
        }])
        .to_string();
        let drifted = decode_registries(&drifted_json).expect("decode drifted");
        assert!(db.apply_schema_migration_registries(&drifted).is_err());
    }
}
