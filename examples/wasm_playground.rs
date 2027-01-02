// Copyright 2026 Nowledge
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//! Development-only browser binding over the ordinary embedded facade.
use hawdb::{
    Database, DatabaseConfig, HawDBError, QueryOutput, RuntimeTaskContext, Value, ValueRef,
};
use serde::ser::{SerializeMap, SerializeSeq, SerializeStruct};
use serde::{Serialize, Serializer};
use std::io::{self, Write};
use std::time::Duration;

#[cfg(all(target_arch = "wasm32", target_os = "unknown"))]
use wasm_bindgen::prelude::*;

const MAX_QUERY_BYTES: usize = 64 * 1024;
const MAX_RESPONSE_BYTES: usize = 8 * 1024 * 1024;

fn playground_config() -> DatabaseConfig {
    DatabaseConfig {
        max_read_result_rows: Some(256),
        max_read_result_payload_bytes: Some(1024 * 1024),
        max_plan_cache_entries: Some(32),
        ..DatabaseConfig::default()
    }
}

#[cfg_attr(all(target_arch = "wasm32", target_os = "unknown"), wasm_bindgen)]
pub struct QueryBridge {
    database: Database,
}

impl Default for QueryBridge {
    fn default() -> Self {
        Self::new()
    }
}

impl QueryBridge {
    /// Exports the current snapshot as a checksummed portable logical dump
    /// archive (`HWDUMP01`) without touching the filesystem.
    pub fn export_snapshot_bytes(&self) -> hawdb::Result<Vec<u8>> {
        self.database
            .export_logical_dump_archive()
            .map(|(bytes, _)| bytes)
    }

    /// Restores a playground bridge from a checksummed portable logical dump
    /// archive (`HWDUMP01`) using the playground's read/plan-cache limits.
    pub fn from_snapshot_bytes(bytes: &[u8]) -> hawdb::Result<Self> {
        Database::import_logical_dump_archive_with_config(bytes, playground_config())
            .map(|(database, _)| Self { database })
    }
}

#[cfg(all(target_arch = "wasm32", target_os = "unknown"))]
#[wasm_bindgen]
impl QueryBridge {
    /// Exports a checksummed portable logical dump archive (`HWDUMP01`) of the
    /// current database state for browser OPFS snapshot persistence.
    #[wasm_bindgen(js_name = exportSnapshot)]
    pub fn export_snapshot(&self) -> Result<Vec<u8>, JsValue> {
        self.export_snapshot_bytes()
            .map_err(|error| JsValue::from_str(&error.to_string()))
    }

    /// Restores a playground bridge from a checksummed logical dump archive
    /// (`HWDUMP01`) using the playground's read/plan-cache configuration.
    #[wasm_bindgen(js_name = fromSnapshot)]
    pub fn from_snapshot(bytes: &[u8]) -> Result<QueryBridge, JsValue> {
        Self::from_snapshot_bytes(bytes).map_err(|error| JsValue::from_str(&error.to_string()))
    }
}

#[cfg_attr(all(target_arch = "wasm32", target_os = "unknown"), wasm_bindgen)]
impl QueryBridge {
    #[cfg_attr(
        all(target_arch = "wasm32", target_os = "unknown"),
        wasm_bindgen(constructor)
    )]
    pub fn new() -> Self {
        Self {
            database: Database::new_with_config(playground_config()),
        }
    }

    /// Returns the database's committed epoch so the browser Worker only
    /// persists snapshots after a query commits a mutation.
    #[cfg_attr(
        all(target_arch = "wasm32", target_os = "unknown"),
        wasm_bindgen(js_name = commitEpoch)
    )]
    pub fn commit_epoch(&self) -> u64 {
        self.database.commit_epoch().unwrap_or(0)
    }

    /// Returns complete tagged JSON, including explicit admission/query errors.
    pub fn execute(&mut self, query: &str) -> String {
        if query.len() > MAX_QUERY_BYTES {
            return error_response("query_limit", "Query exceeds the 64 KiB input limit.");
        }
        let context = RuntimeTaskContext::with_timeout(Duration::from_secs(5));
        match self.database.query_with_context(query, &context) {
            Ok(output) => {
                let mut writer = BoundedJson(Vec::new());
                if serde_json::to_writer(&mut writer, &DisplayOutput(&output)).is_err() {
                    return serde_json::json!({
                        "status": "error",
                        "error": {
                            "kind": "response_limit",
                            "engine_query_succeeded": true,
                            "max_encoded_bytes": MAX_RESPONSE_BYTES,
                            "message": "The engine query succeeded, but tagged JSON exceeds the separate 8 MiB display limit. Return fewer columns/rows or smaller nested values. Successful writes remain committed.",
                        },
                    }).to_string();
                }
                String::from_utf8(writer.0).expect("JSON serialization emits UTF-8")
            }
            Err(error) => {
                let kind = match &error {
                    HawDBError::UnsupportedStorageFormat(_) => "unsupported_storage_format",
                    HawDBError::StorageUpgrade(_) => "storage_upgrade",
                    HawDBError::Parse(_) => "parse",
                    HawDBError::Semantic(_) => "semantic",
                    HawDBError::Storage(_) => "storage",
                    HawDBError::DiskCapacity(_) => "disk_capacity",
                    HawDBError::StoragePermissionDenied { .. } => "storage_permission_denied",
                    HawDBError::StorageWritesFenced { .. } => "storage_writes_fenced",
                    HawDBError::LiveOverlayLimitExceeded { .. } => "live_overlay_limit_exceeded",
                    HawDBError::OutOfCoreDeltaLimitExceeded { .. } => {
                        "out_of_core_delta_limit_exceeded"
                    }
                    HawDBError::WalLimitExceeded { .. } => "wal_limit_exceeded",
                    HawDBError::Constraint { .. } => "constraint",
                    HawDBError::Schema { .. } => "schema",
                    HawDBError::ProjectionBusy => "projection_busy",
                    HawDBError::SearchProjectionMismatch { .. } => "search_projection_mismatch",
                    HawDBError::StorageIntegrity(_) => "storage_integrity",
                    HawDBError::WalRecoveryIo { .. } => "wal_recovery_io",
                    HawDBError::PublishOutcomeUnknown { .. } => "publish_outcome_unknown",
                    HawDBError::FileDescriptors(_) => "file_descriptors",
                    HawDBError::Execution(_)
                    | HawDBError::TransactionReadDependencyRefused { .. }
                    | HawDBError::ReadBudgetExceeded(_)
                    | HawDBError::WalRecordLimitExceeded(_)
                    | HawDBError::RuntimeAdmissionRefused(_)
                    | HawDBError::RuntimeIoWaveReservationExceeded { .. }
                    | HawDBError::RuntimeTaskStopped(_)
                    | HawDBError::ReadOnly { .. }
                    | HawDBError::ResourceBudgetExceeded(_)
                    | HawDBError::GraphExpansionCandidateLimitExceeded { .. }
                    | HawDBError::GraphExpansionPayloadLimitExceeded { .. } => "execution",
                    HawDBError::BranchCommandUnsupported { .. } => "branch_command_unsupported",
                    HawDBError::SearchProjectionRebuildRefused { .. } => {
                        "search_projection_rebuild_refused"
                    }
                    HawDBError::SearchProjectionRebuildRequired { .. } => {
                        "search_projection_rebuild_required"
                    }
                    HawDBError::SearchProjectionOwnershipMarkerCorrupt { .. } => {
                        "search_projection_ownership_marker_corrupt"
                    }
                    HawDBError::SearchProjectionIntegrity { .. } => "search_projection_integrity",
                    HawDBError::SearchProjectionOwnershipMismatch { .. } => {
                        "search_projection_ownership_mismatch"
                    }
                    HawDBError::SearchProjectionEpochAdvanceRefused { .. } => {
                        "search_projection_epoch_advance_refused"
                    }
                    HawDBError::SearchProjectionPrefixBehindSource { .. } => {
                        "search_projection_prefix_behind_source"
                    }
                    HawDBError::SearchProjectionBatchBudgetExceeded { .. } => {
                        "search_projection_batch_budget_exceeded"
                    }
                    HawDBError::SearchProductionQualificationGraphEpochMismatch { .. } => {
                        "search_production_qualification_graph_epoch_mismatch"
                    }
                    HawDBError::SearchProductionQualificationRefused { .. } => {
                        "search_production_qualification_refused"
                    }
                    HawDBError::SchemaMigrationRequired { .. } => "system_schema_upgrade_required",
                    HawDBError::BranchBusy { .. } => "branch_busy",
                    HawDBError::BranchReclamationBlocked { .. } => "branch_reclamation_blocked",
                    HawDBError::BranchEvidenceBudgetExceeded { .. } => {
                        "branch_evidence_budget_exceeded"
                    }
                    HawDBError::TransactionConflict { .. }
                    | HawDBError::TransactionRetryRequired(_) => "transaction_conflict",
                    HawDBError::AppendSequenceExhausted { .. } => "append_sequence_exhausted",
                    HawDBError::CapabilityUnavailable { .. } => "capability_unavailable",
                    // A variant added later reports its stable code.
                    other => other.code(),
                };
                error_response(kind, &error.to_string())
            }
        }
    }
}

fn error_response(kind: &str, message: &str) -> String {
    serde_json::json!({"status": "error", "error": {"kind": kind, "message": message}}).to_string()
}

struct BoundedJson(Vec<u8>);

impl Write for BoundedJson {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        if bytes.len() > MAX_RESPONSE_BYTES.saturating_sub(self.0.len()) {
            return Err(io::Error::other("display response limit exceeded"));
        }
        self.0.extend_from_slice(bytes);
        Ok(bytes.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

struct DisplayOutput<'a>(&'a QueryOutput);

impl Serialize for DisplayOutput<'_> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let mut output = serializer.serialize_struct("QueryOutput", 3)?;
        output.serialize_field("status", "ok")?;
        output.serialize_field("columns", self.0.schema().columns())?;
        output.serialize_field("rows", &DisplayRows(self.0))?;
        output.end()
    }
}

struct DisplayRows<'a>(&'a QueryOutput);

impl Serialize for DisplayRows<'_> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let mut rows = serializer.serialize_seq(Some(self.0.rows.len()))?;
        for row in self.0.value_rows() {
            rows.serialize_element(&DisplayList(row))?;
        }
        rows.end()
    }
}

struct DisplayValue<'a>(ValueRef<'a>);

impl Serialize for DisplayValue<'_> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let mut value = serializer.serialize_struct("Value", 2)?;
        match self.0 {
            ValueRef::Null => {
                value.serialize_field("type", "null")?;
                value.serialize_field("value", &())?;
            }
            ValueRef::Bool(inner) => {
                value.serialize_field("type", "bool")?;
                value.serialize_field("value", &inner)?;
            }
            ValueRef::Int(inner) => {
                value.serialize_field("type", "int64")?;
                value.serialize_field("value", &inner.to_string())?;
            }
            ValueRef::Float(inner) => {
                value.serialize_field("type", "float64")?;
                value.serialize_field("value", &inner.to_string())?;
            }
            ValueRef::Decimal(inner) => {
                value.serialize_field("type", "decimal")?;
                value.serialize_field("value", &inner.to_string())?;
            }
            ValueRef::String(inner) => {
                value.serialize_field("type", "string")?;
                value.serialize_field("value", inner)?;
            }
            ValueRef::Binary(inner) => {
                value.serialize_field("type", "binary")?;
                value.serialize_field("value", inner)?;
            }
            ValueRef::Vector(inner) => {
                value.serialize_field("type", "vector")?;
                value.serialize_field("value", &inner.coordinates().collect::<Vec<_>>())?;
            }
            ValueRef::Uuid(inner) => {
                value.serialize_field("type", "uuid")?;
                value.serialize_field("value", &inner.to_string())?;
            }
            ValueRef::Date(_)
            | ValueRef::LocalTime(_)
            | ValueRef::LocalDateTime(_)
            | ValueRef::DateTime(_)
            | ValueRef::Duration(_) => {
                let kind = match self.0 {
                    ValueRef::Date(_) => "date",
                    ValueRef::LocalTime(_) => "localtime",
                    ValueRef::LocalDateTime(_) => "localdatetime",
                    ValueRef::DateTime(_) => "datetime",
                    _ => "duration",
                };
                value.serialize_field("type", kind)?;
                value.serialize_field("value", &self.0.to_string())?;
            }
            ValueRef::List(inner) => {
                value.serialize_field("type", "list")?;
                value.serialize_field("value", &DisplayList(inner))?;
            }
            ValueRef::Map(inner) => {
                value.serialize_field("type", "map")?;
                value.serialize_field("value", &DisplayMap(inner))?;
            }
        }
        value.end()
    }
}

struct DisplayList<'a>(&'a [Value]);

impl Serialize for DisplayList<'_> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let mut list = serializer.serialize_seq(Some(self.0.len()))?;
        for value in self.0 {
            list.serialize_element(&DisplayValue(value.as_ref()))?;
        }
        list.end()
    }
}

struct DisplayMap<'a>(&'a std::collections::BTreeMap<String, Value>);

impl Serialize for DisplayMap<'_> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let mut map = serializer.serialize_map(Some(self.0.len()))?;
        for (key, value) in self.0 {
            map.serialize_entry(key, &DisplayValue(value.as_ref()))?;
        }
        map.end()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::Value as Json;

    fn execute(bridge: &mut QueryBridge, query: &str) -> Json {
        serde_json::from_str(&bridge.execute(query)).unwrap()
    }

    #[test]
    fn writes_traversal_values_and_error_recovery_share_one_instance() {
        let mut bridge = QueryBridge::new();
        let created = execute(
            &mut bridge,
            "CREATE (:Memory {id: 9223372036854775807, title: 'Browser'})-[:MENTIONS]->(:Entity {name: 'HawDB'})",
        );
        assert_eq!(created["status"], "ok");
        assert_eq!(
            execute(&mut bridge, "invalid Cypher")["error"]["kind"],
            "parse"
        );
        let output = execute(
            &mut bridge,
            "MATCH (m:Memory)-[:MENTIONS]->(e:Entity) RETURN m.id AS id, e.name AS name",
        );
        assert_eq!(output["status"], "ok");
        assert_eq!(output["columns"], serde_json::json!(["id", "name"]));
        assert_eq!(
            output["rows"][0][0],
            serde_json::json!({"type": "int64", "value": "9223372036854775807"})
        );
        assert_eq!(output["rows"][0][1]["value"], "HawDB");
        assert_eq!(
            execute(
                &mut QueryBridge::new(),
                "MATCH (m:Memory) RETURN m.id AS id"
            )["rows"],
            serde_json::json!([])
        );
    }

    #[test]
    fn nested_values_keep_types_and_non_finite_floats() {
        let values = [
            Value::Null,
            Value::Bool(true),
            Value::Int(i64::MIN),
            Value::Float(f64::INFINITY),
            Value::Binary(vec![0, 255]),
            Value::Map(std::collections::BTreeMap::from([(
                "nested".into(),
                Value::List(vec![Value::String("<script>".into())]),
            )])),
        ];
        let output = serde_json::to_value(DisplayList(&values)).unwrap();
        assert_eq!(output[0]["value"], Json::Null);
        assert_eq!(output[1]["value"], true);
        assert_eq!(output[2]["value"], i64::MIN.to_string());
        assert_eq!(output[3]["value"], "inf");
        assert_eq!(output[4]["value"], serde_json::json!([0, 255]));
        assert_eq!(
            output[5]["value"]["nested"]["value"][0]["value"],
            "<script>"
        );
    }

    #[test]
    fn admission_errors_return_no_partial_rows_and_preserve_the_database() {
        let mut bridge = QueryBridge::new();
        bridge.database = Database::new_with_config(DatabaseConfig {
            max_read_result_rows: Some(1),
            ..DatabaseConfig::default()
        });
        assert_eq!(
            execute(&mut bridge, "CREATE (:Memory {id: 1})")["status"],
            "ok"
        );
        assert_eq!(
            execute(&mut bridge, "CREATE (:Memory {id: 2})")["status"],
            "ok"
        );
        let output = execute(&mut bridge, "MATCH (m:Memory) RETURN m.id AS id");
        assert_eq!(output["status"], "error");
        assert!(output["error"]["message"]
            .as_str()
            .unwrap()
            .contains("max_read_result_rows"));
        assert!(output.get("rows").is_none());
        assert_eq!(
            execute(&mut bridge, "MATCH (m:Memory) RETURN m.id AS id LIMIT 1")["rows"]
                .as_array()
                .unwrap()
                .len(),
            1
        );
        assert_eq!(
            execute(&mut bridge, &"x".repeat(MAX_QUERY_BYTES + 1))["error"]["kind"],
            "query_limit"
        );
        let mut writer = BoundedJson(vec![0; MAX_RESPONSE_BYTES]);
        assert!(writer.write_all(b"x").is_err());
        assert_eq!(writer.0.len(), MAX_RESPONSE_BYTES);
    }

    #[test]
    fn nested_tagged_results_have_an_explicit_display_budget_and_allow_recovery() {
        let mut bridge = QueryBridge::new();
        for index in 0..256 {
            assert_eq!(
                execute(&mut bridge, &format!("CREATE (:Wide {{id: {index}}})"))["status"],
                "ok"
            );
        }
        let values = vec!["true"; 1365].join(", ");
        let output = execute(
            &mut bridge,
            &format!("MATCH (n:Wide) RETURN [{values}] AS values"),
        );
        assert_eq!(output["error"]["kind"], "response_limit", "{output}");
        assert_eq!(output["error"]["engine_query_succeeded"], true);
        assert_eq!(output["error"]["max_encoded_bytes"], MAX_RESPONSE_BYTES);
        assert!(output.get("rows").is_none());
        assert_eq!(
            execute(&mut bridge, "MATCH (n:Wide) RETURN true AS value LIMIT 1")["status"],
            "ok"
        );
    }

    #[test]
    fn payload_admission_returns_an_error_then_allows_a_smaller_read() {
        let mut bridge = QueryBridge {
            database: Database::new_with_config(DatabaseConfig {
                max_read_result_payload_bytes: Some(64),
                ..DatabaseConfig::default()
            }),
        };
        let created = execute(
            &mut bridge,
            &format!("CREATE (:Memory {{id: 1, title: '{}'}})", "x".repeat(256)),
        );
        assert_eq!(created["status"], "ok");
        let output = execute(&mut bridge, "MATCH (m:Memory) RETURN m.title AS title");
        assert_eq!(output["status"], "error");
        assert!(output["error"]["message"]
            .as_str()
            .unwrap()
            .contains("max_read_result_payload_bytes"));
        assert!(output.get("rows").is_none());
        assert_eq!(
            execute(&mut bridge, "MATCH (m:Memory) RETURN m.id AS id")["status"],
            "ok"
        );
    }

    #[test]
    fn commit_epoch_tracks_mutations_and_snapshot_round_trips_playground_state() {
        let mut bridge = QueryBridge::new();
        let initial_epoch = bridge.commit_epoch();

        // Read-only and failed queries do not advance commit_epoch.
        assert_eq!(
            execute(&mut bridge, "MATCH (m:Memory) RETURN m.id AS id")["status"],
            "ok"
        );
        assert_eq!(bridge.commit_epoch(), initial_epoch);
        assert_eq!(execute(&mut bridge, "not valid cypher")["status"], "error");
        assert_eq!(bridge.commit_epoch(), initial_epoch);

        // Mutations advance commit_epoch.
        assert_eq!(
            execute(
                &mut bridge,
                "CREATE (:Memory {id: 9223372036854775807, title: 'Persisted'})-[:MENTIONS]->(:Entity {name: 'OPFS'})",
            )["status"],
            "ok"
        );
        let after_write = bridge.commit_epoch();
        assert!(after_write > initial_epoch);

        let snapshot = bridge.export_snapshot_bytes().unwrap();
        let mut restored = QueryBridge::from_snapshot_bytes(&snapshot).unwrap();
        let output = execute(
            &mut restored,
            "MATCH (m:Memory)-[:MENTIONS]->(e:Entity) RETURN m.id AS id, m.title AS title, e.name AS name",
        );
        assert_eq!(output["status"], "ok");
        assert_eq!(
            output["rows"][0][0],
            serde_json::json!({"type": "int64", "value": "9223372036854775807"})
        );
        assert_eq!(output["rows"][0][1]["value"], "Persisted");
        assert_eq!(output["rows"][0][2]["value"], "OPFS");

        // Corrupt snapshots fail closed.
        let mut damaged = snapshot.clone();
        let mid = damaged.len() / 2;
        damaged[mid] ^= 0xff;
        assert!(matches!(
            QueryBridge::from_snapshot_bytes(&damaged),
            Err(HawDBError::StorageIntegrity(_))
        ));
    }
}
