// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

//! The `hawdb_open` options JSON, mapped onto the typed Rust open options.
//!
//! Every key names the `DatabaseConfig` / `HawDBEmbeddedOpenOptions` field it
//! sets. Absent keys keep the embedded defaults, so a host that passes no
//! options keeps power-loss-safe `sync_on_every_write` commits and the default
//! read budgets. Unknown keys and ill-typed values are rejected rather than
//! ignored, so a misspelt durability or budget option can never be silently
//! dropped.

use std::num::NonZeroUsize;
use std::path::PathBuf;

use hawdb::{
    DiskCapacityPolicy, DurabilityPolicy, EmbeddedDeploymentProfile, HawDBEmbeddedOpenOptions,
    RecoveryMode, StorageUpgradePolicy,
};

use super::FfiError;

/// Keys accepted by `hawdb_open`, in documentation order.
pub(crate) const OPEN_OPTION_KEYS: [&str; 13] = [
    "deployment_profile",
    "namespace_durability_anchor",
    "read_only",
    "durability",
    "max_read_result_rows",
    "max_read_intermediate_rows",
    "max_read_result_payload_bytes",
    "relational_index_mode",
    "storage_residency_mode",
    "relational_monotonic_append_fast_path",
    "release_mapped_pages_after_search",
    "disk_capacity_policy",
    "storage_upgrade_policy",
];

const DISK_CAPACITY_POLICY_KEYS: [&str; 4] = [
    "stop_percent",
    "warning_percent",
    "recovery_percent",
    "max_bytes",
];

pub(crate) fn index_mode(
    value: &serde_json::Value,
) -> Result<hawdb::RelationalIndexMode, FfiError> {
    use hawdb::RelationalIndexMode;
    match value.as_str() {
        Some("materialized") => Ok(RelationalIndexMode::Materialized),
        Some("shadow") => Ok(RelationalIndexMode::Shadow),
        Some("demand_paged") => Ok(RelationalIndexMode::DemandPaged),
        Some("authoritative") => Ok(RelationalIndexMode::Authoritative),
        _ => Err(FfiError::invalid("hawdb: relational_index_mode must be materialized, shadow, demand_paged or authoritative")),
    }
}

/// Apply a parsed `options_json` object to `options`.
pub(crate) fn apply_open_options(
    options: &mut HawDBEmbeddedOpenOptions,
    object: &serde_json::Map<String, serde_json::Value>,
) -> Result<(), FfiError> {
    if let Some(unknown) = object
        .keys()
        .find(|key| !OPEN_OPTION_KEYS.contains(&key.as_str()))
    {
        return Err(FfiError::invalid(format!(
            "hawdb: unknown open option \"{unknown}\"; supported options are {}",
            OPEN_OPTION_KEYS
                .iter()
                .map(|key| format!("\"{key}\""))
                .collect::<Vec<_>>()
                .join(", ")
        )));
    }
    // Apply deployment_profile first so explicit sibling options always override
    // profile defaults regardless of JSON key order.
    if let Some(value) = object.get("deployment_profile") {
        let profile = match value.as_str() {
            Some("shared_host") => EmbeddedDeploymentProfile::SharedHost,
            Some("mobile_embedded") => EmbeddedDeploymentProfile::MobileEmbedded,
            _ => {
                return Err(FfiError::invalid(
                    "hawdb: \"deployment_profile\" must be \"shared_host\" or \"mobile_embedded\"",
                ));
            }
        };
        *options = HawDBEmbeddedOpenOptions::for_profile(options.path.clone(), profile);
    }
    if let Some(value) = object.get("namespace_durability_anchor") {
        options.config.namespace_durability_anchor = if value.is_null() {
            None
        } else {
            let anchor = value
                .as_str()
                .filter(|path| !path.is_empty())
                .ok_or_else(|| {
                    FfiError::invalid(
                        "hawdb: \"namespace_durability_anchor\" must be a non-empty string or null",
                    )
                })?;
            Some(PathBuf::from(anchor))
        };
    }
    if let Some(value) = object.get("relational_index_mode") {
        options.config.relational_index_mode = index_mode(value)?;
    }
    if let Some(value) = object.get("storage_residency_mode") {
        use hawdb::StorageResidencyMode;
        options.config.storage_residency_mode = match value.as_str() {
            Some("auto") => StorageResidencyMode::Auto,
            Some("materialized") => StorageResidencyMode::Materialized,
            Some("out_of_core") => StorageResidencyMode::OutOfCore,
            _ => {
                return Err(FfiError::invalid(
                    "hawdb: storage_residency_mode must be auto, materialized or out_of_core",
                ))
            }
        };
    }
    if let Some(value) = object.get("read_only") {
        let read_only = bool_option(value, "read_only")?;
        options.config.read_only = read_only;
        if read_only {
            options.config.recovery_mode = RecoveryMode::Strict;
        }
    }
    if let Some(value) = object.get("durability") {
        options.durability = match value.as_str() {
            Some("sync_on_every_write") => DurabilityPolicy::SyncOnEveryWrite,
            Some("sync_on_checkpoint") => DurabilityPolicy::SyncOnCheckpoint,
            _ => {
                return Err(FfiError::invalid(
                    "hawdb: \"durability\" must be \"sync_on_every_write\" or \"sync_on_checkpoint\"",
                ));
            }
        };
    }
    if let Some(value) = object.get("max_read_result_rows") {
        // `null` and 0 both mean "no host row ceiling", as in DatabaseConfig.
        options.config.max_read_result_rows = if value.is_null() {
            None
        } else {
            Some(usize_option(
                value,
                "max_read_result_rows",
                "a non-negative integer or null",
            )?)
        };
    }
    if let Some(value) = object.get("max_read_intermediate_rows") {
        // `null` inherits the result-row ceiling; 0 removes only the
        // relational intermediate-row ceiling, as in DatabaseConfig.
        options.config.max_read_intermediate_rows = if value.is_null() {
            None
        } else {
            Some(usize_option(
                value,
                "max_read_intermediate_rows",
                "a non-negative integer or null",
            )?)
        };
    }
    if let Some(value) = object.get("max_read_result_payload_bytes") {
        // The payload budget can be tuned but never removed through the C ABI.
        let bytes = usize_option(value, "max_read_result_payload_bytes", "a positive integer")?;
        let bytes = NonZeroUsize::new(bytes).ok_or_else(|| {
            FfiError::invalid("hawdb: \"max_read_result_payload_bytes\" must be a positive integer")
        })?;
        options.config.max_read_result_payload_bytes = Some(bytes.get());
    }
    if let Some(value) = object.get("relational_monotonic_append_fast_path") {
        options.config.relational_monotonic_append_fast_path =
            bool_option(value, "relational_monotonic_append_fast_path")?;
    }
    if let Some(value) = object.get("release_mapped_pages_after_search") {
        options.config.release_mapped_pages_after_search =
            bool_option(value, "release_mapped_pages_after_search")?;
    }
    if let Some(value) = object.get("disk_capacity_policy") {
        options.config.disk_capacity_policy = disk_capacity_policy_option(value)?;
    }
    if let Some(value) = object.get("storage_upgrade_policy") {
        options.config.storage_upgrade_policy = storage_upgrade_policy_option(value)?;
    }
    Ok(())
}

fn storage_upgrade_policy_option(
    value: &serde_json::Value,
) -> Result<StorageUpgradePolicy, FfiError> {
    if let Some(mode) = value.as_str() {
        return match mode {
            "upgrade" => Ok(StorageUpgradePolicy::Upgrade),
            "refuse" => Ok(StorageUpgradePolicy::Refuse),
            _ => Err(FfiError::invalid(
                "hawdb: \"storage_upgrade_policy\" string must be \"upgrade\" or \"refuse\"",
            )),
        };
    }
    let Some(object) = value.as_object() else {
        return Err(FfiError::invalid(
            "hawdb: \"storage_upgrade_policy\" must be \"upgrade\", \"refuse\", or {\"backup_then_upgrade\": {\"backup_dir\": \"...\"}}",
        ));
    };
    if object.len() != 1 || !object.contains_key("backup_then_upgrade") {
        return Err(FfiError::invalid(
            "hawdb: \"storage_upgrade_policy\" object must contain only \"backup_then_upgrade\"",
        ));
    }
    let Some(inner) = object["backup_then_upgrade"].as_object() else {
        return Err(FfiError::invalid(
            "hawdb: \"storage_upgrade_policy.backup_then_upgrade\" must be an object with \"backup_dir\"",
        ));
    };
    if inner.len() != 1 || !inner.contains_key("backup_dir") {
        return Err(FfiError::invalid(
            "hawdb: \"storage_upgrade_policy.backup_then_upgrade\" must contain only \"backup_dir\"",
        ));
    }
    let backup_dir = inner["backup_dir"]
        .as_str()
        .filter(|path| !path.is_empty())
        .ok_or_else(|| {
            FfiError::invalid(
                "hawdb: \"storage_upgrade_policy.backup_then_upgrade.backup_dir\" must be a non-empty string",
            )
        })?;
    Ok(StorageUpgradePolicy::BackupThenUpgrade {
        backup_dir: PathBuf::from(backup_dir),
    })
}

fn disk_capacity_policy_option(
    value: &serde_json::Value,
) -> Result<Option<DiskCapacityPolicy>, FfiError> {
    if value.is_null() {
        return Ok(None);
    }
    let object = value.as_object().ok_or_else(|| {
        FfiError::invalid("hawdb: \"disk_capacity_policy\" must be a JSON object or null")
    })?;
    if let Some(unknown) = object
        .keys()
        .find(|key| !DISK_CAPACITY_POLICY_KEYS.contains(&key.as_str()))
    {
        return Err(FfiError::invalid(format!(
            "hawdb: unknown disk_capacity_policy option \"{unknown}\"; supported options are {}",
            DISK_CAPACITY_POLICY_KEYS
                .iter()
                .map(|key| format!("\"{key}\""))
                .collect::<Vec<_>>()
                .join(", ")
        )));
    }
    let stop_percent = required_u8_option(object, "stop_percent")?;
    let warning_percent = required_u8_option(object, "warning_percent")?;
    let recovery_percent = required_u8_option(object, "recovery_percent")?;
    let max_bytes = match object.get("max_bytes") {
        None => None,
        Some(value) if value.is_null() => None,
        Some(value) => Some(value.as_u64().ok_or_else(|| {
            FfiError::invalid(
                "hawdb: \"disk_capacity_policy.max_bytes\" must be a positive integer or null",
            )
        })?),
    };
    DiskCapacityPolicy::new(stop_percent, warning_percent, recovery_percent, max_bytes)
        .map(Some)
        .map_err(|message| FfiError::invalid(format!("hawdb: \"disk_capacity_policy\": {message}")))
}

fn required_u8_option(
    object: &serde_json::Map<String, serde_json::Value>,
    name: &str,
) -> Result<u8, FfiError> {
    object
        .get(name)
        .and_then(serde_json::Value::as_u64)
        .and_then(|value| u8::try_from(value).ok())
        .ok_or_else(|| {
            FfiError::invalid(format!(
                "hawdb: \"disk_capacity_policy.{name}\" must be an integer between 0 and 100"
            ))
        })
}

fn bool_option(value: &serde_json::Value, name: &str) -> Result<bool, FfiError> {
    value
        .as_bool()
        .ok_or_else(|| FfiError::invalid(format!("hawdb: \"{name}\" must be a bool")))
}

fn usize_option(value: &serde_json::Value, name: &str, expected: &str) -> Result<usize, FfiError> {
    value
        .as_u64()
        .and_then(|value| usize::try_from(value).ok())
        .ok_or_else(|| FfiError::invalid(format!("hawdb: \"{name}\" must be {expected}")))
}
