// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

use super::*;
use hawdb::{ResourceBudgetError, ResourceBudgetKind, ResourceBudgetScope};

fn delivered(error: FfiError) -> serde_json::Value {
    let mut buffer = HawdbBuffer {
        ptr: ptr::null_mut(),
        len: 0,
    };
    unsafe {
        set_error(&mut buffer, error);
        let bytes = std::slice::from_raw_parts(buffer.ptr.cast::<u8>(), buffer.len);
        let parsed = serde_json::from_slice(bytes).unwrap();
        hawdb_buffer_free(&mut buffer);
        assert!(buffer.ptr.is_null());
        parsed
    }
}

#[test]
fn resource_fields_survive_embedded_and_direct_error_delivery() {
    let source = HawDBError::from(ResourceBudgetError {
        resource: ResourceBudgetKind::SpillBytes,
        scope: ResourceBudgetScope::SharedPool,
        owner: "sort".into(),
        memory_class: None,
        requested: 9,
        used: u64::MAX - 8,
        budget: u64::MAX,
        budget_option: hawdb::ResourceBudgetOption::ExecutionMemoryConfigMaxTotalSpillBytes,
        message: "spill budget refused".into(),
        retryable: false,
    });
    let errors = [
        FfiError::open(&source),
        FfiError::query(&EmbeddedQueryError::Database(source)),
    ];
    for error in errors {
        assert_eq!(
            delivered(error),
            json!({
                "kind": "resource_budget_exceeded",
                "message": "execution error: spill budget refused",
                "resource_budget": {
                    "resource": "spill_bytes", "scope": "shared_pool", "owner": "sort",
                    "memory_class": null, "requested": 9, "used": u64::MAX - 8,
                    "budget": u64::MAX,
                    "budget_option": "ExecutionMemoryConfig.max_total_spill_bytes",
                },
            })
        );
    }
}

/// HawDB decides a resource refusal's retryability (0.42): a governor denial
/// within its capacity carries `"retryable": true`, one above it does not.
#[test]
fn retryable_resource_refusal_carries_the_retryable_key() {
    for retryable in [true, false] {
        let source = HawDBError::from(ResourceBudgetError {
            resource: ResourceBudgetKind::MemoryBytes,
            scope: ResourceBudgetScope::Operator,
            owner: "relational row checkpoint capture".into(),
            memory_class: Some(hawdb::MemoryClass::CheckpointWorkingMemory),
            requested: 4096,
            used: 0,
            budget: 1024,
            budget_option:
                hawdb::ResourceBudgetOption::RuntimeTaskContextMemoryReservationMemoryBytes,
            message: "checkpoint memory refused".into(),
            retryable,
        });
        assert_eq!(source.is_retryable(), retryable);
        let delivered = delivered(FfiError::open(&source));
        assert_eq!(delivered["kind"], "resource_budget_exceeded");
        assert_eq!(
            delivered.get("retryable"),
            retryable.then_some(&serde_json::Value::Bool(true))
        );
    }
}

#[test]
fn ordinary_error_retains_the_existing_json_shape() {
    assert_eq!(
        delivered(FfiError::open(&HawDBError::Execution(
            "consumer failed".into()
        ))),
        json!({
            "kind": "execution", "message": "execution error: consumer failed",
        })
    );
}

#[test]
fn relational_refusals_report_their_kind_and_keep_their_message() {
    for (kind, name) in [
        (hawdb::RelationalErrorKind::Constraint, "constraint"),
        (hawdb::RelationalErrorKind::Schema, "schema"),
    ] {
        for (surface, prefix) in [
            (hawdb::RelationalErrorSurface::Storage, "storage error"),
            (hawdb::RelationalErrorSurface::Execution, "execution error"),
        ] {
            let error = HawDBError::relational(kind, surface, format!("{kind}: detail"));
            assert_eq!(
                delivered(FfiError::query(&EmbeddedQueryError::Database(error))),
                json!({"kind": name, "message": format!("{prefix}: {kind}: detail")})
            );
        }
    }
}

#[test]
fn search_projection_mismatch_reports_its_kind_and_keeps_its_message() {
    let error = HawDBError::SearchProjectionMismatch {
        projection: Some("/data/search".into()),
        message: "resident search snapshot does not match".into(),
    };
    let expected = json!({
        "kind": "search_projection_mismatch",
        "message": "storage error: resident search snapshot does not match",
    });
    assert_eq!(delivered(FfiError::open(&error)), expected);
    assert_eq!(
        delivered(FfiError::query(&EmbeddedQueryError::Database(error))),
        expected
    );
}

#[test]
fn search_projection_rebuild_refusal_reports_its_kind_and_keeps_its_message() {
    let error = HawDBError::SearchProjectionRebuildRefused {
        reason: hawdb::SearchProjectionRebuildRefusal::VerificationMismatch,
        target: "/data/search-rebuilt".into(),
        message: "differs from graph snapshot 7".into(),
    };
    let expected = json!({
        "kind": "search_projection_rebuild_refused",
        "message": "search projection rebuild refused (verification_mismatch): differs from graph snapshot 7",
    });
    assert_eq!(delivered(FfiError::open(&error)), expected);
    assert_eq!(
        delivered(FfiError::query(&EmbeddedQueryError::Database(error))),
        expected
    );
}

#[test]
fn search_projection_rebuild_required_reports_its_reason_and_projection() {
    let error = HawDBError::SearchProjectionRebuildRequired {
        reason: hawdb::SearchProjectionRebuildReason::ManifestLimitExceeded {
            manifest_bytes: 1_100_000,
            limit_bytes: 1_048_576,
        },
        projection: Some("/data/search".into()),
        message: "rebuild it".into(),
    };
    let expected = json!({
        "kind": "search_projection_rebuild_required",
        "message": "search projection rebuild required (manifest_limit_exceeded): rebuild it",
        "reason": "manifest_limit_exceeded",
        "path": "/data/search",
    });
    assert_eq!(delivered(FfiError::open(&error)), expected);
    assert_eq!(
        delivered(FfiError::query(&EmbeddedQueryError::Database(error))),
        expected
    );
}

#[test]
fn search_projection_epoch_advance_refusal_reports_its_kind_and_keeps_its_message() {
    let error = HawDBError::SearchProjectionEpochAdvanceRefused {
        reason: hawdb::SearchProjectionEpochAdvanceRefusal::ProjectionChanged,
        source_graph_commit_epoch: Some(4),
        target_graph_commit_epoch: 9,
        message: "commit 6 changed a projected node".into(),
    };
    let expected = json!({
        "kind": "search_projection_epoch_advance_refused",
        "message": "search projection epoch advance refused (projection_changed): commit 6 changed a projected node",
    });
    assert_eq!(delivered(FfiError::open(&error)), expected);
    assert_eq!(
        delivered(FfiError::query(&EmbeddedQueryError::Database(error))),
        expected
    );
}

#[test]
fn search_projection_catch_up_refusals_report_their_kinds_and_keep_their_messages() {
    for (error, kind, message) in [
        (
            HawDBError::SearchProjectionPrefixBehindSource {
                complete_through_commit_epoch: 3,
                source_commit_epoch: 7,
            },
            "search_projection_prefix_behind_source",
            "execution error: search projection complete-through epoch 3 differs from source snapshot epoch 7; prepare the complete source interval before publishing its watermark",
        ),
        (
            HawDBError::SearchProjectionBatchBudgetExceeded {
                budget: hawdb::SearchProjectionBatchBudget::ChangeBatch,
                commit_epoch: Some(5),
                required_operations: 9,
                limit: 4,
            },
            "search_projection_batch_budget_exceeded",
            "storage error: search projection change at commit epoch 5 requires 9 operations, exceeding configured per-batch limit 4",
        ),
        (
            HawDBError::SearchProjectionBatchBudgetExceeded {
                budget: hawdb::SearchProjectionBatchBudget::GraphDelta,
                commit_epoch: None,
                required_operations: 9,
                limit: 4,
            },
            "search_projection_batch_budget_exceeded",
            "storage error: search projection graph delta operation count 9 exceeded configured limit 4",
        ),
        (
            HawDBError::SearchProjectionBatchBudgetExceeded {
                budget: hawdb::SearchProjectionBatchBudget::ProjectionDelta,
                commit_epoch: None,
                required_operations: 9,
                limit: 4,
            },
            "search_projection_batch_budget_exceeded",
            "storage error: incremental projection update operation count 9 exceeded configured limit 4",
        ),
    ] {
        let expected = json!({"kind": kind, "message": message});
        assert_eq!(delivered(FfiError::open(&error)), expected);
        assert_eq!(
            delivered(FfiError::query(&EmbeddedQueryError::Database(error))),
            expected
        );
    }
}

#[test]
fn search_production_qualification_refusals_report_their_kinds_and_keep_their_messages() {
    for (error, kind, message) in [
        (
            HawDBError::SearchProductionQualificationGraphEpochMismatch {
                expected_canonical_graph_commit_epoch: 3,
                opened_graph_commit_epoch: 4,
            },
            "search_production_qualification_graph_epoch_mismatch",
            "storage error: qualified out-of-core search expected canonical graph commit epoch 3, opened graph is at 4",
        ),
        (
            HawDBError::SearchProductionQualificationRefused {
                blocker_codes: vec![
                    "dataset_too_small".to_owned(),
                    "projection_identity_mismatch".to_owned(),
                ],
            },
            "search_production_qualification_refused",
            "storage error: segmented lexical projection is not qualified for the current production release: dataset_too_small,projection_identity_mismatch",
        ),
    ] {
        let expected = json!({"kind": kind, "message": message});
        assert_eq!(delivered(FfiError::open(&error)), expected);
        assert_eq!(
            delivered(FfiError::query(&EmbeddedQueryError::Database(error))),
            expected
        );
    }
}

#[test]
fn newer_search_projection_manifest_reports_unsupported_storage_format() {
    let error =
        HawDBError::UnsupportedStorageFormat(hawdb::StorageFormatError::UnsupportedVersion {
            format: hawdb::SEARCH_PROJECTION_MANIFEST_FORMAT,
            found: 3,
            supported: 2,
        });
    let expected = json!({
        "kind": "unsupported_storage_format",
        "message": "unsupported search projection manifest version 3; this reader supports version 2",
    });
    assert_eq!(delivered(FfiError::open(&error)), expected);
    assert_eq!(
        delivered(FfiError::query(&EmbeddedQueryError::Database(error))),
        expected
    );
}

#[test]
fn newer_relational_checkpoint_layout_reports_unsupported_storage_format() {
    let error =
        HawDBError::UnsupportedStorageFormat(hawdb::StorageFormatError::UnsupportedFeature {
            format: hawdb::RELATIONAL_CHECKPOINT_LAYOUT_FORMAT,
            feature: "row-root relational checkpoint",
            tag: 5,
        });
    let expected = json!({
        "kind": "unsupported_storage_format",
        "message": "unsupported relational checkpoint layout feature row-root relational checkpoint tag 5",
    });
    assert_eq!(delivered(FfiError::open(&error)), expected);
    assert_eq!(
        delivered(FfiError::query(&EmbeddedQueryError::Database(error))),
        expected
    );
}

#[test]
fn wal_record_limit_is_delivered_as_its_own_kind() {
    let error = HawDBError::WalRecordLimitExceeded(Box::new(hawdb::WalRecordLimitError {
        limit: hawdb::WalRecordLimit::RecordBytes,
        requested: 20,
        maximum: 16,
    }));
    let delivered = delivered(FfiError::open(&error));
    assert_eq!(
        delivered["kind"], "wal_record_limit_exceeded",
        "{delivered}"
    );
    assert_eq!(delivered["message"], error.to_string());
}

#[test]
fn system_schema_upgrade_required_reports_its_kind_and_keeps_its_message() {
    let error = HawDBError::SchemaMigrationRequired {
        owner: "host.documents".to_owned(),
        installed_version: 1,
        expected_version: 2,
    };
    let expected = json!({
        "kind": "system_schema_upgrade_required",
        "message": "execution error: system schema host.documents requires upgrade from version 1 to 2 but the database is read-only",
    });
    assert_eq!(delivered(FfiError::open(&error)), expected);
}

#[test]
fn read_only_is_delivered_as_its_own_kind() {
    let error = HawDBError::ReadOnly {
        operation: "mark_search_projection_full_reindex_needed",
    };
    let delivered = delivered(FfiError::open(&error));
    assert_eq!(delivered["kind"], "read_only", "{delivered}");
    assert_eq!(delivered["message"], error.to_string());
}

#[test]
fn runtime_admission_refusal_is_delivered_as_its_own_kind() {
    let error = HawDBError::RuntimeAdmissionRefused(hawdb::RuntimeAdmissionRefusal::new(
        "memory_saturated",
        4096,
        0,
        true,
    ));
    let delivered = delivered(FfiError::open(&error));
    assert_eq!(
        delivered["kind"], "runtime_admission_refused",
        "{delivered}"
    );
    assert_eq!(delivered["message"], error.to_string());
}

#[test]
fn io_wave_reservation_refusal_is_delivered_as_its_own_kind() {
    let error = HawDBError::RuntimeIoWaveReservationExceeded {
        requested_slots: 2,
        reserved_slots: 1,
    };
    let delivered = delivered(FfiError::open(&error));
    assert_eq!(
        delivered["kind"], "runtime_io_wave_reservation_exceeded",
        "{delivered}"
    );
    assert_eq!(delivered["message"], error.to_string());
}

#[test]
fn runtime_task_stop_is_delivered_as_its_own_kind() {
    let error = HawDBError::RuntimeTaskStopped(hawdb::RuntimeCancellationReason::Cancelled);
    let delivered = delivered(FfiError::open(&error));
    assert_eq!(delivered["kind"], "runtime_task_stopped", "{delivered}");
    assert_eq!(delivered["message"], error.to_string());
}

#[test]
fn retryable_errors_say_so_and_keep_their_kind() {
    for error in [
        HawDBError::branch_busy("automatic checkpoint capacity"),
        HawDBError::branch_busy_after(
            "automatic checkpoint capacity",
            Some(std::time::Duration::from_millis(5_000)),
        ),
        HawDBError::ProjectionBusy,
    ] {
        let code = error.code();
        let delivered_error = delivered(FfiError::query(&EmbeddedQueryError::Database(error)));
        assert_eq!(delivered_error["kind"], code);
        assert_eq!(
            delivered_error["retryable"],
            json!(true),
            "{delivered_error}"
        );
    }
    let ordinary = delivered(FfiError::open(&HawDBError::Execution("x".into())));
    assert!(ordinary.get("retryable").is_none(), "{ordinary}");
}

/// The C ABI `kind` is the engine's stable code for every error variant, on
/// both the direct and the embedded-query delivery paths, and `retryable` is
/// present exactly when the engine says the error is retryable. The samples
/// cover every variant, enforced by the compiler in hawdb-core (#2056).
#[test]
fn ffi_kind_equals_the_engine_code() {
    for error in hawdb::error::every_variant_sample() {
        let code = error.code();
        for delivered_error in [
            delivered(FfiError::open(&error)),
            delivered(FfiError::query(&EmbeddedQueryError::Database(
                error.clone(),
            ))),
        ] {
            assert_eq!(delivered_error["kind"], code, "{error:?}");
            assert_eq!(
                delivered_error.get("retryable").cloned(),
                error.is_retryable().then_some(json!(true)),
                "{error:?}: {delivered_error}"
            );
        }
    }
}

#[test]
fn storage_permission_denied_carries_its_path() {
    let error = HawDBError::StoragePermissionDenied {
        reason: hawdb::StoragePermissionReason::ReadOnlyFilesystem,
        path: Some("/data/search".into()),
        message: "Permission denied (os error 13)".into(),
    };
    for delivered_error in [
        delivered(FfiError::open(&error)),
        delivered(FfiError::query(&EmbeddedQueryError::Database(
            error.clone(),
        ))),
    ] {
        assert_eq!(delivered_error["kind"], "storage_permission_denied");
        assert_eq!(delivered_error["path"], "/data/search", "{delivered_error}");
        assert_eq!(delivered_error["reason"], "read_only_filesystem");
        assert!(
            delivered_error.get("retryable").is_none(),
            "{delivered_error}"
        );
    }
    let without_path = delivered(FfiError::open(&HawDBError::StoragePermissionDenied {
        reason: hawdb::StoragePermissionReason::PermissionDenied,
        path: None,
        message: "x".into(),
    }));
    assert!(without_path.get("path").is_none(), "{without_path}");
    assert_eq!(without_path["reason"], "permission_denied");
}

#[test]
fn storage_writes_fenced_carries_its_reason_without_a_path() {
    for (reason, name) in [
        (
            hawdb::StorageWritesFencedReason::PublishOutcomeUnknown,
            "publish_outcome_unknown",
        ),
        (
            hawdb::StorageWritesFencedReason::SidecarPublishFailed,
            "sidecar_publish_failed",
        ),
    ] {
        let error = HawDBError::writes_fenced(reason, "rename not confirmed");
        for delivered_error in [
            delivered(FfiError::open(&error)),
            delivered(FfiError::query(&EmbeddedQueryError::Database(
                error.clone(),
            ))),
        ] {
            assert_eq!(delivered_error["kind"], "storage_writes_fenced");
            assert_eq!(delivered_error["reason"], name, "{delivered_error}");
            assert!(delivered_error.get("path").is_none(), "{delivered_error}");
            assert!(
                delivered_error.get("retryable").is_none(),
                "{delivered_error}"
            );
        }
    }
}

#[test]
fn live_overlay_limit_exceeded_carries_its_limit() {
    let message = "canonical relational row view rejected commit 9 before WAL append: full";
    let retained = HawDBError::LiveOverlayLimitExceeded {
        limit: Box::new(hawdb::LiveOverlayLimitError::retained(
            hawdb::LiveOverlayKind::Row,
            3,
            30,
            4,
            40,
            5,
            50,
        )),
        message: message.into(),
    };
    for delivered_error in [
        delivered(FfiError::open(&retained)),
        delivered(FfiError::query(&EmbeddedQueryError::Database(
            retained.clone(),
        ))),
    ] {
        assert_eq!(delivered_error["kind"], "live_overlay_limit_exceeded");
        // The message is unchanged from the untyped `storage` refusal.
        assert_eq!(
            delivered_error["message"],
            format!("storage error: {message}")
        );
        assert!(
            delivered_error.get("retryable").is_none(),
            "{delivered_error}"
        );
        assert_eq!(
            delivered_error["live_overlay_limit"],
            json!({
                "overlay": "row",
                "single_commit": false,
                "commit_is_lower_bound": false,
                "commit_entries": 3,
                "commit_bytes": 30,
                "retained_entries": 4,
                "retained_bytes": 40,
                "max_entries": 5,
                "max_bytes": 50,
            })
        );
    }
    let single = delivered(FfiError::open(&HawDBError::LiveOverlayLimitExceeded {
        limit: Box::new(hawdb::LiveOverlayLimitError::single_commit(
            hawdb::LiveOverlayKind::Index,
            None,
            None,
            7,
            70,
        )),
        message: "x".into(),
    }));
    assert_eq!(
        single["live_overlay_limit"],
        json!({
            "overlay": "index",
            "single_commit": true,
            "commit_is_lower_bound": false,
            "commit_entries": null,
            "commit_bytes": null,
            "retained_entries": null,
            "retained_bytes": null,
            "max_entries": 7,
            "max_bytes": 70,
        })
    );
    // Other errors keep their shape.
    let storage = delivered(FfiError::open(&HawDBError::Storage("x".into())));
    assert!(storage.get("live_overlay_limit").is_none(), "{storage}");
}

#[test]
fn runtime_admission_refusal_carries_its_reason_code() {
    let error = hawdb::error::every_variant_sample()
        .into_iter()
        .find(|error| matches!(error, HawDBError::RuntimeAdmissionRefused(_)))
        .unwrap();
    let HawDBError::RuntimeAdmissionRefused(refusal) = &error else {
        unreachable!()
    };
    let delivered_error = delivered(FfiError::open(&error));
    assert_eq!(delivered_error["kind"], "runtime_admission_refused");
    assert_eq!(delivered_error["reason"], refusal.code, "{delivered_error}");
    assert!(delivered_error.get("path").is_none(), "{delivered_error}");
}

/// A nested refusal's outer context reaches hosts only in `message` (#2088):
/// it adds no field and changes no other field.
#[test]
fn nested_runtime_admission_refusal_adds_context_only_to_the_message() {
    let direct = hawdb::RuntimeAdmissionRefusal::new("background_task_saturated", 1, 0, true);
    let nested = direct.clone().with_context("consumer publication permit");
    let direct = delivered(FfiError::open(&HawDBError::RuntimeAdmissionRefused(direct)));
    let nested = delivered(FfiError::open(&HawDBError::RuntimeAdmissionRefused(nested)));
    let keys = |value: &serde_json::Value| {
        value
            .as_object()
            .unwrap()
            .keys()
            .cloned()
            .collect::<Vec<_>>()
    };
    assert_eq!(keys(&nested), keys(&direct), "{nested}");
    for (key, value) in direct.as_object().unwrap() {
        if key != "message" {
            assert_eq!(&nested[key], value, "{key}: {nested}");
        }
    }
    assert_eq!(nested["kind"], "runtime_admission_refused");
    assert_eq!(nested["reason"], "background_task_saturated");
    assert_eq!(nested["retryable"], true);
    assert_eq!(
        direct["message"],
        "execution error: runtime admission background_task_saturated: requested 1, available 0"
    );
    assert_eq!(
        nested["message"],
        "execution error: runtime admission background_task_saturated: requested 1, available 0 \
         (in consumer publication permit)"
    );
}

#[test]
fn out_of_core_delta_and_wal_limits_carry_their_sizes() {
    let delta = HawDBError::out_of_core_delta_limit_exceeded(hawdb::OutOfCoreDeltaLimitError::new(
        hawdb::OutOfCoreDeltaLimitCause::OverLimit,
        90,
        30,
        100,
        true,
    ));
    for delivered_error in [
        delivered(FfiError::open(&delta)),
        delivered(FfiError::query(&EmbeddedQueryError::Database(
            delta.clone(),
        ))),
    ] {
        assert_eq!(delivered_error["kind"], "out_of_core_delta_limit_exceeded");
        // The message is unchanged from the untyped `storage` refusal.
        assert_eq!(
            delivered_error["message"],
            "storage error: out-of-core mutation delta admission rejected 120 estimated bytes \
             under the 100 byte limit; checkpoint the database or raise \
             max_out_of_core_delta_bytes"
        );
        assert_eq!(delivered_error["retryable"], true);
        assert_eq!(
            delivered_error["out_of_core_delta_limit"],
            json!({
                "cause": "over_limit",
                "current_bytes": 90,
                "mutation_bytes": 30,
                "projected_bytes": 120,
                "limit_bytes": 100,
            })
        );
        assert!(delivered_error.get("wal_limit").is_none());
    }
    let alone = delivered(FfiError::open(
        &HawDBError::out_of_core_delta_limit_exceeded(hawdb::OutOfCoreDeltaLimitError::new(
            hawdb::OutOfCoreDeltaLimitCause::StoragePressure,
            0,
            101,
            100,
            false,
        )),
    ));
    assert!(alone.get("retryable").is_none(), "{alone}");
    assert_eq!(
        alone["out_of_core_delta_limit"]["cause"],
        "storage_pressure"
    );

    let wal = HawDBError::WalLimitExceeded {
        limit: Box::new(hawdb::WalLimitError::new(
            hawdb::WalLimitCause::StoragePressure,
            900,
            50,
            1000,
            true,
        )),
        message: "WAL append rejected by storage pressure: x".into(),
    };
    let delivered_error = delivered(FfiError::open(&wal));
    assert_eq!(delivered_error["kind"], "wal_limit_exceeded");
    assert_eq!(
        delivered_error["message"],
        "storage error: WAL append rejected by storage pressure: x"
    );
    assert_eq!(delivered_error["retryable"], true);
    assert_eq!(
        delivered_error["wal_limit"],
        json!({
            "cause": "storage_pressure",
            "current_bytes": 900,
            "append_bytes": 50,
            "projected_bytes": 950,
            "limit_bytes": 1000,
        })
    );
    assert!(delivered_error.get("out_of_core_delta_limit").is_none());
    let oversized = delivered(FfiError::open(&HawDBError::WalLimitExceeded {
        limit: Box::new(hawdb::WalLimitError::new(
            hawdb::WalLimitCause::OverLimit,
            0,
            1001,
            1000,
            false,
        )),
        message: "x".into(),
    }));
    assert!(oversized.get("retryable").is_none(), "{oversized}");
    // Other errors keep their shape.
    let storage = delivered(FfiError::open(&HawDBError::Storage("x".into())));
    assert!(storage.get("wal_limit").is_none(), "{storage}");
    assert!(
        storage.get("out_of_core_delta_limit").is_none(),
        "{storage}"
    );
}

#[test]
fn search_projection_integrity_reports_its_kind_and_is_not_retryable() {
    let error = HawDBError::SearchProjectionIntegrity {
        detail: "search segment 3 vector payload checksum mismatch".into(),
        artifact: Some(hawdb::SearchProjectionArtifact {
            kind: "segment_vector_payload".into(),
            path: "search_projection_vector_payloads.7.hawdb".into(),
        }),
    };
    assert_eq!(error.code(), "search_projection_integrity");
    assert!(!error.is_retryable());
    let delivered_error = delivered(FfiError::open(&error));
    assert_eq!(delivered_error["kind"], "search_projection_integrity");
    assert!(delivered_error["message"]
        .as_str()
        .unwrap()
        .contains("search_projection_vector_payloads.7.hawdb"));
}

#[test]
fn disk_capacity_errors_carry_structured_metadata_without_changing_other_errors() {
    for (kind, kind_str, sqlstate) in [
        (
            hawdb::DiskCapacityErrorKind::Admission,
            "admission",
            "53000",
        ),
        (
            hawdb::DiskCapacityErrorKind::StorageFull,
            "storage_full",
            "53100",
        ),
        (
            hawdb::DiskCapacityErrorKind::QuotaExceeded,
            "quota_exceeded",
            "53100",
        ),
        (
            hawdb::DiskCapacityErrorKind::ProbeUnavailable,
            "probe_unavailable",
            "58030",
        ),
    ] {
        for (recovery, recovery_str, os_code) in [
            (
                hawdb::DiskCapacityRecovery::RetryAfterSpaceAvailable,
                "retry_after_space_available",
                None,
            ),
            (
                hawdb::DiskCapacityRecovery::ReopenRequired,
                "reopen_required",
                Some(28),
            ),
        ] {
            let source = HawDBError::DiskCapacity(hawdb::DiskCapacityError {
                kind,
                recovery,
                operation: "wal_admission".into(),
                os_code,
                message: "volume below threshold".into(),
            });
            assert!(!source.is_retryable());
            for payload in [
                delivered(FfiError::open(&source)),
                delivered(FfiError::query(&EmbeddedQueryError::Database(
                    source.clone(),
                ))),
                serde_json::from_str::<serde_json::Value>(&error_to_json_string(FfiError::open(
                    &source,
                )))
                .unwrap(),
                serde_json::from_str::<serde_json::Value>(&error_to_json_string(FfiError::query(
                    &EmbeddedQueryError::Database(source),
                )))
                .unwrap(),
            ] {
                assert_eq!(payload["kind"], "disk_capacity");
                assert!(payload.get("retryable").is_none(), "{payload}");
                assert_eq!(
                    payload["disk_capacity"],
                    json!({
                        "kind": kind_str,
                        "recovery": recovery_str,
                        "operation": "wal_admission",
                        "sqlstate": sqlstate,
                        "os_code": os_code,
                    })
                );
            }
        }
    }
    let ordinary = delivered(FfiError::open(&HawDBError::Storage("ordinary".into())));
    assert!(ordinary.get("disk_capacity").is_none(), "{ordinary}");
}
