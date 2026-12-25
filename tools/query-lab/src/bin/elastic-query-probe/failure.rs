// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

//! Typed refusal evidence; diagnostic wording never determines acceptance.
use serde_json::{json, Value};
use std::error::Error;

pub(super) struct Failure {
    pub message: String,
    pub refusal: Option<Value>,
}

pub(super) fn describe(error: impl Error + 'static) -> Failure {
    let mut current: Option<&(dyn Error + 'static)> = Some(&error);
    let mut refusal = None;
    // Bound traversal even if a third-party error implements a cyclic source.
    for _ in 0..64 {
        let Some(cause) = current else { break };
        if let Some(resource) = cause.downcast_ref::<hawdb::ResourceBudgetError>() {
            refusal = Some(json!({
                "kind": "resource_budget", "resource": resource.resource.as_str(),
                "scope": resource.scope.as_str(), "requested": resource.requested,
                "used": resource.used, "budget": resource.budget,
                "retryable": resource.retryable, "budget_option": resource.budget_option.as_str(),
            }));
            break;
        }
        if let Some(wait) = cause.downcast_ref::<hawdb::RuntimeAdmissionWaitError>() {
            refusal = match wait {
                hawdb::RuntimeAdmissionWaitError::Refused { error, waited } => {
                    admission_refusal(&error.refusal().with_waited(*waited))
                }
                hawdb::RuntimeAdmissionWaitError::Stopped(_) => None,
            };
            break;
        }
        if let Some(admission) = cause.downcast_ref::<hawdb::RuntimeAdmissionError>() {
            refusal = admission_refusal(&admission.refusal());
            break;
        }
        if let Some(admission) = cause.downcast_ref::<hawdb::RuntimeAdmissionRefusal>() {
            refusal = admission_refusal(admission);
            break;
        }
        #[cfg(feature = "elastic-memory")]
        if let Some(memory) = cause.downcast_ref::<hawdb::experimental::ElasticMemoryError>() {
            use hawdb::experimental::ElasticMemoryError;
            refusal = match memory {
                ElasticMemoryError::Capacity => Some(json!({"kind":"elastic_capacity"})),
                ElasticMemoryError::HardLimit => Some(json!({"kind":"elastic_hard_limit"})),
                ElasticMemoryError::Governor(admission) => admission_refusal(&admission.refusal()),
                _ => None,
            };
            break;
        }
        current = cause.source();
    }
    Failure {
        message: error.to_string(),
        refusal,
    }
}

fn admission_refusal(admission: &hawdb::RuntimeAdmissionRefusal) -> Option<Value> {
    // Queue expiry and CPU/I/O saturation remain errors in memory campaigns.
    if admission.waited.is_some()
        || !matches!(
            admission.code,
            "memory_saturated" | "memory_pressure" | "result_budget_exceeded"
        )
    {
        return None;
    }
    Some(json!({
        "kind":"memory_admission", "code":admission.code,
        "requested":admission.requested, "available":admission.available,
        "retryable":admission.retryable,
    }))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn wording_and_non_memory_admission_do_not_become_refusals() {
        assert!(describe(hawdb::HawDBError::Execution(
            "memory_saturated resource budget exceeded".into()
        ))
        .refusal
        .is_none());
        assert!(describe(hawdb::RuntimeAdmissionRefusal::new(
            "cpu_saturated",
            1,
            0,
            true
        ))
        .refusal
        .is_none());
        let admission = hawdb::RuntimeAdmissionRefusal::new("memory_saturated", 2, 1, true);
        assert_eq!(describe(admission.clone()).refusal.unwrap()["requested"], 2);
        assert!(
            describe(admission.with_waited(Some(std::time::Duration::ZERO)))
                .refusal
                .is_none()
        );
        let queued = hawdb::RuntimeAdmissionWaitError::Refused {
            error: hawdb::RuntimeAdmissionError {
                code: hawdb::RuntimeAdmissionCode::MemorySaturated,
                requested: 2,
                available: 1,
                retryable: true,
            },
            waited: Some(std::time::Duration::ZERO),
        };
        assert!(describe(queued).refusal.is_none());
    }

    #[test]
    fn wrapped_budget_keeps_units_and_boundary() {
        let error =
            hawdb::HawDBError::ResourceBudgetExceeded(Box::new(hawdb::ResourceBudgetError {
                resource: hawdb::ResourceBudgetKind::SpillBytes,
                scope: hawdb::ResourceBudgetScope::Query,
                owner: "test".into(),
                memory_class: None,
                requested: 8,
                used: 16,
                budget: 20,
                budget_option: hawdb::ResourceBudgetOption::ExecutionMemoryConfigMaxSpillBytes,
                message: "quota".into(),
                retryable: false,
            }));
        let refusal = describe(error).refusal.unwrap();
        assert_eq!(refusal["resource"], "spill_bytes");
        assert_eq!(refusal["scope"], "query");
        assert_eq!(refusal["budget"], 20);
    }

    #[cfg(feature = "elastic-memory")]
    #[test]
    fn elastic_timeout_is_not_a_memory_refusal() {
        use hawdb::experimental::ElasticMemoryError;
        assert!(describe(ElasticMemoryError::TimedOut).refusal.is_none());
        assert!(describe(ElasticMemoryError::InvalidPolicy)
            .refusal
            .is_none());
        assert_eq!(
            describe(ElasticMemoryError::HardLimit).refusal.unwrap()["kind"],
            "elastic_hard_limit"
        );
    }
}
