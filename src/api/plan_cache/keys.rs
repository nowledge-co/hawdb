// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

use super::*;

pub(in crate::api) type PlanCache = LfuCache<PlanCacheKey, Arc<CachedPlan>>;

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub(in crate::api) struct PlanCacheKey {
    pub(super) normalized_query: String,
    pub(super) parameters: PlanParameterCacheKey,
    pub(super) environment: OptimizerEnvironmentKey,
    pub(super) max_optimizer_groups: Option<usize>,
    pub(super) access_control: Option<AccessControlPlanCacheKey>,
    pub(super) scoring: Option<ScoringPlanCacheKey>,
    pub(super) point_statistics: Option<PointStatisticsKey>,
    pub(super) statistics_values: BTreeMap<Value, StatisticsParameterValue>,
}

#[derive(Clone, Copy, PartialEq, Eq, Hash)]
pub(super) struct AccessControlKeyRef<'a> {
    pub(super) policy_epoch: u64,
    pub(super) visibility_property: &'a str,
    pub(super) visibility_value_count: usize,
}

#[derive(Clone, Copy, PartialEq, Eq, Hash)]
pub(super) struct PointStatisticsKeyRef<'a> {
    pub(super) label: &'a str,
    pub(super) property: &'a str,
    pub(super) matched_rows: u64,
    pub(super) index_seek_is_cheaper: bool,
}

pub(super) trait PlanCacheKeyRef {
    fn normalized_query(&self) -> &str;
    fn parameters(&self) -> &PlanParameterCacheKey;
    fn environment(&self) -> &OptimizerEnvironmentKey;
    fn max_optimizer_groups(&self) -> Option<usize>;
    fn access_control(&self) -> Option<AccessControlKeyRef<'_>>;
    fn scoring(&self) -> Option<&ScoringPlanCacheKey>;
    fn point_statistics(&self) -> Option<PointStatisticsKeyRef<'_>>;
    fn statistics_values(&self) -> &BTreeMap<Value, StatisticsParameterValue>;
}

impl PlanCacheKeyRef for PlanCacheKey {
    fn normalized_query(&self) -> &str {
        &self.normalized_query
    }

    fn parameters(&self) -> &PlanParameterCacheKey {
        &self.parameters
    }

    fn environment(&self) -> &OptimizerEnvironmentKey {
        &self.environment
    }

    fn max_optimizer_groups(&self) -> Option<usize> {
        self.max_optimizer_groups
    }

    fn access_control(&self) -> Option<AccessControlKeyRef<'_>> {
        self.access_control.as_ref().map(|key| AccessControlKeyRef {
            policy_epoch: key.policy_epoch,
            visibility_property: &key.visibility_property,
            visibility_value_count: key.visibility_value_count,
        })
    }

    fn scoring(&self) -> Option<&ScoringPlanCacheKey> {
        self.scoring.as_ref()
    }

    fn point_statistics(&self) -> Option<PointStatisticsKeyRef<'_>> {
        self.point_statistics
            .as_ref()
            .map(|key| PointStatisticsKeyRef {
                label: &key.label,
                property: &key.property,
                matched_rows: key.matched_rows,
                index_seek_is_cheaper: key.index_seek_is_cheaper,
            })
    }

    fn statistics_values(&self) -> &BTreeMap<Value, StatisticsParameterValue> {
        &self.statistics_values
    }
}

pub(super) struct BorrowedPlanCacheKey<'a> {
    pub(super) normalized_query: &'a str,
    pub(super) parameters: &'a PlanParameterCacheKey,
    pub(super) environment: &'a OptimizerEnvironmentKey,
    pub(super) max_optimizer_groups: Option<usize>,
    pub(super) access_control: Option<AccessControlKeyRef<'a>>,
    pub(super) scoring: Option<&'a ScoringPlanCacheKey>,
    pub(super) point_statistics: Option<PointStatisticsKeyRef<'a>>,
    pub(super) statistics_values: &'a BTreeMap<Value, StatisticsParameterValue>,
}

impl PlanCacheKeyRef for BorrowedPlanCacheKey<'_> {
    fn normalized_query(&self) -> &str {
        self.normalized_query
    }

    fn parameters(&self) -> &PlanParameterCacheKey {
        self.parameters
    }

    fn environment(&self) -> &OptimizerEnvironmentKey {
        self.environment
    }

    fn max_optimizer_groups(&self) -> Option<usize> {
        self.max_optimizer_groups
    }

    fn access_control(&self) -> Option<AccessControlKeyRef<'_>> {
        self.access_control
    }

    fn scoring(&self) -> Option<&ScoringPlanCacheKey> {
        self.scoring
    }

    fn point_statistics(&self) -> Option<PointStatisticsKeyRef<'_>> {
        self.point_statistics
    }

    fn statistics_values(&self) -> &BTreeMap<Value, StatisticsParameterValue> {
        self.statistics_values
    }
}

impl<'a> std::borrow::Borrow<dyn PlanCacheKeyRef + 'a> for PlanCacheKey {
    fn borrow(&self) -> &(dyn PlanCacheKeyRef + 'a) {
        self
    }
}

pub(super) fn hash_plan_cache_key_ref<H: Hasher>(
    key: &(impl PlanCacheKeyRef + ?Sized),
    state: &mut H,
) {
    key.normalized_query().hash(state);
    key.parameters().hash(state);
    key.environment().hash(state);
    key.max_optimizer_groups().hash(state);
    key.access_control().hash(state);
    key.scoring().hash(state);
    key.point_statistics().hash(state);
    key.statistics_values().hash(state);
}

impl Hash for PlanCacheKey {
    fn hash<H: Hasher>(&self, state: &mut H) {
        hash_plan_cache_key_ref(self, state);
    }
}

impl PartialEq for dyn PlanCacheKeyRef + '_ {
    fn eq(&self, other: &Self) -> bool {
        self.max_optimizer_groups() == other.max_optimizer_groups()
            && self.normalized_query() == other.normalized_query()
            && self.environment() == other.environment()
            && self.parameters() == other.parameters()
            && self.access_control() == other.access_control()
            && self.scoring() == other.scoring()
            && self.point_statistics() == other.point_statistics()
            && self.statistics_values() == other.statistics_values()
    }
}

impl Eq for dyn PlanCacheKeyRef + '_ {}

impl Hash for dyn PlanCacheKeyRef + '_ {
    fn hash<H: Hasher>(&self, state: &mut H) {
        hash_plan_cache_key_ref(self, state);
    }
}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub(super) struct PointStatisticsKey {
    pub(super) label: String,
    pub(super) property: String,
    pub(super) matched_rows: u64,
    // Counts may grow within the large-label class across the access-cost
    // boundary for a duplicate key. Share that decision with the optimizer.
    pub(super) index_seek_is_cheaper: bool,
}

pub(super) struct PointStatistics<'plan> {
    pub(super) label: &'plan str,
    pub(super) property: &'plan str,
    pub(super) matched_rows: u64,
    pub(super) index_seek_is_cheaper: bool,
}

impl From<&PointStatistics<'_>> for PointStatisticsKey {
    fn from(point: &PointStatistics<'_>) -> Self {
        Self {
            label: point.label.to_owned(),
            property: point.property.to_owned(),
            matched_rows: point.matched_rows,
            index_seek_is_cheaper: point.index_seek_is_cheaper,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub(super) struct AccessControlPlanCacheKey {
    pub(super) policy_epoch: u64,
    pub(super) visibility_property: String,
    pub(super) visibility_value_count: usize,
}

impl From<&QueryAccessControlContext> for AccessControlPlanCacheKey {
    fn from(access_control: &QueryAccessControlContext) -> Self {
        Self {
            policy_epoch: access_control.policy_epoch(),
            visibility_property: access_control.visibility_property().to_string(),
            visibility_value_count: access_control.allowed_visibility_values().len(),
        }
    }
}

// Retained query ownership: PlanCacheKey.
hawdb_core::impl_retained_heap_for_struct!(PlanCacheKey {
    normalized_query,
    parameters,
    environment,
    max_optimizer_groups,
    access_control,
    scoring,
    point_statistics,
    statistics_values
});

// Retained query ownership: PointStatisticsKey.
hawdb_core::impl_retained_heap_for_struct!(PointStatisticsKey {
    label,
    property,
    matched_rows,
    index_seek_is_cheaper
});

// Retained query ownership: AccessControlPlanCacheKey.
hawdb_core::impl_retained_heap_for_struct!(AccessControlPlanCacheKey {
    policy_epoch,
    visibility_property,
    visibility_value_count
});
